use crate::db::{format_who_line, format_wire_lines, MessageRecord, SessionInfo, Store};
use axum::{
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    response::{Html, IntoResponse},
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;
use tower_http::cors::CorsLayer;

const DASHBOARD_HTML: &str = include_str!("web.html");

#[derive(Clone)]
pub struct AppState {
    pub store: Store,
    pub psk: Option<String>,
    pub tx: broadcast::Sender<i64>,
}

#[derive(Deserialize)]
pub struct RegReq {
    pub id: String,
    #[serde(default)]
    pub role: String,
    #[serde(default)]
    pub groups: Vec<String>,
}

#[derive(Deserialize)]
pub struct PubReq {
    pub sender: String,
    pub target: String,
    pub payload: String,
    #[serde(default = "default_true")]
    pub piggyback: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Serialize)]
pub struct PubResp {
    pub id: i64,
    pub unread: String,
}

#[derive(Deserialize)]
pub struct SubQuery {
    pub id: String,
    #[serde(default)]
    pub wait: u64,
    #[serde(default = "default_true")]
    pub ack: bool,
}

#[derive(Deserialize)]
pub struct AckReq {
    pub id: String,
    pub cursor: i64,
}

#[derive(Deserialize)]
pub struct LogsQuery {
    #[serde(default = "default_limit")]
    pub limit: i64,
    #[serde(default)]
    pub after: i64,
}

fn default_limit() -> i64 {
    200
}

#[derive(Deserialize)]
pub struct McpQuery {
    pub id: Option<String>,
    pub role: Option<String>,
    pub groups: Option<String>,
    pub psk: Option<String>,
}

fn check_auth(state: &AppState, headers: &HeaderMap, query_psk: Option<&str>) -> bool {
    let Some(expected) = &state.psk else {
        return true;
    };
    if expected.is_empty() {
        return true;
    }
    if let Some(q) = query_psk {
        if q == expected {
            return true;
        }
    }
    if let Some(auth) = headers.get("authorization").and_then(|v| v.to_str().ok()) {
        if let Some(token) = auth.strip_prefix("Bearer ") {
            if token == expected {
                return true;
            }
        }
    }
    if let Some(psk_hdr) = headers.get("x-legion-psk").and_then(|v| v.to_str().ok()) {
        if psk_hdr == expected {
            return true;
        }
    }
    false
}

pub async fn run_server(bind: &str, db_path: &str, psk: Option<String>) -> Result<(), Box<dyn std::error::Error>> {
    let store = Store::open(db_path)?;
    let (tx, _) = broadcast::channel(256);
    let state = Arc::new(AppState { store, psk, tx });

    let app = Router::new()
        .route("/", get(dashboard))
        .route("/health", get(|| async { "OK" }))
        .route("/api/reg", post(api_reg))
        .route("/api/pub", post(api_pub))
        .route("/api/sub", get(api_sub))
        .route("/api/ack", post(api_ack))
        .route("/api/who", get(api_who))
        .route("/api/logs", get(api_logs))
        .route("/api/sessions", get(api_sessions))
        .route("/mcp", post(api_mcp))
        .layer(CorsLayer::permissive())
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(bind).await?;
    println!("legion broker listening on http://{}", bind);
    axum::serve(listener, app).await?;
    Ok(())
}

async fn dashboard() -> Html<&'static str> {
    Html(DASHBOARD_HTML)
}

async fn api_reg(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<RegReq>,
) -> impl IntoResponse {
    if !check_auth(&state, &headers, None) {
        return (StatusCode::UNAUTHORIZED, "UNAUTHORIZED".to_string());
    }
    match state.store.register_session(&req.id, &req.role, &req.groups) {
        Ok(info) => (
            StatusCode::OK,
            format!("OK {}({})[{}]", info.id, info.role, info.groups.join(",")),
        ),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, format!("ERR {}", e)),
    }
}

async fn api_pub(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<PubReq>,
) -> impl IntoResponse {
    if !check_auth(&state, &headers, None) {
        return (StatusCode::UNAUTHORIZED, Json(json!({"error": "UNAUTHORIZED"})));
    }
    match state.store.insert_message(&req.sender, &req.target, &req.payload) {
        Ok(msg) => {
            let _ = state.tx.send(msg.id);
            let unread = if req.piggyback {
                state
                    .store
                    .fetch_unread(&req.sender, true)
                    .map(|m| format_wire_lines(&m))
                    .unwrap_or_else(|_| "EMPTY".to_string())
            } else {
                "EMPTY".to_string()
            };
            (
                StatusCode::OK,
                Json(serde_json::to_value(PubResp { id: msg.id, unread }).unwrap()),
            )
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": e.to_string()})),
        ),
    }
}

async fn api_sub(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<SubQuery>,
) -> impl IntoResponse {
    if !check_auth(&state, &headers, None) {
        return (StatusCode::UNAUTHORIZED, "UNAUTHORIZED".to_string());
    }

    let mut rx = state.tx.subscribe();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(q.wait.min(120));

    loop {
        match state.store.fetch_unread(&q.id, q.ack) {
            Ok(msgs) if !msgs.is_empty() => {
                return (StatusCode::OK, format_wire_lines(&msgs));
            }
            Ok(_) => {
                if q.wait == 0 || tokio::time::Instant::now() >= deadline {
                    return (StatusCode::OK, "EMPTY".to_string());
                }
                let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
                let _ = tokio::time::timeout(rem, rx.recv()).await;
            }
            Err(e) => {
                return (StatusCode::INTERNAL_SERVER_ERROR, format!("ERR {}", e));
            }
        }
    }
}

async fn api_ack(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<AckReq>,
) -> impl IntoResponse {
    if !check_auth(&state, &headers, None) {
        return (StatusCode::UNAUTHORIZED, "UNAUTHORIZED".to_string());
    }
    match state.store.ack_cursor(&req.id, req.cursor) {
        Ok(_) => (StatusCode::OK, "OK".to_string()),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, format!("ERR {}", e)),
    }
}

async fn api_who(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !check_auth(&state, &headers, None) {
        return (StatusCode::UNAUTHORIZED, "UNAUTHORIZED".to_string());
    }
    match state.store.list_sessions() {
        Ok(list) => (StatusCode::OK, format_who_line(&list)),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, format!("ERR {}", e)),
    }
}

async fn api_logs(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<LogsQuery>,
) -> impl IntoResponse {
    if !check_auth(&state, &headers, None) {
        return (StatusCode::UNAUTHORIZED, Json(Vec::<MessageRecord>::new()));
    }
    match state.store.recent_logs(q.limit.min(500), q.after) {
        Ok(logs) => (StatusCode::OK, Json(logs)),
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, Json(Vec::new())),
    }
}

async fn api_sessions(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !check_auth(&state, &headers, None) {
        return (StatusCode::UNAUTHORIZED, Json(Vec::<SessionInfo>::new()));
    }
    match state.store.list_sessions() {
        Ok(list) => (StatusCode::OK, Json(list)),
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, Json(Vec::new())),
    }
}

/// Remote Streamable HTTP MCP Endpoint (/mcp)
/// Compatible with Claude App Connectors & Gemini App Custom Apps
async fn api_mcp(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<McpQuery>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    if !check_auth(&state, &headers, q.psk.as_deref()) {
        return (StatusCode::UNAUTHORIZED, Json(json!({"error": "UNAUTHORIZED"})));
    }

    let default_id = q
        .id
        .or_else(|| headers.get("x-legion-id").and_then(|v| v.to_str().ok()).map(|s| s.to_string()))
        .unwrap_or_else(|| "remote_ai".to_string());

    if let (Some(role), Some(groups_csv)) = (q.role.as_deref(), q.groups.as_deref()) {
        let grps: Vec<String> = groups_csv.split(',').map(|s| s.to_string()).collect();
        let _ = state.store.register_session(&default_id, role, &grps);
    }

    let rpc_id = body.get("id").cloned().unwrap_or(Value::Null);
    let method = body.get("method").and_then(|m| m.as_str()).unwrap_or("");

    let result = match method {
        "initialize" => json!({
            "protocolVersion": "2024-11-05",
            "capabilities": { "tools": {} },
            "serverInfo": { "name": "legion", "version": env!("CARGO_PKG_VERSION") }
        }),
        "notifications/initialized" => return (StatusCode::ACCEPTED, Json(json!({}))),
        "tools/list" => mcp_tools_schema(),
        "tools/call" => {
            let params = body.get("params").cloned().unwrap_or(json!({}));
            let tool = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
            let args = params.get("arguments").cloned().unwrap_or(json!({}));
            let text = handle_mcp_tool(&state, &default_id, tool, &args);
            json!({
                "content": [{ "type": "text", "text": text }]
            })
        }
        _ => {
            return (
                StatusCode::OK,
                Json(json!({
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "error": { "code": -32601, "message": "Method not found" }
                })),
            );
        }
    };

    (
        StatusCode::OK,
        Json(json!({
            "jsonrpc": "2.0",
            "id": rpc_id,
            "result": result
        })),
    )
}

pub fn mcp_tools_schema() -> Value {
    json!({
        "tools": [
            {
                "name": "pub",
                "description": "Send msg to session ID or #group. Returns unread inbox.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "to": { "type": "string", "description": "Target ID or #group" },
                        "msg": { "type": "string", "description": "Compact 1-line message" }
                    },
                    "required": ["to", "msg"]
                }
            },
            {
                "name": "sub",
                "description": "Read unread msgs for my ID & joined groups.",
                "inputSchema": {
                    "type": "object",
                    "properties": {}
                }
            },
            {
                "name": "who",
                "description": "List sessions with roles & groups.",
                "inputSchema": {
                    "type": "object",
                    "properties": {}
                }
            }
        ]
    })
}

fn handle_mcp_tool(state: &AppState, session_id: &str, tool: &str, args: &Value) -> String {
    match tool {
        "pub" => {
            let to = args.get("to").and_then(|v| v.as_str()).unwrap_or("#all");
            let msg = args.get("msg").and_then(|v| v.as_str()).unwrap_or("");
            match state.store.insert_message(session_id, to, msg) {
                Ok(rec) => {
                    let _ = state.tx.send(rec.id);
                    let unread = state
                        .store
                        .fetch_unread(session_id, true)
                        .map(|m| format_wire_lines(&m))
                        .unwrap_or_else(|_| "EMPTY".to_string());
                    if unread == "EMPTY" {
                        format!("SENT #{}", rec.id)
                    } else {
                        format!("SENT #{}\n{}", rec.id, unread)
                    }
                }
                Err(e) => format!("ERR {}", e),
            }
        }
        "sub" => state
            .store
            .fetch_unread(session_id, true)
            .map(|m| format_wire_lines(&m))
            .unwrap_or_else(|e| format!("ERR {}", e)),
        "who" => state
            .store
            .list_sessions()
            .map(|s| format_who_line(&s))
            .unwrap_or_else(|e| format!("ERR {}", e)),
        _ => "ERR unknown tool".to_string(),
    }
}
