use crate::db::{
    format_session_line, format_who_line, format_wire_lines, MessageRecord, RoomInfo, SessionInfo,
    Store, StoreError,
};
use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{Html, IntoResponse, Response},
    routing::{delete, get, post, put},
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
    pub server_password: Option<String>,
    pub tx: broadcast::Sender<i64>,
}

#[derive(Deserialize)]
pub struct SetupReq {
    pub user: String,
    pub password: String,
}

#[derive(Deserialize)]
pub struct UpdatePasswordReq {
    pub current_password: String,
    pub new_password: String,
}

#[derive(Deserialize)]
pub struct CreateSessionReq {
    pub id: String,
    #[serde(default)]
    pub role: String,
}

#[derive(Deserialize)]
pub struct UpdateSessionReq {
    pub id: String,
    #[serde(default)]
    pub role: String,
}

#[derive(Deserialize)]
pub struct CreateRoomReq {
    pub name: String,
    #[serde(default)]
    pub description: String,
}

#[derive(Deserialize)]
pub struct RoomAssignReq {
    pub room: String,
    pub session_id: String,
}

#[derive(Deserialize)]
pub struct PubReq {
    pub target: String,
    pub payload: String,
    #[serde(default = "default_true")]
    pub piggyback: bool,
}

#[derive(Deserialize)]
pub struct HumanPubReq {
    #[serde(default)]
    pub sender: Option<String>,
    pub target: String,
    pub payload: String,
}

#[derive(Deserialize)]
pub struct UpdateConfigReq {
    pub user: String,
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
    #[serde(default)]
    pub wait: u64,
    #[serde(default = "default_true")]
    pub ack: bool,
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
pub struct KeyQuery {
    pub id: Option<String>,
    pub key: Option<String>,
}

fn extract_token(headers: &HeaderMap, query_key: Option<&str>) -> Option<String> {
    if let Some(query_value) = query_key {
        if !query_value.is_empty() {
            return Some(query_value.to_string());
        }
    }
    if let Some(authorization) = headers.get("authorization").and_then(|value| value.to_str().ok()) {
        if let Some(token) = authorization.strip_prefix("Bearer ") {
            if !token.is_empty() {
                return Some(token.to_string());
            }
        }
    }
    if let Some(header_key) = headers
        .get("x-legion-agent-id")
        .or_else(|| headers.get("x-legion-key"))
        .and_then(|value| value.to_str().ok())
    {
        if !header_key.is_empty() {
            return Some(header_key.to_string());
        }
    }
    None
}

fn is_env_password_set(state: &AppState) -> bool {
    state
        .server_password
        .as_ref()
        .map_or(false, |value| !value.is_empty())
}

fn effective_server_password(state: &AppState) -> Option<String> {
    if is_env_password_set(state) {
        return state.server_password.clone();
    }
    state.store.get_server_password().ok().flatten()
}

fn check_admin(state: &AppState, headers: &HeaderMap) -> bool {
    let Some(expected) = effective_server_password(state) else {
        return false;
    };
    extract_token(headers, None).as_deref() == Some(expected.as_str())
}

fn resolve_session(
    state: &AppState,
    headers: &HeaderMap,
    query_key: Option<&str>,
) -> Option<SessionInfo> {
    let token = extract_token(headers, query_key)?;
    state.store.resolve_by_key(&token).ok().flatten()
}

pub fn build_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/", get(dashboard))
        .route("/health", get(|| async { "OK" }))
        .route("/api/auth/status", get(api_auth_status))
        .route("/api/auth/setup", post(api_auth_setup))
        // Agent ID-authenticated endpoints
        .route("/api/me", get(api_me))
        .route("/api/pub", post(api_pub))
        .route("/api/sub", get(api_sub))
        .route("/api/who", get(api_who))
        .route("/mcp", post(api_mcp))
        // Admin / Human Dashboard endpoints (mandatory password auth)
        .route(
            "/api/admin/sessions",
            get(admin_list_sessions).post(admin_create_session),
        )
        .route(
            "/api/admin/sessions/:id",
            put(admin_update_session).delete(admin_delete_session),
        )
        .route(
            "/api/admin/rooms",
            get(admin_list_rooms).post(admin_create_room),
        )
        .route("/api/admin/rooms/:name", delete(admin_delete_room))
        .route("/api/admin/rooms/assign", post(admin_assign_member))
        .route("/api/admin/rooms/unassign", post(admin_unassign_member))
        .route("/api/admin/logs", get(admin_logs))
        .route("/api/admin/pub", post(admin_human_pub))
        .route(
            "/api/admin/config",
            get(admin_get_config).put(admin_update_config),
        )
        .route("/api/admin/password", put(admin_update_password))
        .layer(CorsLayer::permissive())
        .with_state(state)
}

pub async fn run_server(
    bind: &str,
    db_path: &str,
    key_file: &str,
    server_password: Option<String>,
    server_user: Option<String>,
    reset_password: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let store = Store::open_encrypted(db_path, key_file)?;

    if reset_password {
        let temporary_password = store.reset_server_password_random()?;
        println!("==================================================");
        println!("Dashboard password has been reset.");
        println!("Temporary password: {}", temporary_password);
        println!("Log in at the dashboard and change it inside.");
        println!("==================================================");
    }

    if let Some(user_name) = server_user {
        if !user_name.trim().is_empty() {
            store.set_server_user(&user_name)?;
        }
    }

    let (tx, _) = broadcast::channel(256);
    let state = Arc::new(AppState {
        store,
        server_password,
        tx,
    });
    let app = build_router(state);

    let listener = tokio::net::TcpListener::bind(bind).await?;
    println!("legion server listening on http://{}", bind);
    axum::serve(listener, app).await?;
    Ok(())
}

async fn dashboard() -> Html<&'static str> {
    Html(DASHBOARD_HTML)
}

async fn api_auth_status(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let setup_required = effective_server_password(&state).is_none();
    (
        StatusCode::OK,
        Json(json!({ "setup_required": setup_required })),
    )
}

async fn api_auth_setup(
    State(state): State<Arc<AppState>>,
    Json(request): Json<SetupReq>,
) -> impl IntoResponse {
    if effective_server_password(&state).is_some() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "ALREADY_CONFIGURED"})),
        );
    }
    if request.user.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "사용자 이름을 입력하세요."})),
        );
    }
    if request.password.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "비밀번호를 입력하세요."})),
        );
    }
    let saved_user = match state.store.set_server_user(&request.user) {
        Ok(user) => user,
        Err(error) => return store_error_json(error),
    };
    if let Err(error) = state.store.set_server_password(&request.password) {
        return store_error_json(error);
    }
    (StatusCode::OK, Json(json!({ "user": saved_user })))
}

async fn api_me(State(state): State<Arc<AppState>>, headers: HeaderMap) -> impl IntoResponse {
    let Some(session) = resolve_session(&state, &headers, None) else {
        return (StatusCode::UNAUTHORIZED, "INVALID_KEY".to_string());
    };
    (StatusCode::OK, format_session_line(&session))
}

async fn api_pub(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<PubReq>,
) -> impl IntoResponse {
    let Some(session) = resolve_session(&state, &headers, None) else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "INVALID_KEY"})),
        );
    };
    match state
        .store
        .insert_message(&session.id, &request.target, &request.payload)
    {
        Ok(message) => {
            let _ = state.tx.send(message.id);
            let unread = if request.piggyback {
                state
                    .store
                    .fetch_unread(&session.id, true)
                    .map(|messages| format_wire_lines(&messages))
                    .unwrap_or_else(|_| "EMPTY".to_string())
            }
            else {
                "EMPTY".to_string()
            };
            (
                StatusCode::OK,
                Json(
                    serde_json::to_value(PubResp {
                        id: message.id,
                        unread,
                    })
                    .unwrap(),
                ),
            )
        }
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": error.to_string()})),
        ),
    }
}

async fn api_sub(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<SubQuery>,
) -> impl IntoResponse {
    let Some(session) = resolve_session(&state, &headers, None) else {
        return (StatusCode::UNAUTHORIZED, "INVALID_KEY".to_string());
    };
    let mut receiver = state.tx.subscribe();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(query.wait.min(120));

    loop {
        match state.store.fetch_unread(&session.id, query.ack) {
            Ok(messages) if !messages.is_empty() => {
                return (StatusCode::OK, format_wire_lines(&messages));
            }
            Ok(_) => {
                if query.wait == 0 || tokio::time::Instant::now() >= deadline {
                    return (StatusCode::OK, "EMPTY".to_string());
                }
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                let _ = tokio::time::timeout(remaining, receiver.recv()).await;
            }
            Err(error) => {
                return (StatusCode::INTERNAL_SERVER_ERROR, format!("ERR {}", error));
            }
        }
    }
}

async fn api_who(State(state): State<Arc<AppState>>, headers: HeaderMap) -> impl IntoResponse {
    let Some(me) = resolve_session(&state, &headers, None) else {
        return (StatusCode::UNAUTHORIZED, "INVALID_KEY".to_string());
    };
    let server_user = state
        .store
        .get_server_user()
        .unwrap_or_else(|_| "human".to_string());
    match state.store.list_sessions() {
        Ok(sessions) => (
            StatusCode::OK,
            format!(
                "ME:{}[{}] USER:{}\n{}",
                me.id,
                me.rooms.join(","),
                server_user,
                format_who_line(&sessions)
            ),
        ),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, format!("ERR {}", error)),
    }
}

// --- Admin / Human Dashboard Routes ---

fn store_error_json(error: StoreError) -> (StatusCode, Json<Value>) {
    match error {
        StoreError::Validation(message) => {
            (StatusCode::BAD_REQUEST, Json(json!({"error": message})))
        }
        StoreError::NotFound(message) => (StatusCode::NOT_FOUND, Json(json!({"error": message}))),
        StoreError::Crypto(message) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": message})),
        ),
        StoreError::Io(io_error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": io_error.to_string()})),
        ),
        StoreError::Sqlite(sqlite_error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": sqlite_error.to_string()})),
        ),
    }
}

fn store_error_status(error: StoreError) -> Response {
    match error {
        StoreError::Validation(message) => (StatusCode::BAD_REQUEST, message).into_response(),
        StoreError::NotFound(message) => (StatusCode::NOT_FOUND, message).into_response(),
        StoreError::Crypto(message) => (StatusCode::INTERNAL_SERVER_ERROR, message).into_response(),
        StoreError::Io(io_error) => {
            (StatusCode::INTERNAL_SERVER_ERROR, io_error.to_string()).into_response()
        }
        StoreError::Sqlite(sqlite_error) => {
            (StatusCode::INTERNAL_SERVER_ERROR, sqlite_error.to_string()).into_response()
        }
    }
}

async fn admin_list_sessions(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !check_admin(&state, &headers) {
        return (StatusCode::UNAUTHORIZED, Json(Vec::<SessionInfo>::new()));
    }
    match state.store.list_sessions() {
        Ok(sessions) => (StatusCode::OK, Json(sessions)),
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, Json(Vec::new())),
    }
}

async fn admin_create_session(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<CreateSessionReq>,
) -> impl IntoResponse {
    if !check_admin(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    match state.store.create_session(&request.id, &request.role) {
        Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn admin_update_session(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(request): Json<UpdateSessionReq>,
) -> impl IntoResponse {
    if !check_admin(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    match state
        .store
        .update_session(&id, &request.id, &request.role)
    {
        Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn admin_delete_session(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> impl IntoResponse {
    if !check_admin(&state, &headers) {
        return StatusCode::UNAUTHORIZED;
    }
    match state.store.delete_session(&id) {
        Ok(_) => StatusCode::OK,
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

async fn admin_list_rooms(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !check_admin(&state, &headers) {
        return (StatusCode::UNAUTHORIZED, Json(Vec::<RoomInfo>::new()));
    }
    match state.store.list_rooms() {
        Ok(rooms) => (StatusCode::OK, Json(rooms)),
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, Json(Vec::new())),
    }
}

async fn admin_create_room(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<CreateRoomReq>,
) -> impl IntoResponse {
    if !check_admin(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    match state.store.create_room(&request.name, &request.description) {
        Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn admin_delete_room(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Response {
    if !check_admin(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match state.store.delete_room(&name) {
        Ok(_) => StatusCode::OK.into_response(),
        Err(error) => store_error_status(error),
    }
}

async fn admin_assign_member(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<RoomAssignReq>,
) -> Response {
    if !check_admin(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match state
        .store
        .assign_member(&request.room, &request.session_id)
    {
        Ok(_) => StatusCode::OK.into_response(),
        Err(error) => store_error_status(error),
    }
}

async fn admin_unassign_member(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<RoomAssignReq>,
) -> Response {
    if !check_admin(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match state
        .store
        .unassign_member(&request.room, &request.session_id)
    {
        Ok(_) => StatusCode::OK.into_response(),
        Err(error) => store_error_status(error),
    }
}

async fn admin_logs(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<LogsQuery>,
) -> impl IntoResponse {
    if !check_admin(&state, &headers) {
        return (StatusCode::UNAUTHORIZED, Json(Vec::<MessageRecord>::new()));
    }
    match state.store.recent_logs(query.limit.min(500), query.after) {
        Ok(logs) => (StatusCode::OK, Json(logs)),
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, Json(Vec::new())),
    }
}

async fn admin_get_config(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !check_admin(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let password_from_env = is_env_password_set(&state);
    match state.store.get_server_user() {
        Ok(user) => (
            StatusCode::OK,
            Json(json!({ "user": user, "password_from_env": password_from_env })),
        ),
        Err(error) => store_error_json(error),
    }
}

async fn admin_update_config(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<UpdateConfigReq>,
) -> impl IntoResponse {
    if !check_admin(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    match state.store.set_server_user(&request.user) {
        Ok(user) => (StatusCode::OK, Json(json!({ "user": user }))),
        Err(error) => store_error_json(error),
    }
}

async fn admin_update_password(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<UpdatePasswordReq>,
) -> impl IntoResponse {
    if !check_admin(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    if is_env_password_set(&state) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "LEGION_SERVER_PASSWORD 환경변수로 고정되어 있어 대시보드에서 변경할 수 없습니다."})),
        );
    }
    let stored_password = state.store.get_server_password().ok().flatten();
    if stored_password.as_deref() != Some(request.current_password.as_str()) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "현재 비밀번호가 일치하지 않습니다."})),
        );
    }
    match state.store.set_server_password(&request.new_password) {
        Ok(_) => (StatusCode::OK, Json(json!({ "ok": true }))),
        Err(error) => store_error_json(error),
    }
}

async fn admin_human_pub(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<HumanPubReq>,
) -> impl IntoResponse {
    if !check_admin(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let resolved_sender = request
        .sender
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| {
            state
                .store
                .get_server_user()
                .unwrap_or_else(|_| "human".to_string())
        });
    match state
        .store
        .insert_message(&resolved_sender, &request.target, &request.payload)
    {
        Ok(message) => {
            let _ = state.tx.send(message.id);
            (StatusCode::OK, Json(json!({"id": message.id})))
        }
        Err(error) => store_error_json(error),
    }
}

/// Remote HTTP MCP Endpoint (/mcp?id=<LEGION_AGENT_ID>)
async fn api_mcp(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<KeyQuery>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let query_agent_id = query.id.as_deref().or(query.key.as_deref());
    let Some(session) = resolve_session(&state, &headers, query_agent_id) else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "INVALID_KEY"})),
        );
    };

    let rpc_id = body.get("id").cloned().unwrap_or(Value::Null);
    let method = body.get("method").and_then(|value| value.as_str()).unwrap_or("");

    let result = match method {
        "initialize" => json!({
            "protocolVersion": "2024-11-05",
            "capabilities": { "tools": {} },
            "serverInfo": { "name": "legion", "version": env!("CARGO_PKG_VERSION") }
        }),
        "notifications/initialized" => {
            return (StatusCode::ACCEPTED, Json(json!({})));
        }
        "tools/list" => mcp_tools_schema(),
        "tools/call" => {
            let params = body.get("params").cloned().unwrap_or(json!({}));
            let tool = params
                .get("name")
                .and_then(|value| value.as_str())
                .unwrap_or("");
            let arguments = params.get("arguments").cloned().unwrap_or(json!({}));
            let text = handle_mcp_tool(&state, &session, tool, &arguments);
            json!({ "content": [{ "type": "text", "text": text }] })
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
        Json(json!({ "jsonrpc": "2.0", "id": rpc_id, "result": result })),
    )
}

pub fn mcp_tools_schema() -> Value {
    json!({
        "tools": [
            {
                "name": "pub",
                "description": "Send msg to session ID or #room. Returns unread inbox.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "to": { "type": "string", "description": "Target ID or #room" },
                        "msg": { "type": "string", "description": "Compact 1-line message" }
                    },
                    "required": ["to", "msg"]
                }
            },
            {
                "name": "sub",
                "description": "Read unread msgs for my ID & assigned rooms.",
                "inputSchema": { "type": "object", "properties": {} }
            },
            {
                "name": "who",
                "description": "Show my assigned rooms & all sessions.",
                "inputSchema": { "type": "object", "properties": {} }
            }
        ]
    })
}

fn handle_mcp_tool(state: &AppState, session: &SessionInfo, tool: &str, arguments: &Value) -> String {
    match tool {
        "pub" => {
            let to = arguments
                .get("to")
                .and_then(|value| value.as_str())
                .unwrap_or("#all");
            let message = arguments
                .get("msg")
                .and_then(|value| value.as_str())
                .unwrap_or("");
            match state.store.insert_message(&session.id, to, message) {
                Ok(record) => {
                    let _ = state.tx.send(record.id);
                    let unread = state
                        .store
                        .fetch_unread(&session.id, true)
                        .map(|messages| format_wire_lines(&messages))
                        .unwrap_or_else(|_| "EMPTY".to_string());
                    if unread == "EMPTY" {
                        format!("SENT #{}", record.id)
                    }
                    else {
                        format!("SENT #{}\n{}", record.id, unread)
                    }
                }
                Err(error) => format!("ERR {}", error),
            }
        }
        "sub" => state
            .store
            .fetch_unread(&session.id, true)
            .map(|messages| format_wire_lines(&messages))
            .unwrap_or_else(|error| format!("ERR {}", error)),
        "who" => {
            let server_user = state
                .store
                .get_server_user()
                .unwrap_or_else(|_| "human".to_string());
            state
                .store
                .list_sessions()
                .map(|sessions| {
                    format!(
                        "ME:{}[{}] USER:{}\n{}",
                        session.id,
                        session.rooms.join(","),
                        server_user,
                        format_who_line(&sessions)
                    )
                })
                .unwrap_or_else(|error| format!("ERR {}", error))
        }
        _ => "ERR unknown tool".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::Client;

    async fn spawn_test_server(
        env_password: Option<String>,
        db_password: Option<&str>,
    ) -> (String, Arc<AppState>) {
        let store = Store::open_memory().unwrap();
        if let Some(password_value) = db_password {
            store.set_server_password(password_value).unwrap();
        }
        let (tx, _) = broadcast::channel(64);
        let state = Arc::new(AppState {
            store,
            server_password: env_password,
            tx,
        });
        let router = build_router(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        (format!("http://{}", address), state)
    }

    #[tokio::test]
    async fn test_http_auth_and_admin_key_protection() {
        let (base_url, _) = spawn_test_server(Some("secret-admin".to_string()), None).await;
        let client = Client::new();

        let status_json: Value = client
            .get(format!("{}/api/auth/status", base_url))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(status_json["setup_required"], false);

        let unauth_admin = client
            .get(format!("{}/api/admin/sessions", base_url))
            .send()
            .await
            .unwrap();
        assert_eq!(unauth_admin.status(), StatusCode::UNAUTHORIZED);

        let create_resp = client
            .post(format!("{}/api/admin/sessions", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"id": "claude_ui", "role": "UI"}))
            .send()
            .await
            .unwrap();
        assert_eq!(create_resp.status(), StatusCode::OK);
        let created_json: Value = create_resp.json().await.unwrap();
        let session_key = created_json["api_key"].as_str().unwrap().to_string();

        let bad_key_resp = client
            .get(format!("{}/api/me", base_url))
            .bearer_auth("lg_wrong")
            .send()
            .await
            .unwrap();
        assert_eq!(bad_key_resp.status(), StatusCode::UNAUTHORIZED);

        let good_key_resp = client
            .get(format!("{}/api/me", base_url))
            .bearer_auth(&session_key)
            .send()
            .await
            .unwrap();
        assert_eq!(good_key_resp.status(), StatusCode::OK);
        assert_eq!(good_key_resp.text().await.unwrap(), "claude_ui(UI)[]");
    }

    #[tokio::test]
    async fn test_http_update_session_and_room_delete() {
        let (base_url, _) = spawn_test_server(Some("secret-admin".to_string()), None).await;
        let client = Client::new();

        let created: Value = client
            .post(format!("{}/api/admin/sessions", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"id": "claude_ui", "role": "UI"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let original_key = created["api_key"].as_str().unwrap().to_string();

        client
            .post(format!("{}/api/admin/sessions", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"id": "anti_srv", "role": "Server"}))
            .send()
            .await
            .unwrap();

        client
            .post(format!("{}/api/admin/rooms", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"name": "#ui", "description": "UI room"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/admin/rooms/assign", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"room": "#ui", "session_id": "claude_ui"}))
            .send()
            .await
            .unwrap();

        let unauth_update = client
            .put(format!("{}/api/admin/sessions/claude_ui", base_url))
            .json(&json!({"id": "claude_hud", "role": "HUD"}))
            .send()
            .await
            .unwrap();
        assert_eq!(unauth_update.status(), StatusCode::UNAUTHORIZED);

        let missing_update = client
            .put(format!("{}/api/admin/sessions/missing", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"id": "new_name", "role": "HUD"}))
            .send()
            .await
            .unwrap();
        assert_eq!(missing_update.status(), StatusCode::NOT_FOUND);

        let duplicate_update = client
            .put(format!("{}/api/admin/sessions/claude_ui", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"id": "anti_srv", "role": "HUD"}))
            .send()
            .await
            .unwrap();
        assert_eq!(duplicate_update.status(), StatusCode::BAD_REQUEST);

        let renamed_resp = client
            .put(format!("{}/api/admin/sessions/claude_ui", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"id": "claude_hud", "role": "HUD"}))
            .send()
            .await
            .unwrap();
        assert_eq!(renamed_resp.status(), StatusCode::OK);
        let renamed_json: Value = renamed_resp.json().await.unwrap();
        assert_eq!(renamed_json["id"], "claude_hud");
        assert_eq!(renamed_json["role"], "HUD");
        assert_eq!(renamed_json["api_key"], original_key);
        assert_eq!(renamed_json["rooms"], json!(["#ui"]));

        let me_resp = client
            .get(format!("{}/api/me", base_url))
            .bearer_auth(&original_key)
            .send()
            .await
            .unwrap();
        assert_eq!(me_resp.text().await.unwrap(), "claude_hud(HUD)[#ui]");

        let delete_room_resp = client
            .delete(format!("{}/api/admin/rooms/%23ui", base_url))
            .bearer_auth("secret-admin")
            .send()
            .await
            .unwrap();
        assert_eq!(delete_room_resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_http_room_isolation_and_piggybacking() {
        let (base_url, _) = spawn_test_server(None, Some("test-pass")).await;
        let client = Client::new();

        let ui_session: Value = client
            .post(format!("{}/api/admin/sessions", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"id": "claude_ui", "role": "UI"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let srv_session: Value = client
            .post(format!("{}/api/admin/sessions", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"id": "anti_srv", "role": "Server"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let unassigned_session: Value = client
            .post(format!("{}/api/admin/sessions", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"id": "unassigned_bot", "role": "Idle"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();

        let ui_key = ui_session["api_key"].as_str().unwrap();
        let srv_key = srv_session["api_key"].as_str().unwrap();
        let unassigned_key = unassigned_session["api_key"].as_str().unwrap();

        client
            .post(format!("{}/api/admin/rooms", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"name": "#all", "description": "All room"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/admin/rooms", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"name": "#ui", "description": "UI room"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/admin/rooms", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"name": "#server", "description": "Server room"}))
            .send()
            .await
            .unwrap();

        client
            .post(format!("{}/api/admin/rooms/assign", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"room": "#all", "session_id": "claude_ui"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/admin/rooms/assign", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"room": "#all", "session_id": "anti_srv"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/admin/rooms/assign", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"room": "#ui", "session_id": "claude_ui"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/admin/rooms/assign", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"room": "#server", "session_id": "anti_srv"}))
            .send()
            .await
            .unwrap();

        client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(ui_key)
            .json(&json!({"target": "#ui", "payload": "ui only", "piggyback": true}))
            .send()
            .await
            .unwrap();

        client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(srv_key)
            .json(&json!({"target": "#all", "payload": "srv to all", "piggyback": true}))
            .send()
            .await
            .unwrap();

        client
            .post(format!("{}/api/admin/pub", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"sender": "human", "target": "*", "payload": "global ping"}))
            .send()
            .await
            .unwrap();

        let unassigned_sub = client
            .get(format!("{}/api/sub?wait=0&ack=true", base_url))
            .bearer_auth(unassigned_key)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(unassigned_sub, "EMPTY");

        let ui_pub_resp: Value = client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(ui_key)
            .json(&json!({"target": "#all", "payload": "ui reply", "piggyback": true}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            ui_pub_resp["unread"].as_str().unwrap(),
            "#2 anti_srv>#all:srv to all\n#3 human>*:global ping"
        );

        let srv_sub = client
            .get(format!("{}/api/sub?wait=0&ack=true", base_url))
            .bearer_auth(srv_key)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(
            srv_sub,
            "#3 human>*:global ping\n#4 claude_ui>#all:ui reply"
        );
    }

    #[tokio::test]
    async fn test_http_long_poll_wakes_immediately() {
        let (base_url, _) = spawn_test_server(None, Some("test-pass")).await;
        let client = Client::new();

        let waiter: Value = client
            .post(format!("{}/api/admin/sessions", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"id": "waiter", "role": ""}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let waiter_key = waiter["api_key"].as_str().unwrap().to_string();

        let sender: Value = client
            .post(format!("{}/api/admin/sessions", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"id": "sender", "role": ""}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let sender_key = sender["api_key"].as_str().unwrap().to_string();

        let poll_client = client.clone();
        let poll_url = format!("{}/api/sub?wait=10&ack=true", base_url);
        let poll_task = tokio::spawn(async move {
            poll_client
                .get(poll_url)
                .bearer_auth(waiter_key)
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap()
        });

        tokio::time::sleep(Duration::from_millis(80)).await;
        let started = tokio::time::Instant::now();

        client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(sender_key)
            .json(&json!({"target": "waiter", "payload": "wake up", "piggyback": false}))
            .send()
            .await
            .unwrap();

        let received = tokio::time::timeout(Duration::from_secs(2), poll_task)
            .await
            .unwrap()
            .unwrap();
        assert!(started.elapsed() < Duration::from_secs(2));
        assert_eq!(received, "#1 sender>waiter:wake up");
    }

    #[tokio::test]
    async fn test_remote_mcp_endpoint() {
        let (base_url, _) = spawn_test_server(None, Some("test-pass")).await;
        let client = Client::new();

        let plan_session: Value = client
            .post(format!("{}/api/admin/sessions", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"id": "gemini_plan", "role": "Plan"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let plan_key = plan_session["api_key"].as_str().unwrap();

        client
            .post(format!("{}/api/admin/rooms", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"name": "#all", "description": "All room"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/admin/rooms/assign", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"room": "#all", "session_id": "gemini_plan"}))
            .send()
            .await
            .unwrap();

        let bad_mcp = client
            .post(format!("{}/mcp?id=lg_wrong", base_url))
            .json(&json!({"jsonrpc": "2.0", "id": 0, "method": "initialize"}))
            .send()
            .await
            .unwrap();
        assert_eq!(bad_mcp.status(), StatusCode::UNAUTHORIZED);

        let init_resp: Value = client
            .post(format!("{}/mcp?id={}", base_url, plan_key))
            .json(&json!({"jsonrpc": "2.0", "id": 1, "method": "initialize"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            init_resp["result"]["serverInfo"]["version"],
            env!("CARGO_PKG_VERSION")
        );

        let tools_resp: Value = client
            .post(format!("{}/mcp?id={}", base_url, plan_key))
            .json(&json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let tools = tools_resp["result"]["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 3);

        client
            .post(format!("{}/api/admin/pub", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"sender": "human", "target": "#all", "payload": "start sprint"}))
            .send()
            .await
            .unwrap();

        let pub_resp: Value = client
            .post(format!("{}/mcp?id={}", base_url, plan_key))
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "pub",
                    "arguments": { "to": "#all", "msg": "plan ready" }
                }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            pub_resp["result"]["content"][0]["text"],
            "SENT #2\n#1 human>#all:start sprint"
        );

        let who_resp: Value = client
            .post(format!("{}/mcp?id={}", base_url, plan_key))
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": { "name": "who", "arguments": {} }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            who_resp["result"]["content"][0]["text"],
            "ME:gemini_plan[#all] USER:human\ngemini_plan(Plan)[#all]"
        );
    }

    #[tokio::test]
    async fn test_http_server_user_config_and_who() {
        let (base_url, _) = spawn_test_server(Some("secret-admin".to_string()), None).await;
        let client = Client::new();

        let unauth_config = client
            .get(format!("{}/api/admin/config", base_url))
            .send()
            .await
            .unwrap();
        assert_eq!(unauth_config.status(), StatusCode::UNAUTHORIZED);

        let initial_config: Value = client
            .get(format!("{}/api/admin/config", base_url))
            .bearer_auth("secret-admin")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(initial_config["user"], "human");
        assert_eq!(initial_config["password_from_env"], true);

        let updated_config: Value = client
            .put(format!("{}/api/admin/config", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"user": "바닐라펀치"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(updated_config["user"], "바닐라펀치");

        let created: Value = client
            .post(format!("{}/api/admin/sessions", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"id": "claude_ui", "role": "UI"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let agent_key = created["api_key"].as_str().unwrap();

        client
            .post(format!("{}/api/admin/rooms", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"name": "#개발", "description": ""}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/admin/rooms/assign", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"room": "#개발", "session_id": "claude_ui"}))
            .send()
            .await
            .unwrap();

        client
            .post(format!("{}/api/admin/pub", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"target": "#개발", "payload": "지시 테스트"}))
            .send()
            .await
            .unwrap();

        let unread = client
            .get(format!("{}/api/sub?wait=0&ack=true", base_url))
            .bearer_auth(agent_key)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(unread, "#1 바닐라펀치>#개발:지시 테스트");

        let who_text = client
            .get(format!("{}/api/who", base_url))
            .bearer_auth(agent_key)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(who_text, "ME:claude_ui[#개발] USER:바닐라펀치\nclaude_ui(UI)[#개발]");
    }

    #[tokio::test]
    async fn test_http_initial_setup_password_change_and_random_reset() {
        let (base_url, state) = spawn_test_server(None, None).await;
        let client = Client::new();

        let status_before: Value = client
            .get(format!("{}/api/auth/status", base_url))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(status_before["setup_required"], true);

        let blocked_admin = client
            .get(format!("{}/api/admin/sessions", base_url))
            .send()
            .await
            .unwrap();
        assert_eq!(blocked_admin.status(), StatusCode::UNAUTHORIZED);

        let setup_resp = client
            .post(format!("{}/api/auth/setup", base_url))
            .json(&json!({"user": "바닐라펀치", "password": "first-password"}))
            .send()
            .await
            .unwrap();
        assert_eq!(setup_resp.status(), StatusCode::OK);
        let setup_json: Value = setup_resp.json().await.unwrap();
        assert_eq!(setup_json["user"], "바닐라펀치");

        let duplicate_setup = client
            .post(format!("{}/api/auth/setup", base_url))
            .json(&json!({"user": "attacker", "password": "hacked"}))
            .send()
            .await
            .unwrap();
        assert_eq!(duplicate_setup.status(), StatusCode::FORBIDDEN);

        let status_after: Value = client
            .get(format!("{}/api/auth/status", base_url))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(status_after["setup_required"], false);

        let wrong_change = client
            .put(format!("{}/api/admin/password", base_url))
            .bearer_auth("first-password")
            .json(&json!({"current_password": "wrong", "new_password": "second-password"}))
            .send()
            .await
            .unwrap();
        assert_eq!(wrong_change.status(), StatusCode::UNAUTHORIZED);

        let ok_change = client
            .put(format!("{}/api/admin/password", base_url))
            .bearer_auth("first-password")
            .json(&json!({"current_password": "first-password", "new_password": "second-password"}))
            .send()
            .await
            .unwrap();
        assert_eq!(ok_change.status(), StatusCode::OK);

        let old_rejected = client
            .get(format!("{}/api/admin/config", base_url))
            .bearer_auth("first-password")
            .send()
            .await
            .unwrap();
        assert_eq!(old_rejected.status(), StatusCode::UNAUTHORIZED);

        let new_accepted = client
            .get(format!("{}/api/admin/config", base_url))
            .bearer_auth("second-password")
            .send()
            .await
            .unwrap();
        assert_eq!(new_accepted.status(), StatusCode::OK);

        let temp_password = state.store.reset_server_password_random().unwrap();
        assert!(temp_password.starts_with("lgpw_"));

        let second_rejected = client
            .get(format!("{}/api/admin/config", base_url))
            .bearer_auth("second-password")
            .send()
            .await
            .unwrap();
        assert_eq!(second_rejected.status(), StatusCode::UNAUTHORIZED);

        let temp_accepted = client
            .get(format!("{}/api/admin/config", base_url))
            .bearer_auth(&temp_password)
            .send()
            .await
            .unwrap();
        assert_eq!(temp_accepted.status(), StatusCode::OK);

        let status_after_reset: Value = client
            .get(format!("{}/api/auth/status", base_url))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(status_after_reset["setup_required"], false);
    }
}
