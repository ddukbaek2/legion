use crate::db::{
    format_session_line, format_who_line, format_wire_lines, format_wire_lines_with_prompts,
    AttachmentInfo, HistoryQuery, MessageRecord, RoomInfo, SessionInfo, Store, StoreError,
    WakeConfig, MAX_ATTACHMENT_BYTES,
};
use axum::{
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{Html, IntoResponse, Response},
    routing::{get, post, put},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};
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
    pub http_client: reqwest::Client,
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
    #[serde(default)]
    pub wake_url: Option<String>,
    #[serde(default)]
    pub auto_wake: Option<bool>,
}

#[derive(Deserialize)]
pub struct CreateRoomReq {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub system_prompt: String,
}

#[derive(Deserialize)]
pub struct UpdateRoomReq {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub auto_wake: Option<bool>,
    #[serde(default)]
    pub system_prompt: Option<String>,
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
    #[serde(default)]
    pub attachment_ids: Vec<String>,
}

#[derive(Deserialize)]
pub struct HumanPubReq {
    #[serde(default)]
    pub sender: Option<String>,
    pub target: String,
    pub payload: String,
    #[serde(default)]
    pub attachment_ids: Vec<String>,
}

#[derive(Deserialize)]
pub struct UpdateConfigReq {
    pub user: String,
}

#[derive(Deserialize)]
pub struct AttachmentUploadQuery {
    pub filename: Option<String>,
    pub room: Option<String>,
}

#[derive(Deserialize)]
pub struct AttachmentListQuery {
    pub room: Option<String>,
}

#[derive(Deserialize)]
pub struct WakeReq {
    #[serde(default)]
    pub room: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub test: bool,
}

#[derive(Serialize)]
pub struct WakeAgentSummary {
    pub id: String,
    pub unread: i64,
}

#[derive(Serialize)]
pub struct WakeReport {
    pub woken_sessions: Vec<WakeAgentSummary>,
    pub webhooks_sent: usize,
    pub webhook_errors: Vec<String>,
    pub note: String,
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
    #[serde(default)]
    pub channel: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Deserialize)]
pub struct HistoryParams {
    #[serde(default)]
    pub channel: Option<String>,
    #[serde(default)]
    pub from: Option<String>,
    #[serde(default)]
    pub since: Option<String>,
    #[serde(default)]
    pub until: Option<String>,
    #[serde(default)]
    pub q: Option<String>,
    #[serde(default)]
    pub limit: Option<i64>,
    #[serde(default)]
    pub before: Option<i64>,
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
        .route("/api/history", get(api_history))
        .route("/api/who", get(api_who))
        .route(
            "/api/attachments",
            post(api_upload_attachment)
                .layer(DefaultBodyLimit::max(MAX_ATTACHMENT_BYTES + 4096)),
        )
        .route("/api/attachments/:id", get(api_get_attachment))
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
        .route(
            "/api/admin/rooms/:name",
            put(admin_update_room).delete(admin_delete_room),
        )
        .route("/api/admin/rooms/assign", post(admin_assign_member))
        .route("/api/admin/rooms/unassign", post(admin_unassign_member))
        .route("/api/admin/logs", get(admin_logs))
        .route("/api/admin/pub", post(admin_human_pub))
        .route(
            "/api/admin/attachments",
            get(admin_list_attachments)
                .post(admin_upload_attachment)
                .layer(DefaultBodyLimit::max(MAX_ATTACHMENT_BYTES + 4096)),
        )
        .route(
            "/api/admin/attachments/:id",
            get(admin_get_attachment).delete(admin_delete_attachment),
        )
        .route(
            "/api/admin/config",
            get(admin_get_config).put(admin_update_config),
        )
        .route("/api/admin/password", put(admin_update_password))
        .route(
            "/api/admin/wake-config",
            get(admin_get_wake_config).put(admin_update_wake_config),
        )
        .route("/api/admin/wake", post(admin_wake))
        .layer(CorsLayer::permissive())
        .with_state(state)
}

pub async fn run_server(
    bind: &str,
    data_dir: &str,
    key_file: Option<&str>,
    server_password: Option<String>,
    server_user: Option<String>,
    reset_password: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let store = Store::open_encrypted(data_dir, key_file)?;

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
    let http_client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    let state = Arc::new(AppState {
        store,
        server_password,
        tx,
        http_client,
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
        Json(json!({ "setup_required": setup_required, "version": env!("CARGO_PKG_VERSION") })),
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

fn format_unread_with_prompts(store: &Store, messages: &[MessageRecord]) -> String {
    if messages.is_empty() {
        return "EMPTY".to_string();
    }
    let prompts = store.room_system_prompts().unwrap_or_default();
    format_wire_lines_with_prompts(messages, &prompts)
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
    match state.store.insert_message_with_attachments(
        &session.id,
        &request.target,
        &request.payload,
        &request.attachment_ids,
    ) {
        Ok(message) => {
            let _ = state.tx.send(message.id);
            spawn_auto_wake_for_message(
                state.clone(),
                message.target.clone(),
                session.id.clone(),
                message.id,
            );
            let unread = if request.piggyback {
                state
                    .store
                    .fetch_unread(&session.id, true)
                    .map(|messages| format_unread_with_prompts(&state.store, &messages))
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
        Err(StoreError::Validation(message)) => {
            (StatusCode::BAD_REQUEST, Json(json!({"error": message})))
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
        match state.store.fetch_unread_scoped(
            &session.id,
            query.channel.as_deref(),
            query.limit,
            query.ack,
        ) {
            Ok(messages) if !messages.is_empty() => {
                return (
                    StatusCode::OK,
                    format_unread_with_prompts(&state.store, &messages),
                );
            }
            Ok(_) => {
                if query.wait == 0 || tokio::time::Instant::now() >= deadline {
                    return (StatusCode::OK, "EMPTY".to_string());
                }
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                let _ = tokio::time::timeout(remaining, receiver.recv()).await;
            }
            Err(StoreError::Forbidden(message)) => {
                return (StatusCode::FORBIDDEN, format!("ERR {}", message));
            }
            Err(StoreError::Validation(message)) => {
                return (StatusCode::BAD_REQUEST, format!("ERR {}", message));
            }
            Err(error) => {
                return (StatusCode::INTERNAL_SERVER_ERROR, format!("ERR {}", error));
            }
        }
    }
}

async fn api_history(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<HistoryParams>,
) -> impl IntoResponse {
    let Some(session) = resolve_session(&state, &headers, None) else {
        return (StatusCode::UNAUTHORIZED, "INVALID_KEY".to_string());
    };
    let history_query = HistoryQuery {
        channel: query.channel,
        from: query.from,
        since: query.since,
        until: query.until,
        query: query.q,
        limit: query.limit,
        before: query.before,
    };
    match state.store.search_history(&session.id, &history_query) {
        Ok(messages) => (StatusCode::OK, format_wire_lines(&messages)),
        Err(StoreError::Forbidden(message)) => {
            (StatusCode::FORBIDDEN, format!("ERR {}", message))
        }
        Err(StoreError::Validation(message)) => {
            (StatusCode::BAD_REQUEST, format!("ERR {}", message))
        }
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, format!("ERR {}", error)),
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
        StoreError::Forbidden(message) => {
            (StatusCode::FORBIDDEN, Json(json!({"error": message})))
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
        StoreError::Forbidden(message) => (StatusCode::FORBIDDEN, message).into_response(),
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
    match state.store.update_session_with_wake(
        &id,
        &request.id,
        &request.role,
        request.wake_url.as_deref(),
        request.auto_wake,
    ) {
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
    let created = match state.store.create_room(&request.name, &request.description) {
        Ok(info) => info,
        Err(error) => return store_error_json(error),
    };
    if !request.system_prompt.trim().is_empty() {
        match state.store.update_room(
            &created.name,
            None,
            None,
            None,
            Some(&request.system_prompt),
        ) {
            Ok(updated) => return (StatusCode::OK, Json(serde_json::to_value(updated).unwrap())),
            Err(error) => return store_error_json(error),
        }
    }
    (StatusCode::OK, Json(serde_json::to_value(created).unwrap()))
}

async fn admin_update_room(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(name): Path<String>,
    Json(request): Json<UpdateRoomReq>,
) -> impl IntoResponse {
    if !check_admin(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    match state.store.update_room(
        &name,
        request.name.as_deref(),
        request.description.as_deref(),
        request.auto_wake,
        request.system_prompt.as_deref(),
    ) {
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
        Ok(maybe_event_id) => {
            if let Some(event_id) = maybe_event_id {
                let _ = state.tx.send(event_id);
            }
            StatusCode::OK.into_response()
        }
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
        Ok(maybe_event_id) => {
            if let Some(event_id) = maybe_event_id {
                let _ = state.tx.send(event_id);
            }
            StatusCode::OK.into_response()
        }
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
            Json(json!({ "user": user, "password_from_env": password_from_env, "version": env!("CARGO_PKG_VERSION") })),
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
    match state.store.insert_message_with_attachments(
        &resolved_sender,
        &request.target,
        &request.payload,
        &request.attachment_ids,
    ) {
        Ok(message) => {
            let _ = state.tx.send(message.id);
            spawn_auto_wake_for_message(
                state.clone(),
                request.target.clone(),
                resolved_sender,
                message.id,
            );
            (StatusCode::OK, Json(json!({"id": message.id})))
        }
        Err(error) => store_error_json(error),
    }
}

fn header_content_type(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
}

async fn api_upload_attachment(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<AttachmentUploadQuery>,
    body: Bytes,
) -> impl IntoResponse {
    let Some(session) = resolve_session(&state, &headers, None) else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "INVALID_KEY"})),
        );
    };
    let filename = query.filename.as_deref().unwrap_or("file.bin");
    let target_room = query
        .room
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .or_else(|| session.rooms.first().map(String::as_str))
        .unwrap_or("*");
    let content_type = header_content_type(&headers);
    match state
        .store
        .create_attachment(&session.id, target_room, filename, content_type, &body)
    {
        Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
        Err(error) => store_error_json(error),
    }
}

fn is_session_allowed_for_attachment(session: &SessionInfo, attachment: &AttachmentInfo) -> bool {
    if attachment.sender == session.id {
        return true;
    }
    if attachment.room == session.id {
        return true;
    }
    if attachment.room.starts_with('#') {
        return session.rooms.iter().any(|room| room == &attachment.room);
    }
    if attachment.room == "*" {
        return !session.rooms.is_empty();
    }
    false
}

async fn api_get_attachment(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let Some(session) = resolve_session(&state, &headers, None) else {
        return (StatusCode::UNAUTHORIZED, "INVALID_KEY").into_response();
    };
    match state.store.get_attachment_with_bytes(&id) {
        Ok((info, bytes)) => {
            if !is_session_allowed_for_attachment(&session, &info) {
                return (StatusCode::FORBIDDEN, "FORBIDDEN").into_response();
            }
            build_attachment_response(info, bytes)
        }
        Err(error) => store_error_status(error),
    }
}

async fn admin_list_attachments(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<AttachmentListQuery>,
) -> impl IntoResponse {
    if !check_admin(&state, &headers) {
        return (StatusCode::UNAUTHORIZED, Json(Vec::<AttachmentInfo>::new()));
    }
    match state.store.list_attachments(query.room.as_deref()) {
        Ok(items) => (StatusCode::OK, Json(items)),
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, Json(Vec::new())),
    }
}

async fn admin_upload_attachment(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<AttachmentUploadQuery>,
    body: Bytes,
) -> impl IntoResponse {
    if !check_admin(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let sender = state
        .store
        .get_server_user()
        .unwrap_or_else(|_| "human".to_string());
    let filename = query.filename.as_deref().unwrap_or("file.bin");
    let target_room = query
        .room
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("#general");
    let content_type = header_content_type(&headers);
    match state
        .store
        .create_attachment(&sender, target_room, filename, content_type, &body)
    {
        Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn admin_get_attachment(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if !check_admin(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match state.store.get_attachment_with_bytes(&id) {
        Ok((info, bytes)) => build_attachment_response(info, bytes),
        Err(error) => store_error_status(error),
    }
}

async fn admin_delete_attachment(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if !check_admin(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match state.store.delete_attachment(&id) {
        Ok(_) => StatusCode::OK.into_response(),
        Err(error) => store_error_status(error),
    }
}

fn percent_encode_utf8(input: &str) -> String {
    let mut encoded = String::new();
    for byte in input.as_bytes() {
        let is_unreserved = matches!(
            *byte,
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~'
        );
        if is_unreserved {
            encoded.push(*byte as char);
        }
        else {
            encoded.push_str(&format!("%{:02X}", byte));
        }
    }
    encoded
}

fn ascii_fallback_filename(input: &str) -> String {
    let ascii: String = input
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || matches!(character, '.' | '-' | '_') {
                character
            }
            else {
                '_'
            }
        })
        .collect();
    if ascii.trim_matches('_').is_empty() {
        return "attachment.bin".to_string();
    }
    ascii
}

fn build_attachment_response(info: AttachmentInfo, bytes: Vec<u8>) -> Response {
    let content_type_header = HeaderValue::from_str(&info.mime_type)
        .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream"));
    let ascii_name = ascii_fallback_filename(&info.filename);
    let encoded_name = percent_encode_utf8(&info.filename);
    let disposition_value = format!(
        "inline; filename=\"{}\"; filename*=UTF-8''{}",
        ascii_name, encoded_name
    );
    let disposition_header = HeaderValue::from_str(&disposition_value)
        .unwrap_or_else(|_| HeaderValue::from_static("inline"));

    let mut response = (StatusCode::OK, bytes).into_response();
    let response_headers = response.headers_mut();
    response_headers.insert(header::CONTENT_TYPE, content_type_header);
    response_headers.insert(header::CONTENT_DISPOSITION, disposition_header);
    response_headers.insert(
        header::HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    response_headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, max-age=3600"),
    );
    response
}

async fn admin_get_wake_config(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !check_admin(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    match state.store.get_wake_config() {
        Ok(config) => (StatusCode::OK, Json(serde_json::to_value(config).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn admin_update_wake_config(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(config): Json<WakeConfig>,
) -> impl IntoResponse {
    if !check_admin(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    match state.store.set_wake_config(&config) {
        Ok(saved) => (StatusCode::OK, Json(serde_json::to_value(saved).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn admin_wake(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<WakeReq>,
) -> impl IntoResponse {
    if !check_admin(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let server_user = state
        .store
        .get_server_user()
        .unwrap_or_else(|_| "human".to_string());
    let reason = if request.test {
        "test"
    }
    else {
        "manual"
    };
    let report = dispatch_wake(
        &state,
        reason,
        request.room.as_deref(),
        request.session_id.as_deref(),
        None,
        &server_user,
        None,
        request.message.as_deref(),
        false,
    )
    .await;
    (StatusCode::OK, Json(serde_json::to_value(report).unwrap()))
}

fn spawn_auto_wake_for_message(
    state: Arc<AppState>,
    target: String,
    sender: String,
    message_id: i64,
) {
    let any_agent_auto_wake = state
        .store
        .list_sessions()
        .map(|sessions| sessions.iter().any(|session| session.auto_wake))
        .unwrap_or(false);
    let any_channel_auto_wake = state
        .store
        .list_rooms()
        .map(|rooms| rooms.iter().any(|room| room.auto_wake))
        .unwrap_or(false);
    if !any_agent_auto_wake && !any_channel_auto_wake {
        return;
    }

    tokio::spawn(async move {
        if target.starts_with('#') {
            let _ = dispatch_wake(
                &state,
                "auto_message",
                Some(&target),
                None,
                Some(sender.as_str()),
                &sender,
                Some(message_id),
                None,
                true,
            )
            .await;
        }
        else if target == "*" {
            let _ = dispatch_wake(
                &state,
                "auto_message",
                None,
                None,
                Some(sender.as_str()),
                &sender,
                Some(message_id),
                None,
                true,
            )
            .await;
        }
        else {
            let _ = dispatch_wake(
                &state,
                "auto_message",
                None,
                Some(&target),
                Some(sender.as_str()),
                &sender,
                Some(message_id),
                None,
                true,
            )
            .await;
        }
    });
}

async fn dispatch_wake(
    state: &AppState,
    reason: &str,
    room_filter: Option<&str>,
    session_filter: Option<&str>,
    exclude_sender: Option<&str>,
    sender_label: &str,
    message_id: Option<i64>,
    note: Option<&str>,
    only_auto_wake: bool,
) -> WakeReport {
    let _ = state.tx.send(0);

    let sessions = state.store.list_sessions().unwrap_or_default();
    let rooms = state.store.list_rooms().unwrap_or_default();
    let auto_wake_rooms: HashSet<String> = rooms
        .iter()
        .filter(|room| room.auto_wake)
        .map(|room| room.name.clone())
        .collect();
    let wake_config = state.store.get_wake_config().unwrap_or(WakeConfig {
        webhook_url: String::new(),
        webhook_token: String::new(),
    });

    let normalized_room = room_filter.and_then(|value| {
        let trimmed = value.trim();
        if trimmed.is_empty() {
            return None;
        }
        if let Some(matched_by_id) = rooms.iter().find(|room| room.id == trimmed) {
            return Some(matched_by_id.name.clone());
        }
        if trimmed.starts_with('#') {
            crate::db::normalize_room(trimmed)
        }
        else {
            Some(format!("#{}", trimmed))
        }
    });

    let trimmed_session_filter = session_filter
        .map(str::trim)
        .filter(|value| !value.is_empty());

    let mut targets: Vec<SessionInfo> = Vec::new();
    let mut seen_ids = HashSet::new();
    for session in sessions {
        if let Some(excluded) = exclude_sender {
            if session.id == excluded {
                continue;
            }
        }
        if let Some(expected_id) = trimmed_session_filter {
            if session.id != expected_id {
                continue;
            }
        }
        else if let Some(ref expected_room) = normalized_room {
            if !session.rooms.iter().any(|room| room == expected_room) {
                continue;
            }
        }
        else if session.rooms.is_empty() && reason != "test" {
            continue;
        }

        if only_auto_wake {
            let allowed_by_channel = match normalized_room {
                Some(ref expected_room) => auto_wake_rooms.contains(expected_room),
                None if trimmed_session_filter.is_some() => false,
                None => session.rooms.iter().any(|room| auto_wake_rooms.contains(room)),
            };
            if !session.auto_wake && !allowed_by_channel {
                continue;
            }
        }

        if seen_ids.insert(session.id.clone()) {
            targets.push(session);
        }
    }

    let mut woken_sessions = Vec::new();
    let mut webhook_groups: BTreeMap<String, Vec<WakeAgentSummary>> = BTreeMap::new();

    for session in &targets {
        let unread_count = match normalized_room {
            Some(ref expected_room) if trimmed_session_filter.is_none() => state
                .store
                .count_unread_for_channel(&session.id, expected_room)
                .unwrap_or(0),
            _ => state.store.count_unread_for_session(&session.id).unwrap_or(0),
        };
        let summary = WakeAgentSummary {
            id: session.id.clone(),
            unread: unread_count,
        };
        woken_sessions.push(WakeAgentSummary {
            id: session.id.clone(),
            unread: unread_count,
        });

        let effective_url = if !session.wake_url.trim().is_empty() {
            session.wake_url.trim().to_string()
        }
        else {
            wake_config.webhook_url.trim().to_string()
        };
        if !effective_url.is_empty() {
            webhook_groups
                .entry(effective_url)
                .or_default()
                .push(summary);
        }
    }

    if reason == "test" && webhook_groups.is_empty() && !wake_config.webhook_url.trim().is_empty() {
        webhook_groups.insert(wake_config.webhook_url.trim().to_string(), Vec::new());
    }

    let target_label = if let Some(expected_id) = trimmed_session_filter {
        expected_id.to_string()
    }
    else if let Some(ref expected_room) = normalized_room {
        expected_room.clone()
    }
    else {
        "*".to_string()
    };

    let mut webhooks_sent: usize = 0;
    let mut webhook_errors: Vec<String> = Vec::new();

    for (webhook_url, group_agents) in webhook_groups {
        let payload_json = json!({
            "event": "wake",
            "reason": reason,
            "target": target_label,
            "sender": sender_label,
            "message_id": message_id,
            "agents": group_agents,
            "note": note.unwrap_or("")
        });

        let mut request_builder = state.http_client.post(&webhook_url).json(&payload_json);
        if !wake_config.webhook_token.trim().is_empty() {
            request_builder = request_builder.bearer_auth(wake_config.webhook_token.trim());
        }
        match request_builder.send().await {
            Ok(response) => {
                if response.status().is_success() {
                    webhooks_sent += 1;
                }
                else {
                    webhook_errors.push(format!("{} -> HTTP {}", webhook_url, response.status()));
                }
            }
            Err(error) => {
                webhook_errors.push(format!("{} -> {}", webhook_url, error));
            }
        }
    }

    let report_note = if woken_sessions.is_empty() && webhooks_sent == 0 && webhook_errors.is_empty() {
        "깨울 대상 에이전트나 Webhook URL이 없습니다.".to_string()
    }
    else if webhooks_sent > 0 && webhook_errors.is_empty() {
        format!(
            "롱폴링 신호 전송 ({}개 에이전트), Webhook {}건 발송 완료",
            woken_sessions.len(),
            webhooks_sent
        )
    }
    else if !webhook_errors.is_empty() {
        format!(
            "롱폴링 신호 전송 ({}개 에이전트), Webhook {}건 성공 / 실패: {}",
            woken_sessions.len(),
            webhooks_sent,
            webhook_errors.join("; ")
        )
    }
    else {
        format!(
            "롱폴링 대기 에이전트 {}명에게 깨우기 신호 전송됨 (Webhook 미설정)",
            woken_sessions.len()
        )
    };

    WakeReport {
        woken_sessions,
        webhooks_sent,
        webhook_errors,
        note: report_note,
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
                "name": "send",
                "description": "Send msg to session ID or #channel. Returns unread inbox.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "to": { "type": "string", "description": "Target ID or #channel" },
                        "msg": { "type": "string", "description": "Compact 1-line message" }
                    },
                    "required": ["to", "msg"]
                }
            },
            {
                "name": "read",
                "description": "Read unread msgs (all or #channel) or search channel history.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "channel": { "type": "string", "description": "Filter #channel or ID" },
                        "history": { "type": "boolean", "description": "Read past logs (no ack)" },
                        "from": { "type": "string", "description": "Filter sender" },
                        "since": { "type": "string", "description": "Start UTC date/time" },
                        "until": { "type": "string", "description": "End UTC date/time" },
                        "query": { "type": "string", "description": "AND/OR/NOT search" },
                        "limit": { "type": "integer", "description": "Max rows" },
                        "before": { "type": "integer", "description": "Page before msg id" }
                    }
                }
            },
            {
                "name": "channel",
                "description": "Show my assigned channels & all sessions.",
                "inputSchema": { "type": "object", "properties": {} }
            }
        ]
    })
}

fn handle_mcp_tool(state: &AppState, session: &SessionInfo, tool: &str, arguments: &Value) -> String {
    match tool {
        "send" => {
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
                        .map(|messages| format_unread_with_prompts(&state.store, &messages))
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
        "read" => {
            let channel = arguments
                .get("channel")
                .and_then(|value| value.as_str())
                .map(str::to_string);
            let history_mode = arguments
                .get("history")
                .and_then(|value| value.as_bool())
                .unwrap_or(false);
            let from = arguments
                .get("from")
                .and_then(|value| value.as_str())
                .map(str::to_string);
            let since = arguments
                .get("since")
                .and_then(|value| value.as_str())
                .map(str::to_string);
            let until = arguments
                .get("until")
                .and_then(|value| value.as_str())
                .map(str::to_string);
            let query = arguments
                .get("query")
                .and_then(|value| value.as_str())
                .map(str::to_string);
            let limit = arguments.get("limit").and_then(|value| value.as_i64());
            let before = arguments.get("before").and_then(|value| value.as_i64());

            let use_history = history_mode
                || from.is_some()
                || since.is_some()
                || until.is_some()
                || query.is_some()
                || before.is_some();

            if use_history {
                let history_query = HistoryQuery {
                    channel,
                    from,
                    since,
                    until,
                    query,
                    limit,
                    before,
                };
                state
                    .store
                    .search_history(&session.id, &history_query)
                    .map(|messages| format_wire_lines(&messages))
                    .unwrap_or_else(|error| format!("ERR {}", error))
            }
            else {
                let unread_limit = limit.map(|value| value.max(1) as usize);
                state
                    .store
                    .fetch_unread_scoped(&session.id, channel.as_deref(), unread_limit, true)
                    .map(|messages| format_unread_with_prompts(&state.store, &messages))
                    .unwrap_or_else(|error| format!("ERR {}", error))
            }
        }
        "channel" => {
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
    use crate::db::tests::strip_wire_timestamps;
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
            http_client: Client::new(),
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
            .bearer_auth("wrong_key")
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
            strip_wire_timestamps(ui_pub_resp["unread"].as_str().unwrap()),
            "#6 anti_srv>#all:srv to all\n#7 human>*:global ping"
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
            strip_wire_timestamps(&srv_sub),
            "#7 human>*:global ping\n#8 claude_ui>#all:ui reply"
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
        assert_eq!(strip_wire_timestamps(&received), "#1 sender>waiter:wake up");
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
            .post(format!("{}/mcp?id=wrong_key", base_url))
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
        let tool_names: Vec<&str> = tools
            .iter()
            .filter_map(|item| item.get("name").and_then(|value| value.as_str()))
            .collect();
        assert_eq!(tool_names, vec!["send", "read", "channel"]);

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
                    "name": "send",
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
            strip_wire_timestamps(pub_resp["result"]["content"][0]["text"].as_str().unwrap()),
            "SENT #3\n#2 human>#all:start sprint"
        );

        let who_resp: Value = client
            .post(format!("{}/mcp?id={}", base_url, plan_key))
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": { "name": "channel", "arguments": {} }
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
            .json(&json!({"user": "관리자"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(updated_config["user"], "관리자");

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
            .json(&json!({"target": "#개발", "payload": "테스트 메시지"}))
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
        assert_eq!(strip_wire_timestamps(&unread), "#2 관리자>#개발:테스트 메시지");

        let who_text = client
            .get(format!("{}/api/who", base_url))
            .bearer_auth(agent_key)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(who_text, "ME:claude_ui[#개발] USER:관리자\nclaude_ui(UI)[#개발]");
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
            .json(&json!({"user": "관리자", "password": "first-password"}))
            .send()
            .await
            .unwrap();
        assert_eq!(setup_resp.status(), StatusCode::OK);
        let setup_json: Value = setup_resp.json().await.unwrap();
        assert_eq!(setup_json["user"], "관리자");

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
        assert_eq!(temp_password.len(), 16);
        assert!(!temp_password.starts_with("lgpw_"));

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

    #[tokio::test]
    async fn test_http_attachments_upload_download_room_isolation_and_delete() {
        let (base_url, _) = spawn_test_server(Some("secret-admin".to_string()), None).await;
        let client = Client::new();

        client
            .post(format!("{}/api/admin/rooms", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"name": "#ui", "description": "UI"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/admin/rooms", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"name": "#srv", "description": "SRV"}))
            .send()
            .await
            .unwrap();

        let ui_session: Value = client
            .post(format!("{}/api/admin/sessions", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"id": "claude_ui", "role": "UI"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let ui_key = ui_session["api_key"].as_str().unwrap().to_string();

        let srv_session: Value = client
            .post(format!("{}/api/admin/sessions", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"id": "anti_srv", "role": "SRV"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let srv_key = srv_session["api_key"].as_str().unwrap().to_string();

        client
            .post(format!("{}/api/admin/rooms/assign", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"room": "#ui", "session_id": "claude_ui"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/admin/rooms/assign", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"room": "#srv", "session_id": "anti_srv"}))
            .send()
            .await
            .unwrap();

        let unauth_upload = client
            .post(format!("{}/api/admin/attachments?filename=test.html&room=%23ui", base_url))
            .body("<h1>hi</h1>")
            .send()
            .await
            .unwrap();
        assert_eq!(unauth_upload.status(), StatusCode::UNAUTHORIZED);

        let upload_resp = client
            .post(format!(
                "{}/api/admin/attachments?filename=report.html&room=%23ui",
                base_url
            ))
            .bearer_auth("secret-admin")
            .body("<h1>Legion Report</h1>")
            .send()
            .await
            .unwrap();
        assert_eq!(upload_resp.status(), StatusCode::OK);
        let uploaded: Value = upload_resp.json().await.unwrap();
        let attachment_id = uploaded["id"].as_str().unwrap().to_string();
        assert_eq!(uploaded["mime_type"], "text/html");

        let pub_resp = client
            .post(format!("{}/api/admin/pub", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({
                "target": "#ui",
                "payload": "리포트 첨부 https://example.com/docs",
                "attachment_ids": [attachment_id]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(pub_resp.status(), StatusCode::OK);

        let admin_list: Value = client
            .get(format!("{}/api/admin/attachments?room=%23ui", base_url))
            .bearer_auth("secret-admin")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(admin_list.as_array().unwrap().len(), 1);

        let ui_download = client
            .get(format!("{}/api/attachments/{}", base_url, attachment_id))
            .bearer_auth(&ui_key)
            .send()
            .await
            .unwrap();
        assert_eq!(ui_download.status(), StatusCode::OK);
        assert_eq!(
            ui_download
                .headers()
                .get("x-content-type-options")
                .and_then(|value| value.to_str().ok()),
            Some("nosniff")
        );
        assert_eq!(ui_download.text().await.unwrap(), "<h1>Legion Report</h1>");

        let srv_forbidden = client
            .get(format!("{}/api/attachments/{}", base_url, attachment_id))
            .bearer_auth(&srv_key)
            .send()
            .await
            .unwrap();
        assert_eq!(srv_forbidden.status(), StatusCode::FORBIDDEN);

        let wire_unread = client
            .get(format!("{}/api/sub?wait=0&ack=true", base_url))
            .bearer_auth(&ui_key)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(
            strip_wire_timestamps(&wire_unread),
            format!(
                "#3 human>#ui:리포트 첨부 https://example.com/docs [att:{}:report.html]",
                attachment_id
            )
        );

        let delete_resp = client
            .delete(format!(
                "{}/api/admin/attachments/{}",
                base_url, attachment_id
            ))
            .bearer_auth("secret-admin")
            .send()
            .await
            .unwrap();
        assert_eq!(delete_resp.status(), StatusCode::OK);

        let after_delete = client
            .get(format!("{}/api/admin/attachments/{}", base_url, attachment_id))
            .bearer_auth("secret-admin")
            .send()
            .await
            .unwrap();
        assert_eq!(after_delete.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_http_wake_config_and_manual_wake_webhook() {
        let received_payloads: Arc<std::sync::Mutex<Vec<(Option<String>, Value)>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let captured_clone = received_payloads.clone();

        let hook_router = Router::new().route(
            "/hook",
            post(move |headers: HeaderMap, Json(payload): Json<Value>| {
                let target_clone = captured_clone.clone();
                async move {
                    let auth_header = headers
                        .get("authorization")
                        .and_then(|value| value.to_str().ok())
                        .map(str::to_string);
                    target_clone.lock().unwrap().push((auth_header, payload));
                    StatusCode::OK
                }
            }),
        );
        let hook_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hook_address = hook_listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(hook_listener, hook_router).await.unwrap();
        });
        let hook_url = format!("http://{}/hook", hook_address);

        let (base_url, _) = spawn_test_server(Some("secret-admin".to_string()), None).await;
        let client = Client::new();

        client
            .post(format!("{}/api/admin/rooms", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"name": "#dev", "description": "Dev"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/admin/sessions", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"id": "worker_1", "role": "Dev"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/admin/rooms/assign", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"room": "#dev", "session_id": "worker_1"}))
            .send()
            .await
            .unwrap();

        client
            .post(format!("{}/api/admin/pub", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"target": "#dev", "payload": "accumulated task"}))
            .send()
            .await
            .unwrap();

        let put_wake = client
            .put(format!("{}/api/admin/wake-config", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({
                "webhook_url": hook_url,
                "webhook_token": "hook-secret"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(put_wake.status(), StatusCode::OK);

        // When both channel and agent have auto_wake == false, publishing does NOT auto-wake.
        client
            .post(format!("{}/api/admin/pub", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"target": "#dev", "payload": "quiet message"}))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(received_payloads.lock().unwrap().len(), 0);

        let wake_resp: Value = client
            .post(format!("{}/api/admin/wake", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"room": "#dev", "message": "process backlog"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(wake_resp["webhooks_sent"], 1);
        assert_eq!(wake_resp["woken_sessions"][0]["id"], "worker_1");
        assert_eq!(wake_resp["woken_sessions"][0]["unread"], 2);

        {
            let captured = received_payloads.lock().unwrap();
            assert_eq!(captured.len(), 1);
            assert_eq!(captured[0].0.as_deref(), Some("Bearer hook-secret"));
            assert_eq!(captured[0].1["event"], "wake");
            assert_eq!(captured[0].1["reason"], "manual");
            assert_eq!(captured[0].1["target"], "#dev");
            assert_eq!(captured[0].1["agents"][0]["id"], "worker_1");
            assert_eq!(captured[0].1["agents"][0]["unread"], 2);
        }

        // Enabling auto_wake on channel #dev triggers automatic webhook on message.
        let room_update = client
            .put(format!("{}/api/admin/rooms/%23dev", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"auto_wake": true}))
            .send()
            .await
            .unwrap();
        assert_eq!(room_update.status(), StatusCode::OK);
        let room_json: Value = room_update.json().await.unwrap();
        assert_eq!(room_json["auto_wake"], true);

        client
            .post(format!("{}/api/admin/pub", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"target": "#dev", "payload": "auto wake channel ping"}))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(received_payloads.lock().unwrap().len(), 2);

        // Turn off channel auto_wake, turn on agent auto_wake, and verify DM wakes worker_1.
        client
            .put(format!("{}/api/admin/rooms/%23dev", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"auto_wake": false}))
            .send()
            .await
            .unwrap();
        client
            .put(format!("{}/api/admin/sessions/worker_1", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"id": "worker_1", "role": "Dev", "auto_wake": true}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/admin/pub", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"target": "worker_1", "payload": "direct auto wake"}))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(received_payloads.lock().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn test_http_history_and_mcp_read_search() {
        let (base_url, state) = spawn_test_server(Some("secret-admin".to_string()), None).await;
        let client = Client::new();

        client
            .post(format!("{}/api/admin/rooms", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"name": "#dev", "description": "Dev"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/admin/rooms", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"name": "#secret", "description": "Secret"}))
            .send()
            .await
            .unwrap();

        let worker_created: Value = client
            .post(format!("{}/api/admin/sessions", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"id": "worker_1", "role": "Dev"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let worker_key = worker_created["api_key"].as_str().unwrap().to_string();

        client
            .post(format!("{}/api/admin/rooms/assign", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"room": "#dev", "session_id": "worker_1"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/admin/rooms/assign", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"room": "#secret", "session_id": "worker_1"}))
            .send()
            .await
            .unwrap();

        client
            .post(format!("{}/api/admin/pub", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"target": "#dev", "payload": "design oauth login flow"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(&worker_key)
            .json(&json!({"target": "#dev", "payload": "implemented jwt token api-key"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(&worker_key)
            .json(&json!({"target": "#secret", "payload": "secret token leak check"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/admin/pub", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"target": "#dev", "payload": "legacy oauth draft note"}))
            .send()
            .await
            .unwrap();

        // Late-joining agent assigned only to #dev.
        let late_created: Value = client
            .post(format!("{}/api/admin/sessions", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"id": "late_agent", "role": "Reviewer"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let late_key = late_created["api_key"].as_str().unwrap().to_string();
        client
            .post(format!("{}/api/admin/rooms/assign", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"room": "#dev", "session_id": "late_agent"}))
            .send()
            .await
            .unwrap();

        // 1. Read full prior history in #dev (includes system join events).
        let full_history = client
            .get(format!("{}/api/history?channel=%23dev&limit=50", base_url))
            .bearer_auth(&late_key)
            .send()
            .await
            .unwrap();
        assert_eq!(full_history.status(), StatusCode::OK);
        let full_text = full_history.text().await.unwrap();
        assert_eq!(
            strip_wire_timestamps(&full_text),
            "#1 system>#dev:worker_1 joined\n#3 human>#dev:design oauth login flow\n#4 worker_1>#dev:implemented jwt token api-key\n#6 human>#dev:legacy oauth draft note\n#7 system>#dev:late_agent joined"
        );

        // 2. Unassigned #secret returns 403 FORBIDDEN.
        let forbidden_resp = client
            .get(format!("{}/api/history?channel=%23secret", base_url))
            .bearer_auth(&late_key)
            .send()
            .await
            .unwrap();
        assert_eq!(forbidden_resp.status(), StatusCode::FORBIDDEN);

        // 3. Boolean query (OR / AND / NOT) + sender filter.
        let search_resp = client
            .get(format!(
                "{}/api/history",
                base_url
            ))
            .bearer_auth(&late_key)
            .query(&[
                ("channel", "#dev"),
                ("q", "(oauth OR jwt) AND -draft"),
                ("since", "2000-01-01"),
                ("until", "2099-12-31"),
            ])
            .send()
            .await
            .unwrap();
        assert_eq!(search_resp.status(), StatusCode::OK);
        assert_eq!(
            strip_wire_timestamps(&search_resp.text().await.unwrap()),
            "#3 human>#dev:design oauth login flow\n#4 worker_1>#dev:implemented jwt token api-key"
        );

        let from_worker = client
            .get(format!("{}/api/history", base_url))
            .bearer_auth(&late_key)
            .query(&[("channel", "#dev"), ("from", "worker_1")])
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(
            strip_wire_timestamps(&from_worker),
            "#4 worker_1>#dev:implemented jwt token api-key"
        );

        // 4. Pagination with before=6&limit=1.
        let paged_resp = client
            .get(format!(
                "{}/api/history?channel=%23dev&before=6&limit=1",
                base_url
            ))
            .bearer_auth(&late_key)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(
            strip_wire_timestamps(&paged_resp),
            "#4 worker_1>#dev:implemented jwt token api-key"
        );

        // 5. Invalid timestamp / query returns 400.
        let bad_time = client
            .get(format!("{}/api/history?since=not-a-date", base_url))
            .bearer_auth(&late_key)
            .send()
            .await
            .unwrap();
        assert_eq!(bad_time.status(), StatusCode::BAD_REQUEST);

        let bad_query = client
            .get(format!("{}/api/history?q=%28unclosed", base_url))
            .bearer_auth(&late_key)
            .send()
            .await
            .unwrap();
        assert_eq!(bad_query.status(), StatusCode::BAD_REQUEST);

        // 6. Remote MCP read with history args works and preserves unread cursor.
        let mcp_history_resp: Value = client
            .post(format!("{}/mcp", base_url))
            .bearer_auth(&late_key)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 10,
                "method": "tools/call",
                "params": {
                    "name": "read",
                    "arguments": { "channel": "#dev", "query": "jwt OR \"draft note\"" }
                }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            strip_wire_timestamps(mcp_history_resp["result"]["content"][0]["text"].as_str().unwrap()),
            "#4 worker_1>#dev:implemented jwt token api-key\n#6 human>#dev:legacy oauth draft note"
        );

        let late_state = state.store.resolve_by_key(&late_key).unwrap().unwrap();
        assert_eq!(late_state.last_read_id, 0);
        assert_eq!(late_state.room_unread.get("#dev"), Some(&0));

        // 7. Late-joining agent does NOT get flooded by pre-join messages on unread read().
        let mcp_empty_resp: Value = client
            .post(format!("{}/mcp", base_url))
            .bearer_auth(&late_key)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 11,
                "method": "tools/call",
                "params": { "name": "read", "arguments": {} }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(mcp_empty_resp["result"]["content"][0]["text"], "EMPTY");

        // 8. A new message sent after joining IS delivered via unread read().
        client
            .post(format!("{}/api/admin/pub", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"target": "#dev", "payload": "new task after join"}))
            .send()
            .await
            .unwrap();
        let mcp_new_resp: Value = client
            .post(format!("{}/mcp", base_url))
            .bearer_auth(&late_key)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 12,
                "method": "tools/call",
                "params": { "name": "read", "arguments": {} }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            strip_wire_timestamps(mcp_new_resp["result"]["content"][0]["text"].as_str().unwrap()),
            "#8 human>#dev:new task after join"
        );
    }

    #[tokio::test]
    async fn test_http_per_channel_cursor_channel_id_rename_system_events_and_prompt() {
        let (base_url, _state) = spawn_test_server(Some("secret-admin".to_string()), None).await;
        let client = Client::new();

        let ui_room: Value = client
            .post(format!("{}/api/admin/rooms", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({
                "name": "#ui",
                "description": "UI",
                "system_prompt": "Always cite file:line."
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let ui_channel_id = ui_room["id"].as_str().unwrap().to_string();
        assert_eq!(ui_channel_id.len(), 32);

        client
            .post(format!("{}/api/admin/rooms", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"name": "#backend", "description": "Backend"}))
            .send()
            .await
            .unwrap();

        let w1: Value = client
            .post(format!("{}/api/admin/sessions", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"id": "worker_1", "role": "Full"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let w1_key = w1["api_key"].as_str().unwrap().to_string();

        client
            .post(format!("{}/api/admin/sessions", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"id": "worker_2", "role": "UI"}))
            .send()
            .await
            .unwrap();

        client
            .post(format!("{}/api/admin/rooms/assign", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"room": ui_channel_id, "session_id": "worker_1"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/admin/rooms/assign", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"room": "#backend", "session_id": "worker_1"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/admin/rooms/assign", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"room": "#ui", "session_id": "worker_2"}))
            .send()
            .await
            .unwrap();

        client
            .post(format!("{}/api/admin/pub", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"target": "#ui", "payload": "button padding"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/admin/pub", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"target": "#backend", "payload": "db index"}))
            .send()
            .await
            .unwrap();

        // Channel-scoped wake for #ui counts only #ui unread (worker_1 has 2: worker_2 joined + button padding).
        let wake_ui: Value = client
            .post(format!("{}/api/admin/wake", base_url))
            .bearer_auth("secret-admin")
            .json(&json!({"room": ui_channel_id}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let woken_w1 = wake_ui["woken_sessions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["id"] == "worker_1")
            .unwrap();
        assert_eq!(woken_w1["unread"], 2);

        // Read ONLY #ui via /api/sub?channel=<id>; injects [SYS #ui] and keeps #backend unread!
        let sub_ui = client
            .get(format!("{}/api/sub?wait=0&channel={}", base_url, ui_channel_id))
            .bearer_auth(&w1_key)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(
            strip_wire_timestamps(&sub_ui),
            "[SYS #ui] Always cite file:line.\n#3 system>#ui:worker_2 joined\n#4 human>#ui:button padding"
        );

        // Second read on #ui returns EMPTY (no [SYS] header).
        let sub_ui_empty = client
            .get(format!("{}/api/sub?wait=0&channel=%23ui", base_url))
            .bearer_auth(&w1_key)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(sub_ui_empty, "EMPTY");

        // Reading #backend via MCP still returns #backend unread without [SYS].
        let mcp_be: Value = client
            .post(format!("{}/mcp", base_url))
            .bearer_auth(&w1_key)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": { "name": "read", "arguments": { "channel": "#backend" } }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            strip_wire_timestamps(mcp_be["result"]["content"][0]["text"].as_str().unwrap()),
            "#5 human>#backend:db index"
        );

        // Rename #ui -> #design via unique channel ID; preserves ID, prompt, and emits system rename event.
        let renamed_room: Value = client
            .put(format!("{}/api/admin/rooms/{}", base_url, ui_channel_id))
            .bearer_auth("secret-admin")
            .json(&json!({"name": "design", "description": "Design UI"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(renamed_room["id"], ui_channel_id);
        assert_eq!(renamed_room["name"], "#design");

        let sub_renamed = client
            .get(format!("{}/api/sub?wait=0&channel={}", base_url, ui_channel_id))
            .bearer_auth(&w1_key)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(
            strip_wire_timestamps(&sub_renamed),
            "[SYS #design] Always cite file:line.\n#6 system>#design:renamed #ui -> #design"
        );
    }
}
