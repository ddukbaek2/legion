use crate::db::{
    format_agent_line, format_who_line, format_wire_lines, format_wire_lines_with_prompts,
    normalize_channel, parse_wake_mode_int, AgentInfo, ChannelInfo, FileInfo, HistoryQuery,
    MessageRecord, Store, StoreError, WakeConfig, MAX_FILE_BYTES,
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
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::broadcast;
use tower_http::cors::CorsLayer;

const DASHBOARD_HTML: &str = include_str!("web.html");

#[derive(Clone, Serialize)]
pub struct WakeEvent {
    pub agent: String,
    pub reason: String,
    pub target: String,
    pub sender: String,
    pub message_id: Option<i64>,
    pub unread: i64,
    pub note: String,
}

#[derive(Default)]
struct WakeRegistryInner {
    active_counts: HashMap<String, usize>,
    last_poll: HashMap<String, Instant>,
    pending: HashMap<String, VecDeque<WakeEvent>>,
    debounce_tokens: HashMap<String, u64>,
}

pub struct WakeRegistry {
    inner: Mutex<WakeRegistryInner>,
}

impl WakeRegistry {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(WakeRegistryInner::default()),
        }
    }

    pub fn mark_connected(&self, agent_id: &str) {
        let mut guard = self.inner.lock().unwrap();
        let count = guard.active_counts.entry(agent_id.to_string()).or_insert(0);
        *count += 1;
        guard.last_poll.insert(agent_id.to_string(), Instant::now());
    }

    pub fn mark_disconnected(&self, agent_id: &str) {
        let mut guard = self.inner.lock().unwrap();
        if let Some(count) = guard.active_counts.get_mut(agent_id) {
            if *count > 1 {
                *count -= 1;
            }
            else {
                guard.active_counts.remove(agent_id);
            }
        }
        guard.last_poll.insert(agent_id.to_string(), Instant::now());
    }

    pub fn is_connected(&self, agent_id: &str) -> bool {
        let guard = self.inner.lock().unwrap();
        if guard.active_counts.get(agent_id).copied().unwrap_or(0) > 0 {
            return true;
        }
        match guard.last_poll.get(agent_id) {
            Some(timestamp) => timestamp.elapsed() < Duration::from_secs(45),
            None => false,
        }
    }

    pub fn enqueue_if_connected(&self, agent_id: &str, event: WakeEvent) -> bool {
        let mut guard = self.inner.lock().unwrap();
        let active = guard.active_counts.get(agent_id).copied().unwrap_or(0) > 0;
        let recent = guard
            .last_poll
            .get(agent_id)
            .map_or(false, |timestamp| timestamp.elapsed() < Duration::from_secs(45));
        if !active && !recent {
            return false;
        }
        let queue = guard.pending.entry(agent_id.to_string()).or_default();
        if queue.len() >= 16 {
            queue.pop_front();
        }
        queue.push_back(event);
        true
    }

    pub fn pop_pending(&self, agent_id: &str) -> Option<WakeEvent> {
        let mut guard = self.inner.lock().unwrap();
        let queue = guard.pending.get_mut(agent_id)?;
        let item = queue.pop_front();
        if queue.is_empty() {
            guard.pending.remove(agent_id);
        }
        item
    }

    pub fn clear_pending(&self, agent_id: &str) {
        let mut guard = self.inner.lock().unwrap();
        guard.pending.remove(agent_id);
    }

    pub fn bump_debounce(&self, key: &str) -> u64 {
        let mut guard = self.inner.lock().unwrap();
        let next_token = guard
            .debounce_tokens
            .get(key)
            .copied()
            .unwrap_or(0)
            .wrapping_add(1);
        guard.debounce_tokens.insert(key.to_string(), next_token);
        next_token
    }

    pub fn is_latest_debounce(&self, key: &str, token: u64) -> bool {
        let guard = self.inner.lock().unwrap();
        guard.debounce_tokens.get(key).copied() == Some(token)
    }

    pub fn remove_agent(&self, agent_id: &str) {
        let mut guard = self.inner.lock().unwrap();
        guard.active_counts.remove(agent_id);
        guard.last_poll.remove(agent_id);
        guard.pending.remove(agent_id);
    }
}

struct WakeListenerGuard {
    registry: Arc<WakeRegistry>,
    agent_id: String,
}

impl WakeListenerGuard {
    fn new(registry: Arc<WakeRegistry>, agent_id: String) -> Self {
        registry.mark_connected(&agent_id);
        Self { registry, agent_id }
    }
}

impl Drop for WakeListenerGuard {
    fn drop(&mut self) {
        self.registry.mark_disconnected(&self.agent_id);
    }
}

#[derive(Clone)]
pub struct AppState {
    pub store: Store,
    pub user_password: Option<String>,
    pub tx: broadcast::Sender<i64>,
    pub wake_tx: broadcast::Sender<WakeEvent>,
    pub wake_registry: Arc<WakeRegistry>,
    pub auto_wake_debounce_ms: u64,
    pub http_client: reqwest::Client,
}

#[derive(Deserialize)]
pub struct SetupReq {
    pub user_name: String,
    pub password: String,
}

#[derive(Deserialize)]
pub struct LoginReq {
    pub password: String,
}

#[derive(Deserialize)]
pub struct UpdatePasswordReq {
    pub current_password: String,
    pub new_password: String,
}

#[derive(Deserialize)]
pub struct CreateAgentReq {
    pub name: String,
    #[serde(default)]
    pub role: String,
}

#[derive(Deserialize)]
pub struct UpdateAgentReq {
    pub name: String,
    #[serde(default)]
    pub role: String,
    #[serde(default)]
    pub wake_url: Option<String>,
    #[serde(default)]
    pub auto_wake: Option<bool>,
    #[serde(default)]
    pub wake_mode: Option<String>,
}

#[derive(Deserialize)]
pub struct CreateChannelReq {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub system_prompt: String,
}

#[derive(Deserialize)]
pub struct UpdateChannelReq {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub auto_wake: Option<bool>,
    #[serde(default)]
    pub wake_mode: Option<String>,
    #[serde(default)]
    pub system_prompt: Option<String>,
}

#[derive(Deserialize)]
pub struct AgentChannelReq {
    pub channel: String,
}

#[derive(Deserialize)]
pub struct SetAgentChannelsReq {
    pub channels: Vec<String>,
}

#[derive(Deserialize)]
pub struct ChannelMemberReq {
    pub agent: String,
}

#[derive(Deserialize)]
pub struct ChannelMemberQuery {
    pub agent: String,
}

#[derive(Deserialize)]
pub struct AgentChannelDeleteQuery {
    pub channel: String,
}

#[derive(Deserialize)]
pub struct PubReq {
    pub target: String,
    pub payload: String,
    #[serde(default = "default_true")]
    pub piggyback: bool,
    #[serde(default)]
    pub file_ids: Vec<String>,
}

#[derive(Deserialize)]
pub struct UserPubReq {
    #[serde(default)]
    pub sender: Option<String>,
    pub target: String,
    pub payload: String,
    #[serde(default)]
    pub file_ids: Vec<String>,
}

#[derive(Deserialize)]
pub struct UpdateConfigReq {
    pub user_name: String,
}

#[derive(Deserialize)]
pub struct FileUploadQuery {
    pub filename: Option<String>,
    pub channel: Option<String>,
}

#[derive(Deserialize)]
pub struct FileListQuery {
    pub channel: Option<String>,
}

#[derive(Deserialize)]
pub struct WakeReq {
    #[serde(default)]
    pub channel: Option<String>,
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub test: bool,
}

#[derive(Serialize)]
pub struct WakeAgentSummary {
    pub name: String,
    pub unread: i64,
}

#[derive(Serialize)]
pub struct WakeReport {
    pub woken_agents: Vec<WakeAgentSummary>,
    pub listeners_notified: usize,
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
pub struct MessagesQuery {
    #[serde(default)]
    pub channel: Option<String>,
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default = "default_limit")]
    pub limit: i64,
    #[serde(default)]
    pub after: i64,
}

fn default_limit() -> i64 {
    200
}

#[derive(Deserialize)]
pub struct TokenQuery {
    pub token: Option<String>,
}

#[derive(Deserialize)]
pub struct WakeWaitQuery {
    #[serde(default)]
    pub timeout: Option<u64>,
    #[serde(default)]
    pub token: Option<String>,
}

fn extract_agent_token(headers: &HeaderMap, query_token: Option<&str>) -> Option<String> {
    if let Some(query_value) = query_token {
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
    if let Some(header_token) = headers
        .get("x-legion-agent-token")
        .and_then(|value| value.to_str().ok())
    {
        if !header_token.is_empty() {
            return Some(header_token.to_string());
        }
    }
    None
}

fn is_env_password_set(state: &AppState) -> bool {
    state
        .user_password
        .as_ref()
        .map_or(false, |value| !value.is_empty())
}

fn effective_user_password(state: &AppState) -> Option<String> {
    if is_env_password_set(state) {
        return state.user_password.clone();
    }
    state.store.get_user_password().ok().flatten()
}

fn check_user_auth(state: &AppState, headers: &HeaderMap) -> bool {
    let Some(expected) = effective_user_password(state) else {
        return false;
    };
    extract_agent_token(headers, None).as_deref() == Some(expected.as_str())
}

fn resolve_agent(
    state: &AppState,
    headers: &HeaderMap,
    query_token: Option<&str>,
) -> Option<AgentInfo> {
    let token = extract_agent_token(headers, query_token)?;
    state.store.resolve_by_token(&token).ok().flatten()
}

pub fn build_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/", get(dashboard))
        .route("/health", get(|| async { "OK" }))
        .route("/api/auth/status", get(api_auth_status))
        .route("/api/auth/setup", post(api_auth_setup))
        .route("/api/auth/login", post(api_auth_login))
        // Agent token-authenticated endpoints
        .route("/api/me", get(api_me))
        .route("/api/pub", post(api_pub))
        .route("/api/sub", get(api_sub))
        .route("/api/history", get(api_history))
        .route("/api/who", get(api_who))
        .route("/api/wake/wait", get(api_wake_wait))
        .route(
            "/api/files",
            post(api_upload_file).layer(DefaultBodyLimit::max(MAX_FILE_BYTES + 4096)),
        )
        .route("/api/files/:id", get(api_get_file))
        .route("/mcp", post(api_mcp))
        // User Dashboard endpoints (mandatory password auth)
        .route("/api/user/overview", get(user_overview))
        .route(
            "/api/user/agents",
            get(user_list_agents).post(user_create_agent),
        )
        .route(
            "/api/user/agents/:name",
            put(user_update_agent).delete(user_delete_agent),
        )
        .route(
            "/api/user/agents/:name/rotate-token",
            post(user_rotate_agent_token),
        )
        .route(
            "/api/user/agents/:name/channels",
            post(user_assign_agent_channel)
                .put(user_set_agent_channels)
                .delete(user_remove_agent_channel),
        )
        .route(
            "/api/user/channels",
            get(user_list_channels).post(user_create_channel),
        )
        .route(
            "/api/user/channels/:name",
            put(user_update_channel).delete(user_delete_channel),
        )
        .route(
            "/api/user/channels/:name/members",
            post(user_add_channel_member).delete(user_remove_channel_member),
        )
        .route(
            "/api/user/messages",
            get(user_list_messages).post(user_send_message),
        )
        .route(
            "/api/user/files",
            get(user_list_files)
                .post(user_upload_file)
                .layer(DefaultBodyLimit::max(MAX_FILE_BYTES + 4096)),
        )
        .route(
            "/api/user/files/:id",
            get(user_get_file).delete(user_delete_file),
        )
        .route(
            "/api/user/config",
            get(user_get_config).put(user_update_config),
        )
        .route("/api/user/password", put(user_update_password))
        .route(
            "/api/user/wake-config",
            get(user_get_wake_config).put(user_update_wake_config),
        )
        .route("/api/user/wake", post(user_wake))
        .layer(CorsLayer::permissive())
        .with_state(state)
}

pub async fn run_server(
    bind: &str,
    data_dir: &str,
    key_file: Option<&str>,
    user_password: Option<String>,
    user_name: Option<String>,
    reset_password: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let store = Store::open_encrypted(data_dir, key_file)?;

    if reset_password {
        let temporary_password = store.reset_user_password_random()?;
        println!("==================================================");
        println!("Dashboard password has been reset.");
        println!("Temporary password: {}", temporary_password);
        println!("Log in at the dashboard and change it inside.");
        println!("==================================================");
    }

    if let Some(resolved_user_name) = user_name {
        if !resolved_user_name.trim().is_empty() {
            store.set_user_name(&resolved_user_name)?;
        }
    }

    let (tx, _) = broadcast::channel(256);
    let (wake_tx, _) = broadcast::channel(256);
    let wake_registry = Arc::new(WakeRegistry::new());
    let http_client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    let state = Arc::new(AppState {
        store,
        user_password,
        tx,
        wake_tx,
        wake_registry,
        auto_wake_debounce_ms: 2000,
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
    let setup_required = effective_user_password(&state).is_none();
    (
        StatusCode::OK,
        Json(json!({ "setup_required": setup_required, "version": env!("CARGO_PKG_VERSION") })),
    )
}

async fn api_auth_setup(
    State(state): State<Arc<AppState>>,
    Json(request): Json<SetupReq>,
) -> impl IntoResponse {
    if effective_user_password(&state).is_some() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "ALREADY_CONFIGURED"})),
        );
    }
    if request.user_name.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "유저 이름을 입력하세요."})),
        );
    }
    if request.password.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "비밀번호를 입력하세요."})),
        );
    }
    let saved_user_name = match state.store.set_user_name(&request.user_name) {
        Ok(name) => name,
        Err(error) => return store_error_json(error),
    };
    if let Err(error) = state.store.set_user_password(&request.password) {
        return store_error_json(error);
    }
    (StatusCode::OK, Json(json!({ "user_name": saved_user_name })))
}

async fn api_auth_login(
    State(state): State<Arc<AppState>>,
    Json(request): Json<LoginReq>,
) -> impl IntoResponse {
    let Some(expected) = effective_user_password(&state) else {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "SETUP_REQUIRED"})),
        );
    };
    if request.password != expected {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "INVALID_PASSWORD"})),
        );
    }
    let user_name = state
        .store
        .get_user_name()
        .unwrap_or_else(|_| "human".to_string());
    (StatusCode::OK, Json(json!({ "ok": true, "user_name": user_name })))
}

async fn api_me(State(state): State<Arc<AppState>>, headers: HeaderMap) -> impl IntoResponse {
    let Some(agent) = resolve_agent(&state, &headers, None) else {
        return (StatusCode::UNAUTHORIZED, "INVALID_TOKEN".to_string());
    };
    (StatusCode::OK, format_agent_line(&agent))
}

fn format_unread_with_prompts(store: &Store, messages: &[MessageRecord]) -> String {
    if messages.is_empty() {
        return "EMPTY".to_string();
    }
    let prompts = store.channel_system_prompts().unwrap_or_default();
    format_wire_lines_with_prompts(messages, &prompts)
}

async fn api_pub(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<PubReq>,
) -> impl IntoResponse {
    let Some(agent) = resolve_agent(&state, &headers, None) else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "INVALID_TOKEN"})),
        );
    };
    match state.store.insert_message_with_files(
        &agent.name,
        &request.target,
        &request.payload,
        &request.file_ids,
    ) {
        Ok(message) => {
            let _ = state.tx.send(message.id);
            spawn_auto_wake_for_message(
                state.clone(),
                message.target.clone(),
                agent.name.clone(),
                message.id,
            );
            let unread = if request.piggyback {
                let result = state
                    .store
                    .fetch_unread(&agent.name, true)
                    .map(|messages| format_unread_with_prompts(&state.store, &messages))
                    .unwrap_or_else(|_| "EMPTY".to_string());
                state.wake_registry.clear_pending(&agent.id);
                result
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
        Err(error) => store_error_json(error),
    }
}

async fn api_sub(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<SubQuery>,
) -> impl IntoResponse {
    let Some(agent) = resolve_agent(&state, &headers, None) else {
        return (StatusCode::UNAUTHORIZED, "INVALID_TOKEN".to_string());
    };
    let mut receiver = state.tx.subscribe();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(query.wait.min(120));

    loop {
        match state.store.fetch_unread_scoped(
            &agent.name,
            query.channel.as_deref(),
            query.limit,
            query.ack,
        ) {
            Ok(messages) if !messages.is_empty() => {
                if query.ack {
                    state.wake_registry.clear_pending(&agent.id);
                }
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
    let Some(agent) = resolve_agent(&state, &headers, None) else {
        return (StatusCode::UNAUTHORIZED, "INVALID_TOKEN".to_string());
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
    match state.store.search_history(&agent.name, &history_query) {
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
    let Some(me) = resolve_agent(&state, &headers, None) else {
        return (StatusCode::UNAUTHORIZED, "INVALID_TOKEN".to_string());
    };
    let user_name = state
        .store
        .get_user_name()
        .unwrap_or_else(|_| "human".to_string());
    match state.store.list_channel_peers(&me.name) {
        Ok(peers) => (
            StatusCode::OK,
            format!(
                "ME:{} USER:{}\n{}",
                format_agent_line(&me),
                user_name,
                format_who_line(&peers)
            ),
        ),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, format!("ERR {}", error)),
    }
}

// --- User Dashboard Routes ---

fn attach_wake_status(state: &AppState, agent: &mut AgentInfo) {
    agent.wake_connected = state.wake_registry.is_connected(&agent.id);
}

async fn api_wake_wait(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<WakeWaitQuery>,
) -> Response {
    let Some(agent) = resolve_agent(&state, &headers, query.token.as_deref()) else {
        return (StatusCode::UNAUTHORIZED, "INVALID_TOKEN").into_response();
    };
    let timeout_secs = query.timeout.unwrap_or(25).clamp(0, 60);
    let mut receiver = state.wake_tx.subscribe();
    let _guard = WakeListenerGuard::new(state.wake_registry.clone(), agent.id.clone());

    if let Some(pending_event) = state.wake_registry.pop_pending(&agent.id) {
        return (
            StatusCode::OK,
            Json(serde_json::to_value(pending_event).unwrap()),
        )
            .into_response();
    }

    if timeout_secs == 0 {
        return StatusCode::NO_CONTENT.into_response();
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs);
    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return StatusCode::NO_CONTENT.into_response();
        }
        let remaining = deadline.saturating_duration_since(now);
        match tokio::time::timeout(remaining, receiver.recv()).await {
            Ok(Ok(_)) | Ok(Err(broadcast::error::RecvError::Lagged(_))) => {
                if let Some(pending_event) = state.wake_registry.pop_pending(&agent.id) {
                    return (
                        StatusCode::OK,
                        Json(serde_json::to_value(pending_event).unwrap()),
                    )
                        .into_response();
                }
            }
            Ok(Err(broadcast::error::RecvError::Closed)) | Err(_) => {
                return StatusCode::NO_CONTENT.into_response();
            }
        }
    }
}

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

async fn user_overview(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let user_name = state
        .store
        .get_user_name()
        .unwrap_or_else(|_| "human".to_string());
    let mut agents = match state.store.list_agents() {
        Ok(items) => items,
        Err(error) => return store_error_json(error),
    };
    for agent in &mut agents {
        attach_wake_status(&state, agent);
    }
    let channels = match state.store.list_channels() {
        Ok(items) => items,
        Err(error) => return store_error_json(error),
    };
    let messages = match state.store.recent_logs(200, 0) {
        Ok(items) => items,
        Err(error) => return store_error_json(error),
    };
    let files = match state.store.list_files(None) {
        Ok(items) => items,
        Err(error) => return store_error_json(error),
    };
    (
        StatusCode::OK,
        Json(json!({
            "user_name": user_name,
            "agents": agents,
            "channels": channels,
            "messages": messages,
            "files": files
        })),
    )
}

async fn user_list_agents(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (StatusCode::UNAUTHORIZED, Json(Vec::<AgentInfo>::new()));
    }
    match state.store.list_agents() {
        Ok(mut agents) => {
            for agent in &mut agents {
                attach_wake_status(&state, agent);
            }
            (StatusCode::OK, Json(agents))
        }
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, Json(Vec::new())),
    }
}

async fn user_create_agent(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<CreateAgentReq>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    match state.store.create_agent(&request.name, &request.role) {
        Ok(mut info) => {
            attach_wake_status(&state, &mut info);
            (StatusCode::OK, Json(serde_json::to_value(info).unwrap()))
        }
        Err(error) => store_error_json(error),
    }
}

async fn user_update_agent(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(name): Path<String>,
    Json(request): Json<UpdateAgentReq>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let resolved_wake_mode = if let Some(ref mode_text) = request.wake_mode {
        match parse_wake_mode_int(mode_text) {
            Some(mode_int) => Some(mode_int),
            None => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"error": "invalid wake_mode"})),
                );
            }
        }
    }
    else {
        request.auto_wake.map(|enabled| {
            if enabled {
                1
            }
            else {
                0
            }
        })
    };
    match state.store.update_agent_with_wake_mode(
        &name,
        &request.name,
        &request.role,
        request.wake_url.as_deref(),
        resolved_wake_mode,
    ) {
        Ok(mut info) => {
            attach_wake_status(&state, &mut info);
            (StatusCode::OK, Json(serde_json::to_value(info).unwrap()))
        }
        Err(error) => store_error_json(error),
    }
}

async fn user_rotate_agent_token(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    match state.store.rotate_agent_token(&name) {
        Ok(mut info) => {
            attach_wake_status(&state, &mut info);
            (StatusCode::OK, Json(serde_json::to_value(info).unwrap()))
        }
        Err(error) => store_error_json(error),
    }
}

async fn user_delete_agent(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Response {
    if !check_user_auth(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let removed_agent_id = state
        .store
        .get_agent_by_name(&name)
        .ok()
        .map(|agent| agent.id);
    match state.store.delete_agent(&name) {
        Ok(_) => {
            if let Some(agent_id) = removed_agent_id {
                state.wake_registry.remove_agent(&agent_id);
            }
            StatusCode::OK.into_response()
        }
        Err(error) => store_error_status(error),
    }
}

async fn user_assign_agent_channel(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(name): Path<String>,
    Json(request): Json<AgentChannelReq>,
) -> Response {
    if !check_user_auth(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match state.store.assign_agent_channel(&request.channel, &name) {
        Ok(maybe_event_id) => {
            if let Some(event_id) = maybe_event_id {
                let _ = state.tx.send(event_id);
                if let Some(channel_target) = normalize_channel(&request.channel) {
                    spawn_auto_wake_for_message(
                        state.clone(),
                        channel_target,
                        "system".to_string(),
                        event_id,
                    );
                }
            }
            StatusCode::OK.into_response()
        }
        Err(error) => store_error_status(error),
    }
}

async fn user_set_agent_channels(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(name): Path<String>,
    Json(request): Json<SetAgentChannelsReq>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    match state.store.set_agent_channels(&name, &request.channels) {
        Ok(mut agent) => {
            attach_wake_status(&state, &mut agent);
            let _ = state.tx.send(0);
            (StatusCode::OK, Json(serde_json::to_value(agent).unwrap()))
        }
        Err(error) => store_error_json(error),
    }
}

async fn user_remove_agent_channel(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(name): Path<String>,
    Query(query): Query<AgentChannelDeleteQuery>,
) -> Response {
    if !check_user_auth(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match state.store.remove_agent_channel(&query.channel, &name) {
        Ok(maybe_event_id) => {
            if let Some(event_id) = maybe_event_id {
                let _ = state.tx.send(event_id);
                if let Some(channel_target) = normalize_channel(&query.channel) {
                    spawn_auto_wake_for_message(
                        state.clone(),
                        channel_target,
                        "system".to_string(),
                        event_id,
                    );
                }
            }
            StatusCode::OK.into_response()
        }
        Err(error) => store_error_status(error),
    }
}

async fn user_list_channels(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (StatusCode::UNAUTHORIZED, Json(Vec::<ChannelInfo>::new()));
    }
    match state.store.list_channels() {
        Ok(channels) => (StatusCode::OK, Json(channels)),
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, Json(Vec::new())),
    }
}

async fn user_create_channel(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<CreateChannelReq>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let created = match state.store.create_channel(&request.name, &request.description) {
        Ok(info) => info,
        Err(error) => return store_error_json(error),
    };
    if !request.system_prompt.trim().is_empty() {
        match state.store.update_channel(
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

async fn user_update_channel(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(name): Path<String>,
    Json(request): Json<UpdateChannelReq>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let resolved_wake_mode = if let Some(ref mode_text) = request.wake_mode {
        match parse_wake_mode_int(mode_text) {
            Some(mode_int) => Some(mode_int),
            None => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"error": "invalid wake_mode"})),
                );
            }
        }
    }
    else {
        request.auto_wake.map(|enabled| {
            if enabled {
                1
            }
            else {
                0
            }
        })
    };
    match state.store.update_channel_with_wake_mode(
        &name,
        request.name.as_deref(),
        request.description.as_deref(),
        resolved_wake_mode,
        request.system_prompt.as_deref(),
    ) {
        Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn user_delete_channel(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Response {
    if !check_user_auth(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match state.store.delete_channel(&name) {
        Ok(_) => StatusCode::OK.into_response(),
        Err(error) => store_error_status(error),
    }
}

async fn user_add_channel_member(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(channel_name): Path<String>,
    Json(request): Json<ChannelMemberReq>,
) -> Response {
    if !check_user_auth(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match state.store.assign_agent_channel(&channel_name, &request.agent) {
        Ok(maybe_event_id) => {
            if let Some(event_id) = maybe_event_id {
                let _ = state.tx.send(event_id);
                if let Some(channel_target) = normalize_channel(&channel_name) {
                    spawn_auto_wake_for_message(
                        state.clone(),
                        channel_target,
                        "system".to_string(),
                        event_id,
                    );
                }
            }
            StatusCode::OK.into_response()
        }
        Err(error) => store_error_status(error),
    }
}

async fn user_remove_channel_member(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(channel_name): Path<String>,
    Query(query): Query<ChannelMemberQuery>,
) -> Response {
    if !check_user_auth(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match state.store.remove_agent_channel(&channel_name, &query.agent) {
        Ok(maybe_event_id) => {
            if let Some(event_id) = maybe_event_id {
                let _ = state.tx.send(event_id);
                if let Some(channel_target) = normalize_channel(&channel_name) {
                    spawn_auto_wake_for_message(
                        state.clone(),
                        channel_target,
                        "system".to_string(),
                        event_id,
                    );
                }
            }
            StatusCode::OK.into_response()
        }
        Err(error) => store_error_status(error),
    }
}

async fn user_list_messages(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<MessagesQuery>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let clamped_limit = query.limit.clamp(1, 500) as usize;
    if let Some(agent_name) = query.agent.as_deref().map(str::trim).filter(|value| !value.is_empty()) {
        return match state.store.list_dm_messages_for_agent(agent_name, clamped_limit) {
            Ok(messages) => (StatusCode::OK, Json(serde_json::to_value(messages).unwrap())),
            Err(error) => store_error_json(error),
        };
    }
    if let Some(channel_name) = query.channel.as_deref().map(str::trim).filter(|value| !value.is_empty()) {
        if query.after == 0 {
            return match state.store.list_channel_messages(channel_name, clamped_limit) {
                Ok(messages) => (StatusCode::OK, Json(serde_json::to_value(messages).unwrap())),
                Err(error) => store_error_json(error),
            };
        }
    }
    match state.store.recent_logs(clamped_limit as i64, query.after) {
        Ok(logs) => (StatusCode::OK, Json(serde_json::to_value(logs).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn user_get_config(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let password_from_env = is_env_password_set(&state);
    match state.store.get_user_name() {
        Ok(user_name) => (
            StatusCode::OK,
            Json(json!({ "user_name": user_name, "password_from_env": password_from_env, "version": env!("CARGO_PKG_VERSION") })),
        ),
        Err(error) => store_error_json(error),
    }
}

async fn user_update_config(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<UpdateConfigReq>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    match state.store.set_user_name(&request.user_name) {
        Ok(user_name) => (StatusCode::OK, Json(json!({ "user_name": user_name }))),
        Err(error) => store_error_json(error),
    }
}

async fn user_update_password(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<UpdatePasswordReq>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    if is_env_password_set(&state) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "LEGION_USER_PASSWORD 환경변수로 고정되어 있어 대시보드에서 변경할 수 없습니다."})),
        );
    }
    let stored_password = state.store.get_user_password().ok().flatten();
    if stored_password.as_deref() != Some(request.current_password.as_str()) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "현재 비밀번호가 일치하지 않습니다."})),
        );
    }
    match state.store.set_user_password(&request.new_password) {
        Ok(_) => (StatusCode::OK, Json(json!({ "ok": true }))),
        Err(error) => store_error_json(error),
    }
}

async fn user_send_message(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<UserPubReq>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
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
                .get_user_name()
                .unwrap_or_else(|_| "human".to_string())
        });
    match state.store.insert_message_with_files(
        &resolved_sender,
        &request.target,
        &request.payload,
        &request.file_ids,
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

async fn api_upload_file(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<FileUploadQuery>,
    body: Bytes,
) -> impl IntoResponse {
    let Some(agent) = resolve_agent(&state, &headers, None) else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "INVALID_TOKEN"})),
        );
    };
    let filename = query.filename.as_deref().unwrap_or("file.bin");
    let target_channel = query
        .channel
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .or_else(|| agent.channels.first().map(String::as_str))
        .unwrap_or("*");
    let content_type = header_content_type(&headers);
    match state
        .store
        .create_file(&agent.name, target_channel, filename, content_type, &body)
    {
        Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
        Err(error) => store_error_json(error),
    }
}

fn is_agent_allowed_for_file(agent: &AgentInfo, file_info: &FileInfo) -> bool {
    if file_info.uploader == agent.name {
        return true;
    }
    if file_info.channel == agent.name {
        return true;
    }
    if file_info.channel.starts_with('#') {
        return agent.channels.iter().any(|channel| channel == &file_info.channel);
    }
    if file_info.channel == "*" {
        return !agent.channels.is_empty();
    }
    false
}

async fn api_get_file(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let Some(agent) = resolve_agent(&state, &headers, None) else {
        return (StatusCode::UNAUTHORIZED, "INVALID_TOKEN").into_response();
    };
    match state.store.get_file_with_bytes(&id) {
        Ok((info, bytes)) => {
            if !is_agent_allowed_for_file(&agent, &info) {
                return (StatusCode::FORBIDDEN, "FORBIDDEN").into_response();
            }
            build_file_response(info, bytes)
        }
        Err(error) => store_error_status(error),
    }
}

async fn user_list_files(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<FileListQuery>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (StatusCode::UNAUTHORIZED, Json(Vec::<FileInfo>::new()));
    }
    match state.store.list_files(query.channel.as_deref()) {
        Ok(items) => (StatusCode::OK, Json(items)),
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, Json(Vec::new())),
    }
}

async fn user_upload_file(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<FileUploadQuery>,
    body: Bytes,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let uploader = state
        .store
        .get_user_name()
        .unwrap_or_else(|_| "human".to_string());
    let filename = query.filename.as_deref().unwrap_or("file.bin");
    let target_channel = query
        .channel
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("#general");
    let content_type = header_content_type(&headers);
    match state
        .store
        .create_file(&uploader, target_channel, filename, content_type, &body)
    {
        Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn user_get_file(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if !check_user_auth(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match state.store.get_file_with_bytes(&id) {
        Ok((info, bytes)) => build_file_response(info, bytes),
        Err(error) => store_error_status(error),
    }
}

async fn user_delete_file(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if !check_user_auth(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match state.store.delete_file(&id) {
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
        return "file.bin".to_string();
    }
    ascii
}

fn build_file_response(info: FileInfo, bytes: Vec<u8>) -> Response {
    let content_type_header = HeaderValue::from_str(&info.mime_type)
        .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream"));
    let ascii_name = ascii_fallback_filename(&info.name);
    let encoded_name = percent_encode_utf8(&info.name);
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

async fn user_get_wake_config(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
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

async fn user_update_wake_config(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(config): Json<WakeConfig>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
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

async fn user_wake(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<WakeReq>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let user_name = state
        .store
        .get_user_name()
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
        request.channel.as_deref(),
        request.agent.as_deref(),
        None,
        &user_name,
        None,
        request.message.as_deref(),
        false,
    )
    .await;
    (StatusCode::OK, Json(serde_json::to_value(report).unwrap()))
}

fn wake_mode_allows(mode: &str, sender_is_user: bool) -> bool {
    match mode {
        "all" => true,
        "user_only" => sender_is_user,
        _ => false,
    }
}

fn spawn_auto_wake_for_message(
    state: Arc<AppState>,
    target: String,
    sender: String,
    message_id: i64,
) {
    let any_agent_auto_wake = state
        .store
        .list_agents()
        .map(|agents| agents.iter().any(|agent| agent.wake_mode != "off" && !agent.wake_mode.is_empty() || agent.auto_wake))
        .unwrap_or(false);
    let any_channel_auto_wake = state
        .store
        .list_channels()
        .map(|channels| channels.iter().any(|channel| channel.wake_mode != "off" && !channel.wake_mode.is_empty() || channel.auto_wake))
        .unwrap_or(false);
    if !any_agent_auto_wake && !any_channel_auto_wake {
        return;
    }

    let debounce_key = format!("auto:{}", target);
    let debounce_token = state.wake_registry.bump_debounce(&debounce_key);
    let debounce_ms = state.auto_wake_debounce_ms;

    tokio::spawn(async move {
        if debounce_ms > 0 {
            tokio::time::sleep(Duration::from_millis(debounce_ms)).await;
        }
        if !state
            .wake_registry
            .is_latest_debounce(&debounce_key, debounce_token)
        {
            return;
        }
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
    channel_filter: Option<&str>,
    agent_filter: Option<&str>,
    exclude_sender: Option<&str>,
    sender_label: &str,
    message_id: Option<i64>,
    note: Option<&str>,
    only_auto_wake: bool,
) -> WakeReport {
    let _ = state.tx.send(0);

    let agents = state.store.list_agents().unwrap_or_default();
    let channels = state.store.list_channels().unwrap_or_default();
    let user_name = state
        .store
        .get_user_name()
        .unwrap_or_else(|_| "human".to_string());
    let sender_is_user = sender_label == user_name;
    let channel_wake_modes: HashMap<String, String> = channels
        .into_iter()
        .map(|channel| {
            let effective_mode = if channel.wake_mode.is_empty() {
                if channel.auto_wake {
                    "all".to_string()
                }
                else {
                    "off".to_string()
                }
            }
            else {
                channel.wake_mode
            };
            (channel.name, effective_mode)
        })
        .collect();
    let wake_config = state.store.get_wake_config().unwrap_or(WakeConfig {
        webhook_url: String::new(),
        webhook_token: String::new(),
    });

    let normalized_channel = channel_filter.and_then(|value| {
        let trimmed = value.trim();
        if trimmed.is_empty() {
            return None;
        }
        if trimmed.starts_with('#') {
            crate::db::normalize_channel(trimmed)
        }
        else {
            Some(format!("#{}", trimmed))
        }
    });

    let trimmed_agent_filter = agent_filter
        .map(str::trim)
        .filter(|value| !value.is_empty());

    let mut targets: Vec<AgentInfo> = Vec::new();
    let mut seen_names = HashSet::new();
    for agent in agents {
        if let Some(excluded) = exclude_sender {
            if agent.name == excluded {
                continue;
            }
        }
        if let Some(expected_name) = trimmed_agent_filter {
            if agent.name != expected_name {
                continue;
            }
        }
        else if let Some(ref expected_channel) = normalized_channel {
            if !agent.channels.iter().any(|channel| channel == expected_channel) {
                continue;
            }
        }
        else if agent.channels.is_empty() && reason != "test" {
            continue;
        }

        if only_auto_wake {
            let agent_mode = if agent.wake_mode.is_empty() {
                if agent.auto_wake {
                    "all"
                }
                else {
                    "off"
                }
            }
            else {
                agent.wake_mode.as_str()
            };
            let allowed_by_agent = wake_mode_allows(agent_mode, sender_is_user);
            let allowed_by_channel = match normalized_channel {
                Some(ref expected_channel) => channel_wake_modes
                    .get(expected_channel)
                    .map_or(false, |mode| wake_mode_allows(mode, sender_is_user)),
                None if trimmed_agent_filter.is_some() => false,
                None => agent.channels.iter().any(|channel| {
                    channel_wake_modes
                        .get(channel)
                        .map_or(false, |mode| wake_mode_allows(mode, sender_is_user))
                }),
            };
            if !allowed_by_agent && !allowed_by_channel {
                continue;
            }
        }

        if seen_names.insert(agent.name.clone()) {
            targets.push(agent);
        }
    }

    let target_label = if let Some(expected_name) = trimmed_agent_filter {
        expected_name.to_string()
    }
    else if let Some(ref expected_channel) = normalized_channel {
        expected_channel.clone()
    }
    else {
        "*".to_string()
    };

    let mut woken_agents = Vec::new();
    let mut listeners_notified: usize = 0;
    let mut webhook_groups: BTreeMap<String, Vec<WakeAgentSummary>> = BTreeMap::new();

    for agent in &targets {
        let unread_count = match normalized_channel {
            Some(ref expected_channel) if trimmed_agent_filter.is_none() => state
                .store
                .count_unread_for_channel(&agent.name, expected_channel)
                .unwrap_or(0),
            _ => state.store.count_unread_for_agent(&agent.name).unwrap_or(0),
        };
        let summary = WakeAgentSummary {
            name: agent.name.clone(),
            unread: unread_count,
        };
        woken_agents.push(WakeAgentSummary {
            name: agent.name.clone(),
            unread: unread_count,
        });

        let wake_event = WakeEvent {
            agent: agent.name.clone(),
            reason: reason.to_string(),
            target: target_label.clone(),
            sender: sender_label.to_string(),
            message_id,
            unread: unread_count,
            note: note.unwrap_or("").to_string(),
        };
        if state
            .wake_registry
            .enqueue_if_connected(&agent.id, wake_event.clone())
        {
            let _ = state.wake_tx.send(wake_event);
            listeners_notified += 1;
        }

        let effective_url = if !agent.wake_url.trim().is_empty() {
            agent.wake_url.trim().to_string()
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

    let report_note = if !webhook_errors.is_empty() {
        format!(
            "실시간 깨우기 {}명 / Webhook {}건 성공, 실패: {}",
            listeners_notified,
            webhooks_sent,
            webhook_errors.join("; ")
        )
    }
    else if listeners_notified > 0 && webhooks_sent > 0 {
        format!(
            "실시간 깨우기 전송 완료 (연결 에이전트 {}명, Webhook {}건)",
            listeners_notified, webhooks_sent
        )
    }
    else if listeners_notified > 0 {
        format!(
            "실시간 깨우기 신호 전송 완료 (연결된 에이전트 {}명)",
            listeners_notified
        )
    }
    else if webhooks_sent > 0 {
        format!(
            "Webhook {}건 발송 완료 (실시간 대기 연결 없음)",
            webhooks_sent
        )
    }
    else {
        "깨울 실시간 연결(vexillum mcp)이나 Webhook이 없습니다. 대상 에이전트가 대기 중인지 확인하세요.".to_string()
    };

    WakeReport {
        woken_agents,
        listeners_notified,
        webhooks_sent,
        webhook_errors,
        note: report_note,
    }
}

/// Remote HTTP MCP Endpoint (/mcp, authenticated via Bearer token or ?token=<LEGION_AGENT_TOKEN>)
async fn api_mcp(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<TokenQuery>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let Some(agent) = resolve_agent(&state, &headers, query.token.as_deref()) else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "INVALID_TOKEN"})),
        );
    };

    let rpc_id = body.get("id").cloned().unwrap_or(Value::Null);
    let method = body.get("method").and_then(|value| value.as_str()).unwrap_or("");

    let result = match method {
        "initialize" => json!({
            "protocolVersion": "2024-11-05",
            "capabilities": { "tools": {} },
            "instructions": "Remote HTTP MCP is pull-only (no push wake, no local file upload). Use vexillum mcp for real-time wake push and send(files). Open [file:<id>:<name>] via file(id) only when relevant or requested.",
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
            let content_blocks = handle_mcp_tool(&state, &agent, tool, &arguments);
            json!({ "content": content_blocks })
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
                "description": "Send msg to peer agent, user, or #channel. Returns unread.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "to": { "type": "string", "description": "Target #channel, agent, or user" },
                        "msg": { "type": "string", "description": "Compact 1-line message" }
                    },
                    "required": ["to", "msg"]
                }
            },
            {
                "name": "read",
                "description": "Read unread msgs (all or #channel) or search history.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "channel": { "type": "string", "description": "Filter #channel" },
                        "history": { "type": "boolean", "description": "Read past logs (no ack)" },
                        "from": { "type": "string", "description": "Filter sender" },
                        "since": { "type": "string", "description": "Start UTC time" },
                        "until": { "type": "string", "description": "End UTC time" },
                        "query": { "type": "string", "description": "AND/OR/NOT query" },
                        "limit": { "type": "integer", "description": "Max rows" },
                        "before": { "type": "integer", "description": "Before msg id" }
                    }
                }
            },
            {
                "name": "channel",
                "description": "Show my role, channels & shared peers.",
                "inputSchema": { "type": "object", "properties": {} }
            },
            {
                "name": "file",
                "description": "Open [file:<id>:<name>] attachment (image/text or metadata).",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "id": { "type": "string", "description": "File id" }
                    },
                    "required": ["id"]
                }
            }
        ]
    })
}

const MAX_MCP_INLINE_IMAGE_BYTES: usize = 5 * 1024 * 1024;
const MAX_MCP_INLINE_TEXT_BYTES: usize = 262_144;

fn base64_encode(input: &[u8]) -> String {
    const ALPHABET: &[u8; 64] =
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut output = String::with_capacity(((input.len() + 2) / 3) * 4);
    let mut index: usize = 0;
    while index < input.len() {
        let byte0 = input[index] as u32;
        let has_byte1 = index + 1 < input.len();
        let has_byte2 = index + 2 < input.len();
        let byte1 = if has_byte1 {
            input[index + 1] as u32
        }
        else {
            0
        };
        let byte2 = if has_byte2 {
            input[index + 2] as u32
        }
        else {
            0
        };
        let triple = (byte0 << 16) | (byte1 << 8) | byte2;
        output.push(ALPHABET[((triple >> 18) & 0x3F) as usize] as char);
        output.push(ALPHABET[((triple >> 12) & 0x3F) as usize] as char);
        if has_byte1 {
            output.push(ALPHABET[((triple >> 6) & 0x3F) as usize] as char);
        }
        else {
            output.push('=');
        }
        if has_byte2 {
            output.push(ALPHABET[(triple & 0x3F) as usize] as char);
        }
        else {
            output.push('=');
        }
        index += 3;
    }
    output
}

fn normalize_inline_image_mime(raw_mime: &str) -> Option<&'static str> {
    let base = raw_mime
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    match base.as_str() {
        "image/png" => Some("image/png"),
        "image/jpeg" | "image/jpg" => Some("image/jpeg"),
        "image/webp" => Some("image/webp"),
        "image/gif" => Some("image/gif"),
        _ => None,
    }
}

fn is_inline_text_mime(raw_mime: &str) -> bool {
    let base = raw_mime
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    base.starts_with("text/")
        || matches!(
            base.as_str(),
            "application/json"
                | "application/xml"
                | "application/javascript"
                | "image/svg+xml"
                | "application/x-sh"
                | "application/toml"
                | "application/yaml"
        )
}

fn truncate_utf8_prefix(text: &str, max_bytes: usize) -> (&str, bool) {
    if text.len() <= max_bytes {
        return (text, false);
    }
    let mut end = max_bytes;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    (&text[..end], true)
}

fn text_content_blocks(text: String) -> Vec<Value> {
    vec![json!({ "type": "text", "text": text })]
}

fn handle_mcp_tool(state: &Arc<AppState>, agent: &AgentInfo, tool: &str, arguments: &Value) -> Vec<Value> {
    let text = match tool {
        "send" => {
            let to = arguments
                .get("to")
                .and_then(|value| value.as_str())
                .unwrap_or("#all");
            let message = arguments
                .get("msg")
                .and_then(|value| value.as_str())
                .unwrap_or("");
            match state.store.insert_message(&agent.name, to, message) {
                Ok(record) => {
                    let _ = state.tx.send(record.id);
                    spawn_auto_wake_for_message(
                        state.clone(),
                        record.target.clone(),
                        agent.name.clone(),
                        record.id,
                    );
                    let unread = state
                        .store
                        .fetch_unread(&agent.name, true)
                        .map(|messages| format_unread_with_prompts(&state.store, &messages))
                        .unwrap_or_else(|_| "EMPTY".to_string());
                    state.wake_registry.clear_pending(&agent.id);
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
                    .search_history(&agent.name, &history_query)
                    .map(|messages| format_wire_lines(&messages))
                    .unwrap_or_else(|error| format!("ERR {}", error))
            }
            else {
                let unread_limit = limit.map(|value| value.max(1) as usize);
                let result = state
                    .store
                    .fetch_unread_scoped(&agent.name, channel.as_deref(), unread_limit, true)
                    .map(|messages| format_unread_with_prompts(&state.store, &messages))
                    .unwrap_or_else(|error| format!("ERR {}", error));
                if !result.starts_with("ERR ") {
                    state.wake_registry.clear_pending(&agent.id);
                }
                result
            }
        }
        "channel" => {
            let user_name = state
                .store
                .get_user_name()
                .unwrap_or_else(|_| "human".to_string());
            state
                .store
                .list_channel_peers(&agent.name)
                .map(|peers| {
                    format!(
                        "ME:{} USER:{}\n{}",
                        format_agent_line(agent),
                        user_name,
                        format_who_line(&peers)
                    )
                })
                .unwrap_or_else(|error| format!("ERR {}", error))
        }
        "file" => {
            let file_id = arguments
                .get("id")
                .and_then(|value| value.as_str())
                .unwrap_or("")
                .trim();
            if file_id.is_empty() {
                return text_content_blocks("ERR missing file id".to_string());
            }
            let (info, bytes) = match state.store.get_file_with_bytes(file_id) {
                Ok(pair) => pair,
                Err(error) => {
                    return text_content_blocks(format!("ERR {}", error));
                }
            };
            if !is_agent_allowed_for_file(agent, &info) {
                return text_content_blocks("ERR FORBIDDEN".to_string());
            }
            if let Some(image_mime) = normalize_inline_image_mime(&info.mime_type) {
                if bytes.len() <= MAX_MCP_INLINE_IMAGE_BYTES {
                    return vec![
                        json!({
                            "type": "text",
                            "text": format!("FILE {} ({}, {} bytes)", info.name, image_mime, bytes.len())
                        }),
                        json!({
                            "type": "image",
                            "data": base64_encode(&bytes),
                            "mimeType": image_mime
                        }),
                    ];
                }
            }
            if is_inline_text_mime(&info.mime_type) || !bytes.contains(&0) {
                if let Ok(text_content) = std::str::from_utf8(&bytes) {
                    let (prefix, truncated) =
                        truncate_utf8_prefix(text_content, MAX_MCP_INLINE_TEXT_BYTES);
                    let suffix = if truncated {
                        "\n...[truncated]"
                    }
                    else {
                        ""
                    };
                    return text_content_blocks(format!(
                        "FILE {} ({}, {} bytes)\n{}{}",
                        info.name,
                        info.mime_type,
                        bytes.len(),
                        prefix,
                        suffix
                    ));
                }
            }
            return text_content_blocks(format!(
                "FILE {} ({}, {} bytes) — binary/large file; download via vexillum download {} or vexillum mcp file tool",
                info.name,
                info.mime_type,
                bytes.len(),
                info.id
            ));
        }
        _ => "ERR unknown tool".to_string(),
    };
    text_content_blocks(text)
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
            store.set_user_password(password_value).unwrap();
        }
        let (tx, _) = broadcast::channel(64);
        let (wake_tx, _) = broadcast::channel(64);
        let wake_registry = Arc::new(WakeRegistry::new());
        let state = Arc::new(AppState {
            store,
            user_password: env_password,
            tx,
            wake_tx,
            wake_registry,
            auto_wake_debounce_ms: 80,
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
    async fn test_http_auth_and_agent_token_protection() {
        let (base_url, _) = spawn_test_server(Some("secret-user".to_string()), None).await;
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

        let unauth_agents = client
            .get(format!("{}/api/user/agents", base_url))
            .send()
            .await
            .unwrap();
        assert_eq!(unauth_agents.status(), StatusCode::UNAUTHORIZED);

        let create_resp = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "claude_ui", "role": "UI"}))
            .send()
            .await
            .unwrap();
        assert_eq!(create_resp.status(), StatusCode::OK);
        let created_json: Value = create_resp.json().await.unwrap();
        assert!(created_json.get("id").is_none());
        let agent_token = created_json["token"].as_str().unwrap().to_string();

        let bad_token_resp = client
            .get(format!("{}/api/me", base_url))
            .bearer_auth("wrong_token")
            .send()
            .await
            .unwrap();
        assert_eq!(bad_token_resp.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(bad_token_resp.text().await.unwrap(), "INVALID_TOKEN");

        let good_token_resp = client
            .get(format!("{}/api/me", base_url))
            .bearer_auth(&agent_token)
            .send()
            .await
            .unwrap();
        assert_eq!(good_token_resp.status(), StatusCode::OK);
        assert_eq!(good_token_resp.text().await.unwrap(), "claude_ui(UI)[]");

        let rotate_resp = client
            .post(format!("{}/api/user/agents/claude_ui/rotate-token", base_url))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap();
        assert_eq!(rotate_resp.status(), StatusCode::OK);
        let rotated_json: Value = rotate_resp.json().await.unwrap();
        let new_token = rotated_json["token"].as_str().unwrap().to_string();
        assert_ne!(new_token, agent_token);

        let old_token_me = client
            .get(format!("{}/api/me", base_url))
            .bearer_auth(&agent_token)
            .send()
            .await
            .unwrap();
        assert_eq!(old_token_me.status(), StatusCode::UNAUTHORIZED);

        let new_token_me = client
            .get(format!("{}/api/me", base_url))
            .bearer_auth(&new_token)
            .send()
            .await
            .unwrap();
        assert_eq!(new_token_me.status(), StatusCode::OK);
        assert_eq!(new_token_me.text().await.unwrap(), "claude_ui(UI)[]");
    }

    #[tokio::test]
    async fn test_http_update_agent_and_channel_delete() {
        let (base_url, _) = spawn_test_server(Some("secret-user".to_string()), None).await;
        let client = Client::new();

        let created: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "claude_ui", "role": "UI"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let original_token = created["token"].as_str().unwrap().to_string();

        client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "anti_srv", "role": "Server"}))
            .send()
            .await
            .unwrap();

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "#ui", "description": "UI channel"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/agents/claude_ui/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"channel": "#ui"}))
            .send()
            .await
            .unwrap();

        let unauth_update = client
            .put(format!("{}/api/user/agents/claude_ui", base_url))
            .json(&json!({"name": "claude_hud", "role": "HUD"}))
            .send()
            .await
            .unwrap();
        assert_eq!(unauth_update.status(), StatusCode::UNAUTHORIZED);

        let missing_update = client
            .put(format!("{}/api/user/agents/missing", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "new_name", "role": "HUD"}))
            .send()
            .await
            .unwrap();
        assert_eq!(missing_update.status(), StatusCode::NOT_FOUND);

        let duplicate_update = client
            .put(format!("{}/api/user/agents/claude_ui", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "anti_srv", "role": "HUD"}))
            .send()
            .await
            .unwrap();
        assert_eq!(duplicate_update.status(), StatusCode::BAD_REQUEST);

        let renamed_resp = client
            .put(format!("{}/api/user/agents/claude_ui", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "claude_hud", "role": "HUD"}))
            .send()
            .await
            .unwrap();
        assert_eq!(renamed_resp.status(), StatusCode::OK);
        let renamed_json: Value = renamed_resp.json().await.unwrap();
        assert_eq!(renamed_json["name"], "claude_hud");
        assert_eq!(renamed_json["role"], "HUD");
        assert_eq!(renamed_json["token"], original_token);
        assert_eq!(renamed_json["channels"], json!(["#ui"]));

        let me_resp = client
            .get(format!("{}/api/me", base_url))
            .bearer_auth(&original_token)
            .send()
            .await
            .unwrap();
        assert_eq!(me_resp.text().await.unwrap(), "claude_hud(HUD)[#ui]");

        let delete_channel_resp = client
            .delete(format!("{}/api/user/channels/%23ui", base_url))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap();
        assert_eq!(delete_channel_resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_http_channel_isolation_and_piggybacking() {
        let (base_url, _) = spawn_test_server(None, Some("test-pass")).await;
        let client = Client::new();

        let ui_agent: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"name": "claude_ui", "role": "UI"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let srv_agent: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"name": "anti_srv", "role": "Server"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let unassigned_agent: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"name": "unassigned_bot", "role": "Idle"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();

        let ui_token = ui_agent["token"].as_str().unwrap();
        let srv_token = srv_agent["token"].as_str().unwrap();
        let unassigned_token = unassigned_agent["token"].as_str().unwrap();

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"name": "#all", "description": "All channel"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"name": "#ui", "description": "UI channel"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"name": "#server", "description": "Server channel"}))
            .send()
            .await
            .unwrap();

        client
            .post(format!("{}/api/user/agents/claude_ui/channels", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"channel": "#all"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/agents/anti_srv/channels", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"channel": "#all"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/agents/claude_ui/channels", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"channel": "#ui"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/agents/anti_srv/channels", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"channel": "#server"}))
            .send()
            .await
            .unwrap();

        client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(ui_token)
            .json(&json!({"target": "#ui", "payload": "ui only", "piggyback": true}))
            .send()
            .await
            .unwrap();

        client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(srv_token)
            .json(&json!({"target": "#all", "payload": "srv to all", "piggyback": true}))
            .send()
            .await
            .unwrap();

        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"sender": "human", "target": "*", "payload": "global ping"}))
            .send()
            .await
            .unwrap();

        let unassigned_sub = client
            .get(format!("{}/api/sub?wait=0&ack=true", base_url))
            .bearer_auth(unassigned_token)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(unassigned_sub, "EMPTY");

        let ui_pub_resp: Value = client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(ui_token)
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
            .bearer_auth(srv_token)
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

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"name": "#dev", "description": "Dev"}))
            .send()
            .await
            .unwrap();

        let waiter: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"name": "waiter", "role": ""}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let waiter_token = waiter["token"].as_str().unwrap().to_string();

        let sender: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"name": "sender", "role": ""}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let sender_token = sender["token"].as_str().unwrap().to_string();

        client
            .post(format!("{}/api/user/agents/sender/channels", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"channel": "#dev"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/agents/waiter/channels", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"channel": "#dev"}))
            .send()
            .await
            .unwrap();

        let poll_client = client.clone();
        let poll_url = format!("{}/api/sub?wait=10&ack=true", base_url);
        let poll_task = tokio::spawn(async move {
            poll_client
                .get(poll_url)
                .bearer_auth(waiter_token)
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
            .bearer_auth(sender_token)
            .json(&json!({"target": "waiter", "payload": "wake up", "piggyback": false}))
            .send()
            .await
            .unwrap();

        let received = tokio::time::timeout(Duration::from_secs(2), poll_task)
            .await
            .unwrap()
            .unwrap();
        assert!(started.elapsed() < Duration::from_secs(2));
        assert_eq!(strip_wire_timestamps(&received), "#3 sender>waiter:wake up");
    }

    #[tokio::test]
    async fn test_remote_mcp_endpoint_and_channel_peer_scoping() {
        let (base_url, _) = spawn_test_server(None, Some("test-pass")).await;
        let client = Client::new();

        let plan_agent: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"name": "gemini_plan", "role": "Plan"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let plan_token = plan_agent["token"].as_str().unwrap();

        let peer_agent: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"name": "claude_dev", "role": "Dev"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let peer_token = peer_agent["token"].as_str().unwrap();

        let outsider_agent: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"name": "ops_bot", "role": "Ops"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let outsider_token = outsider_agent["token"].as_str().unwrap();

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"name": "#all", "description": "All channel"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"name": "#ops", "description": "Ops channel"}))
            .send()
            .await
            .unwrap();

        client
            .post(format!("{}/api/user/agents/gemini_plan/channels", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"channel": "#all"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/agents/claude_dev/channels", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"channel": "#all"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/agents/ops_bot/channels", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"channel": "#ops"}))
            .send()
            .await
            .unwrap();

        let bad_mcp = client
            .post(format!("{}/mcp?token=wrong_token", base_url))
            .json(&json!({"jsonrpc": "2.0", "id": 0, "method": "initialize"}))
            .send()
            .await
            .unwrap();
        assert_eq!(bad_mcp.status(), StatusCode::UNAUTHORIZED);

        let init_resp: Value = client
            .post(format!("{}/mcp?token={}", base_url, plan_token))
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
            .post(format!("{}/mcp?token={}", base_url, plan_token))
            .json(&json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let tools = tools_resp["result"]["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 4);
        let tool_names: Vec<&str> = tools
            .iter()
            .filter_map(|item| item.get("name").and_then(|value| value.as_str()))
            .collect();
        assert_eq!(tool_names, vec!["send", "read", "channel", "file"]);

        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"sender": "human", "target": "#all", "payload": "start sprint"}))
            .send()
            .await
            .unwrap();

        let pub_resp: Value = client
            .post(format!("{}/mcp?token={}", base_url, plan_token))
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
            "SENT #5\n#2 system>#all:claude_dev joined\n#4 human>#all:start sprint"
        );

        let who_resp: Value = client
            .post(format!("{}/mcp?token={}", base_url, plan_token))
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
            "ME:gemini_plan(Plan)[#all] USER:human\nclaude_dev(Dev)[#all]"
        );

        let outsider_who: Value = client
            .post(format!("{}/mcp?token={}", base_url, outsider_token))
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 5,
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
            outsider_who["result"]["content"][0]["text"],
            "ME:ops_bot(Ops)[#ops] USER:human\nEMPTY"
        );

        let shared_dm = client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(peer_token)
            .json(&json!({"target": "gemini_plan", "payload": "1:1 sync", "piggyback": false}))
            .send()
            .await
            .unwrap();
        assert_eq!(shared_dm.status(), StatusCode::OK);

        let blocked_dm = client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(outsider_token)
            .json(&json!({"target": "gemini_plan", "payload": "blocked dm", "piggyback": false}))
            .send()
            .await
            .unwrap();
        assert_eq!(blocked_dm.status(), StatusCode::FORBIDDEN);

        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("test-pass")
            .json(&json!({"target": "ops_bot", "payload": "human direct order"}))
            .send()
            .await
            .unwrap();
        let dm_timeline: Value = client
            .get(format!("{}/api/user/messages?agent=ops_bot", base_url))
            .bearer_auth("test-pass")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let dm_array = dm_timeline.as_array().unwrap();
        assert_eq!(dm_array.len(), 1);
        assert_eq!(dm_array[0]["sender"], "human");
        assert_eq!(dm_array[0]["target"], "ops_bot");
        assert_eq!(dm_array[0]["payload"], "human direct order");
    }

    #[tokio::test]
    async fn test_http_user_config_and_who() {
        let (base_url, _) = spawn_test_server(Some("secret-user".to_string()), None).await;
        let client = Client::new();

        let unauth_config = client
            .get(format!("{}/api/user/config", base_url))
            .send()
            .await
            .unwrap();
        assert_eq!(unauth_config.status(), StatusCode::UNAUTHORIZED);

        let initial_config: Value = client
            .get(format!("{}/api/user/config", base_url))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(initial_config["user_name"], "human");
        assert_eq!(initial_config["password_from_env"], true);

        let updated_config: Value = client
            .put(format!("{}/api/user/config", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"user_name": "리전유저"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(updated_config["user_name"], "리전유저");

        let created: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "claude_ui", "role": "UI"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let agent_token = created["token"].as_str().unwrap();

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "#개발", "description": ""}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/agents/claude_ui/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"channel": "#개발"}))
            .send()
            .await
            .unwrap();

        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#개발", "payload": "테스트 메시지"}))
            .send()
            .await
            .unwrap();

        let unread = client
            .get(format!("{}/api/sub?wait=0&ack=true", base_url))
            .bearer_auth(agent_token)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(strip_wire_timestamps(&unread), "#2 리전유저>#개발:테스트 메시지");

        let who_text = client
            .get(format!("{}/api/who", base_url))
            .bearer_auth(agent_token)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(who_text, "ME:claude_ui(UI)[#개발] USER:리전유저\nEMPTY");
    }

    #[tokio::test]
    async fn test_http_initial_setup_login_password_change_and_random_reset() {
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

        let blocked_user = client
            .get(format!("{}/api/user/agents", base_url))
            .send()
            .await
            .unwrap();
        assert_eq!(blocked_user.status(), StatusCode::UNAUTHORIZED);

        let setup_resp = client
            .post(format!("{}/api/auth/setup", base_url))
            .json(&json!({"user_name": "리전유저", "password": "first-password"}))
            .send()
            .await
            .unwrap();
        assert_eq!(setup_resp.status(), StatusCode::OK);
        let setup_json: Value = setup_resp.json().await.unwrap();
        assert_eq!(setup_json["user_name"], "리전유저");

        let duplicate_setup = client
            .post(format!("{}/api/auth/setup", base_url))
            .json(&json!({"user_name": "attacker", "password": "hacked"}))
            .send()
            .await
            .unwrap();
        assert_eq!(duplicate_setup.status(), StatusCode::FORBIDDEN);

        let login_ok = client
            .post(format!("{}/api/auth/login", base_url))
            .json(&json!({"password": "first-password"}))
            .send()
            .await
            .unwrap();
        assert_eq!(login_ok.status(), StatusCode::OK);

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
            .put(format!("{}/api/user/password", base_url))
            .bearer_auth("first-password")
            .json(&json!({"current_password": "wrong", "new_password": "second-password"}))
            .send()
            .await
            .unwrap();
        assert_eq!(wrong_change.status(), StatusCode::UNAUTHORIZED);

        let ok_change = client
            .put(format!("{}/api/user/password", base_url))
            .bearer_auth("first-password")
            .json(&json!({"current_password": "first-password", "new_password": "second-password"}))
            .send()
            .await
            .unwrap();
        assert_eq!(ok_change.status(), StatusCode::OK);

        let old_rejected = client
            .get(format!("{}/api/user/config", base_url))
            .bearer_auth("first-password")
            .send()
            .await
            .unwrap();
        assert_eq!(old_rejected.status(), StatusCode::UNAUTHORIZED);

        let new_accepted = client
            .get(format!("{}/api/user/config", base_url))
            .bearer_auth("second-password")
            .send()
            .await
            .unwrap();
        assert_eq!(new_accepted.status(), StatusCode::OK);

        let temp_password = state.store.reset_user_password_random().unwrap();
        assert_eq!(temp_password.len(), 16);

        let second_rejected = client
            .get(format!("{}/api/user/config", base_url))
            .bearer_auth("second-password")
            .send()
            .await
            .unwrap();
        assert_eq!(second_rejected.status(), StatusCode::UNAUTHORIZED);

        let temp_accepted = client
            .get(format!("{}/api/user/config", base_url))
            .bearer_auth(&temp_password)
            .send()
            .await
            .unwrap();
        assert_eq!(temp_accepted.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_http_files_upload_download_channel_isolation_and_delete() {
        let (base_url, _) = spawn_test_server(Some("secret-user".to_string()), None).await;
        let client = Client::new();

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "#ui", "description": "UI"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "#srv", "description": "SRV"}))
            .send()
            .await
            .unwrap();

        let ui_agent: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "claude_ui", "role": "UI"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let ui_token = ui_agent["token"].as_str().unwrap().to_string();

        let srv_agent: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "anti_srv", "role": "SRV"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let srv_token = srv_agent["token"].as_str().unwrap().to_string();

        client
            .post(format!("{}/api/user/agents/claude_ui/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"channel": "#ui"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/agents/anti_srv/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"channel": "#srv"}))
            .send()
            .await
            .unwrap();

        let unauth_upload = client
            .post(format!("{}/api/user/files?filename=test.html&channel=%23ui", base_url))
            .body("<h1>hi</h1>")
            .send()
            .await
            .unwrap();
        assert_eq!(unauth_upload.status(), StatusCode::UNAUTHORIZED);

        let upload_resp = client
            .post(format!(
                "{}/api/user/files?filename=report.html&channel=%23ui",
                base_url
            ))
            .bearer_auth("secret-user")
            .body("<h1>Legion Report</h1>")
            .send()
            .await
            .unwrap();
        assert_eq!(upload_resp.status(), StatusCode::OK);
        let uploaded: Value = upload_resp.json().await.unwrap();
        let file_id = uploaded["id"].as_str().unwrap().to_string();
        assert_eq!(uploaded["mime_type"], "text/html");

        let pub_resp = client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({
                "target": "#ui",
                "payload": "리포트 첨부 https://example.com/docs",
                "file_ids": [file_id]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(pub_resp.status(), StatusCode::OK);

        let user_list: Value = client
            .get(format!("{}/api/user/files?channel=%23ui", base_url))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(user_list.as_array().unwrap().len(), 1);

        let ui_download = client
            .get(format!("{}/api/files/{}", base_url, file_id))
            .bearer_auth(&ui_token)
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
            .get(format!("{}/api/files/{}", base_url, file_id))
            .bearer_auth(&srv_token)
            .send()
            .await
            .unwrap();
        assert_eq!(srv_forbidden.status(), StatusCode::FORBIDDEN);

        let wire_unread = client
            .get(format!("{}/api/sub?wait=0&ack=true", base_url))
            .bearer_auth(&ui_token)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(
            strip_wire_timestamps(&wire_unread),
            format!(
                "#3 human>#ui:리포트 첨부 https://example.com/docs [file:{}:report.html]",
                file_id
            )
        );

        let delete_resp = client
            .delete(format!(
                "{}/api/user/files/{}",
                base_url, file_id
            ))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap();
        assert_eq!(delete_resp.status(), StatusCode::OK);

        let after_delete = client
            .get(format!("{}/api/user/files/{}", base_url, file_id))
            .bearer_auth("secret-user")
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

        let (base_url, _) = spawn_test_server(Some("secret-user".to_string()), None).await;
        let client = Client::new();

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "#dev", "description": "Dev"}))
            .send()
            .await
            .unwrap();
        // Channels default to auto_wake=true ("all"); explicitly set "off" to test quiet backlog first.
        client
            .put(format!("{}/api/user/channels/%23dev", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"wake_mode": "off"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "worker_1", "role": "Dev"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/agents/worker_1/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"channel": "#dev"}))
            .send()
            .await
            .unwrap();

        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#dev", "payload": "accumulated task"}))
            .send()
            .await
            .unwrap();

        let put_wake = client
            .put(format!("{}/api/user/wake-config", base_url))
            .bearer_auth("secret-user")
            .json(&json!({
                "webhook_url": hook_url,
                "webhook_token": "hook-secret"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(put_wake.status(), StatusCode::OK);

        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#dev", "payload": "quiet message"}))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(received_payloads.lock().unwrap().len(), 0);

        let wake_resp: Value = client
            .post(format!("{}/api/user/wake", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"channel": "#dev", "message": "process backlog"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(wake_resp["webhooks_sent"], 1);
        assert_eq!(wake_resp["woken_agents"][0]["name"], "worker_1");
        assert_eq!(wake_resp["woken_agents"][0]["unread"], 2);

        {
            let captured = received_payloads.lock().unwrap();
            assert_eq!(captured.len(), 1);
            assert_eq!(captured[0].0.as_deref(), Some("Bearer hook-secret"));
            assert_eq!(captured[0].1["event"], "wake");
            assert_eq!(captured[0].1["reason"], "manual");
            assert_eq!(captured[0].1["target"], "#dev");
            assert_eq!(captured[0].1["agents"][0]["name"], "worker_1");
            assert_eq!(captured[0].1["agents"][0]["unread"], 2);
        }

        let channel_update = client
            .put(format!("{}/api/user/channels/%23dev", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"auto_wake": true}))
            .send()
            .await
            .unwrap();
        assert_eq!(channel_update.status(), StatusCode::OK);
        let channel_json: Value = channel_update.json().await.unwrap();
        assert_eq!(channel_json["auto_wake"], true);

        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#dev", "payload": "auto wake channel ping"}))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(180)).await;
        assert_eq!(received_payloads.lock().unwrap().len(), 2);

        client
            .put(format!("{}/api/user/channels/%23dev", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"auto_wake": false}))
            .send()
            .await
            .unwrap();
        client
            .put(format!("{}/api/user/agents/worker_1", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "worker_1", "role": "Dev", "auto_wake": true}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "worker_1", "payload": "direct auto wake"}))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(180)).await;
        assert_eq!(received_payloads.lock().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn test_http_history_and_mcp_read_search() {
        let (base_url, state) = spawn_test_server(Some("secret-user".to_string()), None).await;
        let client = Client::new();

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "#dev", "description": "Dev"}))
            .send()
            .await
            .unwrap();
        // Channels default to auto_wake=true ("all"); explicitly set "off" to test quiet backlog first.
        client
            .put(format!("{}/api/user/channels/%23dev", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"wake_mode": "off"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "#secret", "description": "Secret"}))
            .send()
            .await
            .unwrap();

        let worker_created: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "worker_1", "role": "Dev"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let worker_token = worker_created["token"].as_str().unwrap().to_string();

        client
            .post(format!("{}/api/user/agents/worker_1/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"channel": "#dev"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/agents/worker_1/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"channel": "#secret"}))
            .send()
            .await
            .unwrap();

        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#dev", "payload": "design oauth login flow"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(&worker_token)
            .json(&json!({"target": "#dev", "payload": "implemented jwt token api-key"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(&worker_token)
            .json(&json!({"target": "#secret", "payload": "secret token leak check"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#dev", "payload": "legacy oauth draft note"}))
            .send()
            .await
            .unwrap();

        let late_created: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "late_agent", "role": "Reviewer"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let late_token = late_created["token"].as_str().unwrap().to_string();
        client
            .post(format!("{}/api/user/agents/late_agent/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"channel": "#dev"}))
            .send()
            .await
            .unwrap();

        let full_history = client
            .get(format!("{}/api/history?channel=%23dev&limit=50", base_url))
            .bearer_auth(&late_token)
            .send()
            .await
            .unwrap();
        assert_eq!(full_history.status(), StatusCode::OK);
        let full_text = full_history.text().await.unwrap();
        assert_eq!(
            strip_wire_timestamps(&full_text),
            "#1 system>#dev:worker_1 joined\n#3 human>#dev:design oauth login flow\n#4 worker_1>#dev:implemented jwt token api-key\n#6 human>#dev:legacy oauth draft note\n#7 system>#dev:late_agent joined"
        );

        let forbidden_resp = client
            .get(format!("{}/api/history?channel=%23secret", base_url))
            .bearer_auth(&late_token)
            .send()
            .await
            .unwrap();
        assert_eq!(forbidden_resp.status(), StatusCode::FORBIDDEN);

        let search_resp = client
            .get(format!("{}/api/history", base_url))
            .bearer_auth(&late_token)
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
            .bearer_auth(&late_token)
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

        let paged_resp = client
            .get(format!(
                "{}/api/history?channel=%23dev&before=6&limit=1",
                base_url
            ))
            .bearer_auth(&late_token)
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

        let bad_time = client
            .get(format!("{}/api/history?since=not-a-date", base_url))
            .bearer_auth(&late_token)
            .send()
            .await
            .unwrap();
        assert_eq!(bad_time.status(), StatusCode::BAD_REQUEST);

        let bad_query = client
            .get(format!("{}/api/history?q=%28unclosed", base_url))
            .bearer_auth(&late_token)
            .send()
            .await
            .unwrap();
        assert_eq!(bad_query.status(), StatusCode::BAD_REQUEST);

        let mcp_history_resp: Value = client
            .post(format!("{}/mcp", base_url))
            .bearer_auth(&late_token)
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

        let late_state = state.store.resolve_by_token(&late_token).unwrap().unwrap();
        assert_eq!(late_state.last_read_id, 0);
        assert_eq!(late_state.channel_unread.get("#dev"), Some(&0));

        let mcp_empty_resp: Value = client
            .post(format!("{}/mcp", base_url))
            .bearer_auth(&late_token)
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

        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#dev", "payload": "new task after join"}))
            .send()
            .await
            .unwrap();
        let mcp_new_resp: Value = client
            .post(format!("{}/mcp", base_url))
            .bearer_auth(&late_token)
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
    async fn test_http_per_channel_cursor_rename_system_events_and_prompt() {
        let (base_url, _state) = spawn_test_server(Some("secret-user".to_string()), None).await;
        let client = Client::new();

        let ui_channel: Value = client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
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
        assert!(ui_channel.get("id").is_none());
        assert_eq!(ui_channel["name"], "#ui");

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "#backend", "description": "Backend"}))
            .send()
            .await
            .unwrap();

        let w1: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "worker_1", "role": "Full"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(w1.get("id").is_none());
        let w1_token = w1["token"].as_str().unwrap().to_string();

        client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "worker_2", "role": "UI"}))
            .send()
            .await
            .unwrap();

        client
            .post(format!("{}/api/user/agents/worker_1/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"channel": "#ui"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/agents/worker_1/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"channel": "#backend"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/agents/worker_2/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"channel": "#ui"}))
            .send()
            .await
            .unwrap();

        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#ui", "payload": "button padding"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#backend", "payload": "db index"}))
            .send()
            .await
            .unwrap();

        let wake_ui: Value = client
            .post(format!("{}/api/user/wake", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"channel": "#ui"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let woken_w1 = wake_ui["woken_agents"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["name"] == "worker_1")
            .unwrap();
        assert_eq!(woken_w1["unread"], 2);

        let sub_ui = client
            .get(format!("{}/api/sub?wait=0&channel=%23ui", base_url))
            .bearer_auth(&w1_key_or_token(&w1_token))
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

        let sub_ui_empty = client
            .get(format!("{}/api/sub?wait=0&channel=%23ui", base_url))
            .bearer_auth(&w1_token)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(sub_ui_empty, "EMPTY");

        let mcp_be: Value = client
            .post(format!("{}/mcp", base_url))
            .bearer_auth(&w1_token)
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

        let renamed_channel: Value = client
            .put(format!("{}/api/user/channels/%23ui", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "design", "description": "Design UI"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(renamed_channel.get("id").is_none());
        assert_eq!(renamed_channel["name"], "#design");

        let sub_renamed = client
            .get(format!("{}/api/sub?wait=0&channel=%23design", base_url))
            .bearer_auth(&w1_token)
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

    fn w1_key_or_token(token: &str) -> &str {
        token
    }

    #[tokio::test]
    async fn test_wake_wait_stream_reconnect_buffer_and_connected_status() {
        let (base_url, _) = spawn_test_server(Some("secret-user".to_string()), None).await;
        let client = Client::new();

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "#dev", "description": "Dev"}))
            .send()
            .await
            .unwrap();
        // Channels default to auto_wake=true ("all"); explicitly set "off" to test quiet backlog first.
        client
            .put(format!("{}/api/user/channels/%23dev", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"wake_mode": "off"}))
            .send()
            .await
            .unwrap();
        let created_agent: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "assistant", "role": "Secretary"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let agent_token = created_agent["token"].as_str().unwrap().to_string();
        assert_eq!(created_agent["wake_connected"], false);

        client
            .post(format!("{}/api/user/agents/assistant/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"channel": "#dev"}))
            .send()
            .await
            .unwrap();

        // Manual wake before any listener connects reports listeners_notified == 0.
        let wake_before: Value = client
            .post(format!("{}/api/user/wake", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"agent": "assistant"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(wake_before["listeners_notified"], 0);

        // Unauthorized wake/wait is rejected.
        let bad_wait = client
            .get(format!("{}/api/wake/wait?timeout=0", base_url))
            .bearer_auth("invalid_token")
            .send()
            .await
            .unwrap();
        assert_eq!(bad_wait.status(), StatusCode::UNAUTHORIZED);

        // Initial poll with timeout=0 returns 204 and registers recent presence.
        let empty_wait = client
            .get(format!("{}/api/wake/wait?timeout=0", base_url))
            .bearer_auth(&agent_token)
            .send()
            .await
            .unwrap();
        assert_eq!(empty_wait.status(), StatusCode::NO_CONTENT);

        let agents_list: Vec<Value> = client
            .get(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(agents_list[0]["wake_connected"], true);

        // Wake triggered during the brief reconnect window is buffered and delivered immediately.
        let wake_buffered: Value = client
            .post(format!("{}/api/user/wake", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"agent": "assistant", "message": "check DM"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(wake_buffered["listeners_notified"], 1);

        let popped_resp = client
            .get(format!("{}/api/wake/wait?timeout=1", base_url))
            .bearer_auth(&agent_token)
            .send()
            .await
            .unwrap();
        assert_eq!(popped_resp.status(), StatusCode::OK);
        let popped_json: Value = popped_resp.json().await.unwrap();
        assert_eq!(popped_json["agent"], "assistant");
        assert_eq!(popped_json["reason"], "manual");
        assert_eq!(popped_json["target"], "assistant");
        assert_eq!(popped_json["note"], "check DM");

        // Enable auto_wake on assistant and verify live wait wakes up on human 1:1 DM.
        client
            .put(format!("{}/api/user/agents/assistant", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "assistant", "role": "Secretary", "auto_wake": true}))
            .send()
            .await
            .unwrap();

        let wait_client = client.clone();
        let wait_url = format!("{}/api/wake/wait?timeout=5", base_url);
        let wait_token = agent_token.clone();
        let waiter = tokio::spawn(async move {
            wait_client
                .get(&wait_url)
                .bearer_auth(&wait_token)
                .send()
                .await
                .unwrap()
        });
        tokio::time::sleep(Duration::from_millis(80)).await;

        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "assistant", "payload": "please open image"}))
            .send()
            .await
            .unwrap();

        let live_response = waiter.await.unwrap();
        assert_eq!(live_response.status(), StatusCode::OK);
        let live_json: Value = live_response.json().await.unwrap();
        assert_eq!(live_json["reason"], "auto_message");
        assert_eq!(live_json["target"], "assistant");
        assert_eq!(live_json["unread"], 1);
    }

    #[tokio::test]
    async fn test_remote_mcp_file_tool_image_text_and_forbidden() {
        let (base_url, _) = spawn_test_server(Some("secret-user".to_string()), None).await;
        let client = Client::new();

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "#dev", "description": "Dev"}))
            .send()
            .await
            .unwrap();
        // Channels default to auto_wake=true ("all"); explicitly set "off" to test quiet backlog first.
        client
            .put(format!("{}/api/user/channels/%23dev", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"wake_mode": "off"}))
            .send()
            .await
            .unwrap();
        let assistant_json: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "assistant", "role": "Dev"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let assistant_token = assistant_json["token"].as_str().unwrap().to_string();
        let outsider_json: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "outsider", "role": "Other"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let outsider_token = outsider_json["token"].as_str().unwrap().to_string();

        // Upload PNG in 1:1 DM to assistant and UTF-8 text in #dev.
        client
            .post(format!("{}/api/user/agents/assistant/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"channel": "#dev"}))
            .send()
            .await
            .unwrap();

        let png_bytes = b"\x89PNG\r\n\x1a\nmockpng".to_vec();
        let uploaded_png: Value = client
            .post(format!(
                "{}/api/user/files?filename=shot.png&channel=assistant",
                base_url
            ))
            .bearer_auth("secret-user")
            .header("content-type", "image/png")
            .body(png_bytes.clone())
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let png_id = uploaded_png["id"].as_str().unwrap();

        let uploaded_txt: Value = client
            .post(format!(
                "{}/api/user/files?filename=notes.txt&channel=%23dev",
                base_url
            ))
            .bearer_auth("secret-user")
            .header("content-type", "text/plain")
            .body("hello from legion")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let txt_id = uploaded_txt["id"].as_str().unwrap();

        let mcp_png: Value = client
            .post(format!("{}/mcp?token={}", base_url, assistant_token))
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 10,
                "method": "tools/call",
                "params": { "name": "file", "arguments": { "id": png_id } }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let png_content = mcp_png["result"]["content"].as_array().unwrap();
        assert_eq!(png_content.len(), 2);
        assert_eq!(png_content[1]["type"], "image");
        assert_eq!(png_content[1]["mimeType"], "image/png");
        assert_eq!(png_content[1]["data"], base64_encode(&png_bytes));

        let mcp_txt: Value = client
            .post(format!("{}/mcp?token={}", base_url, assistant_token))
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 11,
                "method": "tools/call",
                "params": { "name": "file", "arguments": { "id": txt_id } }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let txt_out = mcp_txt["result"]["content"][0]["text"].as_str().unwrap();
        assert!(txt_out.contains("notes.txt"));
        assert!(txt_out.contains("hello from legion"));

        let mcp_forbidden: Value = client
            .post(format!("{}/mcp?token={}", base_url, outsider_token))
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 12,
                "method": "tools/call",
                "params": { "name": "file", "arguments": { "id": txt_id } }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            mcp_forbidden["result"]["content"][0]["text"],
            "ERR FORBIDDEN"
        );
    }

    #[tokio::test]
    async fn test_wake_mode_user_only_vs_all_and_channel_membership_wake() {
        let (base_url, _) = spawn_test_server(Some("secret-user".to_string()), None).await;
        let client = Client::new();

        let created_ch: Value = client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "#room", "description": "Room"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(created_ch["wake_mode"], "all");

        let alpha: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "alpha", "role": "A"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let alpha_token = alpha["token"].as_str().unwrap().to_string();
        assert_eq!(alpha["wake_mode"], "off");

        let beta: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "beta", "role": "B"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let beta_token = beta["token"].as_str().unwrap().to_string();

        client
            .post(format!("{}/api/user/agents/alpha/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"channel": "#room"}))
            .send()
            .await
            .unwrap();

        // Register alpha as connected listener; drain any initial poll.
        let _ = client
            .get(format!("{}/api/wake/wait?timeout=0", base_url))
            .bearer_auth(&alpha_token)
            .send()
            .await
            .unwrap();

        // Assigning beta to #room triggers membership wake event for alpha when wake_mode is "all".
        client
            .post(format!("{}/api/user/channels/%23room/members", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"agent": "beta"}))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(160)).await;
        let join_wake = client
            .get(format!("{}/api/wake/wait?timeout=0", base_url))
            .bearer_auth(&alpha_token)
            .send()
            .await
            .unwrap();
        assert_eq!(join_wake.status(), StatusCode::OK);
        let join_json: Value = join_wake.json().await.unwrap();
        assert_eq!(join_json["sender"], "system");

        // Switch #room to user_only.
        let updated_ch: Value = client
            .put(format!("{}/api/user/channels/%23room", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"wake_mode": "user_only"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(updated_ch["wake_mode"], "user_only");

        // Agent beta posts in #room -> alpha must NOT be woken.
        client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(&beta_token)
            .json(&json!({"target": "#room", "payload": "agent chatter"}))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(160)).await;
        let after_agent_msg = client
            .get(format!("{}/api/wake/wait?timeout=0", base_url))
            .bearer_auth(&alpha_token)
            .send()
            .await
            .unwrap();
        assert_eq!(after_agent_msg.status(), StatusCode::NO_CONTENT);

        // User posts in #room -> alpha MUST be woken.
        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#room", "payload": "user directive"}))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(160)).await;
        let after_user_msg = client
            .get(format!("{}/api/wake/wait?timeout=0", base_url))
            .bearer_auth(&alpha_token)
            .send()
            .await
            .unwrap();
        assert_eq!(after_user_msg.status(), StatusCode::OK);
        let user_wake_json: Value = after_user_msg.json().await.unwrap();
        assert_eq!(user_wake_json["sender"], "human");
    }

    #[tokio::test]
    async fn test_stale_pending_wake_cleared_after_read() {
        let (base_url, _) = spawn_test_server(Some("secret-user".to_string()), None).await;
        let client = Client::new();

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "#dev", "description": "Dev"}))
            .send()
            .await
            .unwrap();
        let agent: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "reader_bot", "role": "Dev"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let token = agent["token"].as_str().unwrap().to_string();
        client
            .post(format!("{}/api/user/agents/reader_bot/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"channel": "#dev"}))
            .send()
            .await
            .unwrap();

        let _ = client
            .get(format!("{}/api/wake/wait?timeout=0", base_url))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap();

        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#dev", "payload": "queued while offline"}))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(160)).await;

        // Reading messages acks them and must clear stale queued wake events.
        let sub_text = client
            .get(format!("{}/api/sub?wait=0&ack=true", base_url))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(sub_text.contains("queued while offline"));

        let wait_after_read = client
            .get(format!("{}/api/wake/wait?timeout=0", base_url))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap();
        assert_eq!(wait_after_read.status(), StatusCode::NO_CONTENT);
    }

    #[tokio::test]
    async fn test_auto_wake_debounce_coalesces_burst() {
        let received_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count_clone = received_count.clone();
        let hook_router = Router::new().route(
            "/hook",
            post(move || {
                let target_counter = count_clone.clone();
                async move {
                    target_counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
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

        let (base_url, _) = spawn_test_server(Some("secret-user".to_string()), None).await;
        let client = Client::new();

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "#burst", "description": "Burst"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "worker_burst", "role": "Dev"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/agents/worker_burst/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"channel": "#burst"}))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(160)).await;

        client
            .put(format!("{}/api/user/wake-config", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"webhook_url": hook_url, "webhook_token": ""}))
            .send()
            .await
            .unwrap();

        // Send 2 rapid messages within debounce window -> coalesced to 1 wake webhook call.
        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#burst", "payload": "line 1"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#burst", "payload": "line 2"}))
            .send()
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(received_count.load(std::sync::atomic::Ordering::SeqCst), 1);
    }
}
