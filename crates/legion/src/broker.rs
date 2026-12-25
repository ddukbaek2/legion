use crate::db::{
    format_agent_line, format_who_line, format_wire_lines, format_wire_lines_with_prompts,
    normalize_channel, parse_agent_scope, parse_wake_mode_int, AgentInfo, AgentUpdateFields,
    ChannelInfo, ChannelUpdateFields, FileInfo, FilePayloadReader, HistoryQuery, MessageRecord,
    MessageSendOptions, Store, StoreError, UserMessageSearchScope, WakeConfig,
    WorkspaceUpdateFields, MAX_AVATAR_BYTES, MAX_FILE_BYTES, MAX_UPLOAD_CHUNK_BYTES,
};
use axum::{
    body::{Body, Bytes},
    extract::{DefaultBodyLimit, Path, Query, Request, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::{delete, get, post, put},
    Json, Router,
};
use chrono::{DateTime, Local};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};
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

#[derive(Clone, Default)]
struct DebounceState {
    token: u64,
    sender: String,
    message_id: Option<i64>,
    priority: u8,
    call_all_or_unfiltered: bool,
    explicit_call_all: bool,
    call_targets: HashSet<String>,
}

struct DebounceOutcome {
    sender: String,
    message_id: Option<i64>,
    call_all_or_unfiltered: bool,
    explicit_call_all: bool,
    call_targets: HashSet<String>,
}

#[derive(Default)]
struct WakeRegistryInner {
    active_counts: HashMap<String, usize>,
    last_poll: HashMap<String, Instant>,
    pending: HashMap<String, VecDeque<WakeEvent>>,
    debounce_states: HashMap<String, DebounceState>,
}

pub struct WakeRegistry {
    inner: Mutex<WakeRegistryInner>,
}

impl WakeRegistry {
    fn lock_inner(&self) -> std::sync::MutexGuard<'_, WakeRegistryInner> {
        match self.inner.lock() {
            Ok(guard) => guard,
            Err(poisoned) => {
                eprintln!("[legion] WARNING: recovered poisoned mutex (broker.wake_registry)");
                poisoned.into_inner()
            }
        }
    }

    pub fn new() -> Self {
        Self {
            inner: Mutex::new(WakeRegistryInner::default()),
        }
    }

    pub fn mark_connected(&self, agent_id: &str) {
        let mut guard = self.lock_inner();
        let count = guard.active_counts.entry(agent_id.to_string()).or_insert(0);
        *count += 1;
        guard.last_poll.insert(agent_id.to_string(), Instant::now());
    }

    pub fn mark_disconnected(&self, agent_id: &str) {
        let mut guard = self.lock_inner();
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
        let guard = self.lock_inner();
        if guard.active_counts.get(agent_id).copied().unwrap_or(0) > 0 {
            return true;
        }
        match guard.last_poll.get(agent_id) {
            Some(timestamp) => timestamp.elapsed() < Duration::from_secs(45),
            None => false,
        }
    }

    pub fn enqueue_if_connected(&self, agent_id: &str, event: WakeEvent) -> bool {
        let mut guard = self.lock_inner();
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
        let mut guard = self.lock_inner();
        let queue = guard.pending.get_mut(agent_id)?;
        let item = queue.pop_front();
        if queue.is_empty() {
            guard.pending.remove(agent_id);
        }
        item
    }

    pub fn clear_pending(&self, agent_id: &str) {
        let mut guard = self.lock_inner();
        guard.pending.remove(agent_id);
    }

    pub fn active_connection_count(&self) -> (usize, usize) {
        let guard = self.lock_inner();
        let connected_unique_agents = guard
            .active_counts
            .values()
            .filter(|count| **count > 0)
            .count();
        let total_active_wait_streams: usize = guard.active_counts.values().sum();
        (connected_unique_agents, total_active_wait_streams)
    }

    pub fn rename_pending_target(&self, old_target: &str, new_target: &str) {
        let old_trimmed = old_target.trim();
        let new_trimmed = new_target.trim();
        if old_trimmed.is_empty() || new_trimmed.is_empty() || old_trimmed == new_trimmed {
            return;
        }
        let mut guard = self.lock_inner();
        for queue in guard.pending.values_mut() {
            for event in queue.iter_mut() {
                if event.agent == old_trimmed {
                    event.agent = new_trimmed.to_string();
                }
                if event.target == old_trimmed {
                    event.target = new_trimmed.to_string();
                }
                if event.sender == old_trimmed {
                    event.sender = new_trimmed.to_string();
                }
            }
        }
        let old_debounce_key = format!("auto:{}", old_trimmed);
        let new_debounce_key = format!("auto:{}", new_trimmed);
        if let Some(old_state) = guard.debounce_states.remove(&old_debounce_key) {
            guard.debounce_states.insert(new_debounce_key, old_state);
        }
    }

    #[allow(dead_code)]
    pub fn bump_debounce_with_priority(
        &self,
        key: &str,
        sender: &str,
        message_id: Option<i64>,
        priority: u8,
    ) -> u64 {
        self.bump_debounce_with_call(key, sender, message_id, priority, &[], false)
    }

    pub fn bump_debounce_with_call(
        &self,
        key: &str,
        sender: &str,
        message_id: Option<i64>,
        priority: u8,
        call_targets: &[String],
        call_all: bool,
    ) -> u64 {
        let mut guard = self.lock_inner();
        let entry = guard.debounce_states.entry(key.to_string()).or_default();
        let next_token = entry.token.wrapping_add(1);
        let first_event = entry.token == 0;
        entry.token = next_token;
        if first_event || priority >= entry.priority {
            entry.sender = sender.to_string();
            entry.message_id = message_id;
            entry.priority = priority;
        }
        if first_event {
            entry.call_targets.clear();
            for target_name in call_targets {
                let trimmed = target_name.trim();
                if !trimmed.is_empty() {
                    entry.call_targets.insert(trimmed.to_string());
                }
            }
            entry.explicit_call_all = call_all;
            entry.call_all_or_unfiltered = call_all || entry.call_targets.is_empty();
        }
        else {
            if call_all {
                entry.explicit_call_all = true;
                entry.call_all_or_unfiltered = true;
            }
            else if call_targets.is_empty() {
                entry.call_all_or_unfiltered = true;
            }
            else {
                for target_name in call_targets {
                    let trimmed = target_name.trim();
                    if !trimmed.is_empty() {
                        entry.call_targets.insert(trimmed.to_string());
                    }
                }
            }
        }
        next_token
    }

    fn take_debounce_outcome_if_latest(
        &self,
        key: &str,
        token: u64,
    ) -> Option<DebounceOutcome> {
        let mut guard = self.lock_inner();
        let matches = guard
            .debounce_states
            .get(key)
            .map_or(false, |entry| entry.token == token);
        if !matches {
            return None;
        }
        guard.debounce_states.remove(key).map(|entry| DebounceOutcome {
            sender: entry.sender,
            message_id: entry.message_id,
            call_all_or_unfiltered: entry.call_all_or_unfiltered,
            explicit_call_all: entry.explicit_call_all,
            call_targets: entry.call_targets,
        })
    }

    #[allow(dead_code)]
    pub fn take_debounce_if_latest(
        &self,
        key: &str,
        token: u64,
    ) -> Option<(String, Option<i64>)> {
        self.take_debounce_outcome_if_latest(key, token)
            .map(|outcome| (outcome.sender, outcome.message_id))
    }

    pub fn remove_agent(&self, agent_id: &str) {
        let mut guard = self.lock_inner();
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
    pub data_dir: Option<PathBuf>,
    pub bind_addr: Option<String>,
    pub key_file: Option<PathBuf>,
    pub update_in_progress: Arc<AtomicBool>,
    pub metrics: Arc<crate::metrics::ServerMetrics>,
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
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub ai_type: Option<String>,
    #[serde(default)]
    pub provider: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub effort: Option<String>,
    #[serde(default)]
    pub device_info: Option<String>,
    #[serde(default)]
    pub memo: Option<String>,
    #[serde(default)]
    pub color: Option<String>,
    #[serde(default)]
    pub scope: Option<String>,
    #[serde(default)]
    pub is_active: Option<bool>,
}

#[derive(Deserialize)]
pub struct UpdateAgentReq {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub ai_type: Option<String>,
    #[serde(default)]
    pub provider: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub effort: Option<String>,
    #[serde(default)]
    pub device_info: Option<String>,
    #[serde(default)]
    pub memo: Option<String>,
    #[serde(default)]
    pub is_active: Option<bool>,
    #[serde(default)]
    pub color: Option<String>,
    #[serde(default)]
    pub scope: Option<String>,
    #[serde(default)]
    pub wake_url: Option<String>,
    #[serde(default)]
    pub auto_wake: Option<bool>,
    #[serde(default)]
    pub wake_mode: Option<String>,
}

#[derive(Deserialize)]
pub struct CloneAgentReq {
    #[serde(default)]
    pub name: Option<String>,
}

#[derive(Deserialize)]
pub struct CreateChannelReq {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub color: Option<String>,
    #[serde(default)]
    pub topic: Option<String>,
    #[serde(default)]
    pub memo: Option<String>,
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
    pub color: Option<String>,
    #[serde(default)]
    pub topic: Option<String>,
    #[serde(default)]
    pub memo: Option<String>,
    #[serde(default)]
    pub auto_wake: Option<bool>,
    #[serde(default)]
    pub wake_mode: Option<String>,
    #[serde(default)]
    pub system_prompt: Option<String>,
    #[serde(default)]
    pub speakers: Option<Vec<String>>,
    #[serde(default)]
    pub max_messages: Option<i64>,
    #[serde(default)]
    pub reset_message_limit: Option<bool>,
    #[serde(default)]
    pub is_active: Option<bool>,
}

#[derive(Deserialize)]
pub struct ChannelMemberActiveReq {
    pub agent: String,
    #[serde(default)]
    pub active: Option<bool>,
    #[serde(default)]
    pub mode: Option<String>,
}

#[derive(Deserialize)]
pub struct ChannelSpeakersReq {
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default)]
    pub can_wake: Option<bool>,
    #[serde(default)]
    pub speakers: Option<Vec<String>>,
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
    #[serde(default)]
    pub workspace_id: Option<String>,
    pub agent: String,
}

#[derive(Deserialize)]
pub struct AgentChannelDeleteQuery {
    #[serde(default)]
    pub workspace_id: Option<String>,
    pub channel: String,
}

#[derive(Deserialize)]
pub struct PubReq {
    #[serde(default)]
    pub target: String,
    #[serde(default)]
    pub payload: String,
    #[serde(default = "default_true")]
    pub piggyback: bool,
    #[serde(default)]
    pub file_ids: Vec<String>,
    #[serde(default)]
    pub reply_to: Option<i64>,
    #[serde(default, alias = "targets")]
    pub call_targets: Vec<String>,
    #[serde(default)]
    pub call_all: bool,
    #[serde(default)]
    pub no_reply: bool,
    #[serde(default)]
    pub options: Option<Value>,
}

#[derive(Deserialize)]
pub struct UserPubReq {
    #[serde(default)]
    pub sender: Option<String>,
    #[serde(default)]
    pub target: String,
    #[serde(default)]
    pub payload: String,
    #[serde(default)]
    pub file_ids: Vec<String>,
    #[serde(default)]
    pub reply_to: Option<i64>,
    #[serde(default, alias = "targets")]
    pub call_targets: Vec<String>,
    #[serde(default)]
    pub call_all: bool,
    #[serde(default)]
    pub no_reply: bool,
}

#[derive(Deserialize)]
pub struct UpdateConfigReq {
    #[serde(default)]
    pub user_name: Option<String>,
    #[serde(default)]
    pub user_title: Option<String>,
    #[serde(default)]
    pub user_description: Option<String>,
    #[serde(default)]
    pub legion_name: Option<String>,
    #[serde(default)]
    pub legion_description: Option<String>,
}

fn deserialize_opt_bool<'de, D>(deserializer: D) -> Result<Option<bool>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct OptBoolVisitor;
    impl<'de> serde::de::Visitor<'de> for OptBoolVisitor {
        type Value = Option<bool>;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("an optional boolean or 1/0/true/false string")
        }
        fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_some<D2: serde::Deserializer<'de>>(self, d: D2) -> Result<Self::Value, D2::Error> {
            d.deserialize_any(self)
        }
        fn visit_bool<E: serde::de::Error>(self, v: bool) -> Result<Self::Value, E> {
            Ok(Some(v))
        }
        fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
            Ok(Some(v != 0))
        }
        fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Self::Value, E> {
            Ok(Some(v != 0))
        }
        fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
            match v.trim().to_ascii_lowercase().as_str() {
                "1" | "true" | "yes" => Ok(Some(true)),
                "0" | "false" | "no" | "" => Ok(Some(false)),
                _ => Err(E::custom(format!("invalid bool value: {}", v))),
            }
        }
    }
    deserializer.deserialize_option(OptBoolVisitor)
}

#[derive(Deserialize)]
pub struct ExportQuery {
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub channel: Option<String>,
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_bool")]
    pub inbox: Option<bool>,
    #[serde(default)]
    pub scope: Option<String>,
    #[serde(default)]
    pub format: Option<String>,
}

#[derive(Deserialize)]
pub struct UserEventsQuery {
    #[serde(default)]
    pub password: Option<String>,
}

#[derive(Deserialize)]
pub struct FileUploadQuery {
    #[serde(default)]
    pub workspace_id: Option<String>,
    pub filename: Option<String>,
    pub channel: Option<String>,
}

#[derive(Deserialize)]
pub struct BeginChunkedUploadReq {
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub channel: Option<String>,
    #[serde(default)]
    pub filename: Option<String>,
    #[serde(default)]
    pub content_type: Option<String>,
    #[serde(default)]
    pub total_size: Option<u64>,
}

#[derive(Deserialize)]
pub struct FileListQuery {
    #[serde(default)]
    pub workspace_id: Option<String>,
    pub channel: Option<String>,
}

#[derive(Deserialize, Default)]
pub struct WorkspaceQuery {
    #[serde(default)]
    pub workspace_id: Option<String>,
}

#[derive(Deserialize)]
pub struct CreateWorkspaceReq {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub color: Option<String>,
}

#[derive(Deserialize)]
pub struct UpdateWorkspaceReq {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub color: Option<String>,
    #[serde(default)]
    pub sort_order: Option<i64>,
}

#[derive(Deserialize)]
pub struct ReorderWorkspacesReq {
    pub workspace_ids: Vec<String>,
}

#[derive(Deserialize)]
pub struct WakeReq {
    #[serde(default)]
    pub workspace_id: Option<String>,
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
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub channel: Option<String>,
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_bool")]
    pub inbox: Option<bool>,
    #[serde(default)]
    pub id: Option<i64>,
    #[serde(default)]
    pub q: Option<String>,
    #[serde(default)]
    pub around: Option<i64>,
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
    let mut agent = state.store.resolve_by_token(&token).ok().flatten()?;
    if let Some(raw_version) = headers
        .get("x-vexillum-version")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        if agent.client_version != raw_version {
            let _ = state
                .store
                .record_agent_client_version(&agent.id, raw_version);
            agent.client_version = raw_version.to_string();
        }
    }
    Some(agent)
}

fn extract_workspace_id(
    state: &AppState,
    headers: &HeaderMap,
    query_workspace_id: Option<&str>,
) -> Result<String, StoreError> {
    let requested = query_workspace_id
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .or_else(|| {
            headers
                .get("x-workspace-id")
                .and_then(|value| value.to_str().ok())
                .map(str::trim)
                .filter(|value| !value.is_empty())
        });
    state.store.resolve_workspace_id(requested)
}

pub fn build_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/", get(dashboard))
        .route("/favicon.svg", get(favicon_svg))
        .route("/favicon.ico", get(favicon_ico))
        .route("/icon-192.png", get(pwa_icon_192))
        .route("/icon-512.png", get(pwa_icon_512))
        .route("/apple-touch-icon.png", get(apple_touch_icon))
        .route("/manifest.webmanifest", get(manifest_webmanifest))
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
        .route("/api/files/uploads", post(api_begin_chunked_upload))
        .route(
            "/api/files/uploads/:upload_id/:chunk_index",
            put(api_upload_chunk).layer(DefaultBodyLimit::max(MAX_UPLOAD_CHUNK_BYTES + 4096)),
        )
        .route(
            "/api/files/uploads/:upload_id/complete",
            post(api_complete_chunked_upload),
        )
        .route("/api/files/uploads/:upload_id", delete(api_abort_chunked_upload))
        .route("/api/files/:id", get(api_get_file))
        .route(
            "/mcp",
            post(api_mcp)
                .get(api_mcp_sse)
                .delete(api_mcp_delete)
                .layer(DefaultBodyLimit::max(MAX_FILE_BYTES * 2)),
        )
        // User Dashboard endpoints (mandatory password auth)
        .route("/api/user/events", get(user_events))
        .route("/api/user/overview", get(user_overview))
        .route(
            "/api/user/workspaces",
            get(user_list_workspaces).post(user_create_workspace),
        )
        .route("/api/user/workspaces/order", put(user_reorder_workspaces))
        .route(
            "/api/user/workspaces/:id",
            get(user_get_workspace)
                .put(user_update_workspace)
                .delete(user_delete_workspace),
        )
        .route(
            "/api/user/workspaces/:id/avatar",
            get(user_get_workspace_avatar)
                .post(user_upload_workspace_avatar)
                .put(user_upload_workspace_avatar)
                .delete(user_delete_workspace_avatar)
                .layer(DefaultBodyLimit::max(MAX_AVATAR_BYTES + 4096)),
        )
        .route(
            "/api/user/agents",
            get(user_list_agents).post(user_create_agent),
        )
        .route(
            "/api/user/agents/:name",
            put(user_update_agent).delete(user_delete_agent),
        )
        .route(
            "/api/user/agents/:name/avatar",
            get(user_get_agent_avatar)
                .post(user_upload_agent_avatar)
                .put(user_upload_agent_avatar)
                .delete(user_delete_agent_avatar)
                .layer(DefaultBodyLimit::max(MAX_AVATAR_BYTES + 4096)),
        )
        .route(
            "/api/user/agents/:name/clone",
            post(user_clone_agent),
        )
        .route(
            "/api/user/agents/:name/ack-dm",
            post(user_ack_agent_dm),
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
            "/api/user/channels/:name/avatar",
            get(user_get_channel_avatar)
                .post(user_upload_channel_avatar)
                .put(user_upload_channel_avatar)
                .delete(user_delete_channel_avatar)
                .layer(DefaultBodyLimit::max(MAX_AVATAR_BYTES + 4096)),
        )
        .route(
            "/api/user/channels/:name/members",
            post(user_add_channel_member).delete(user_remove_channel_member),
        )
        .route(
            "/api/user/channels/:name/members/active",
            put(user_set_channel_member_active),
        )
        .route(
            "/api/user/channels/:name/speakers",
            put(user_set_channel_speakers),
        )
        .route(
            "/api/user/profile/avatar",
            get(user_get_user_avatar)
                .post(user_upload_user_avatar)
                .put(user_upload_user_avatar)
                .delete(user_delete_user_avatar)
                .layer(DefaultBodyLimit::max(MAX_AVATAR_BYTES + 4096)),
        )
        .route(
            "/api/user/messages",
            get(user_list_messages).post(user_send_message),
        )
        .route("/api/user/inbox/ack", post(user_ack_inbox))
        .route("/api/user/export", get(user_export))
        .route("/api/user/provider-icon/:slug", get(user_provider_icon))
        .route(
            "/api/user/files",
            get(user_list_files)
                .post(user_upload_file)
                .layer(DefaultBodyLimit::max(MAX_FILE_BYTES + 4096)),
        )
        .route("/api/user/files/uploads", post(user_begin_chunked_upload))
        .route(
            "/api/user/files/uploads/:upload_id/:chunk_index",
            put(user_upload_chunk).layer(DefaultBodyLimit::max(MAX_UPLOAD_CHUNK_BYTES + 4096)),
        )
        .route(
            "/api/user/files/uploads/:upload_id/complete",
            post(user_complete_chunked_upload),
        )
        .route(
            "/api/user/files/uploads/:upload_id",
            delete(user_abort_chunked_upload),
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
        .route("/api/user/plugins", get(user_list_plugins))
        .route("/api/user/plugins/:id", put(user_toggle_plugin))
        .route("/api/user/update/check", get(user_check_update))
        .route("/api/user/update/apply", post(user_apply_update))
        .route("/api/user/server-stats", get(user_server_stats))
        .route("/api/user/server-logs", get(user_server_logs))
        .route(
            "/api/user/server-logs/download",
            get(user_download_server_logs),
        )
        .layer(middleware::from_fn_with_state(
            state.clone(),
            request_logging_middleware,
        ))
        .layer(CorsLayer::permissive())
        .with_state(state)
}

async fn request_logging_middleware(
    State(state): State<Arc<AppState>>,
    request: Request,
    next: Next,
) -> Response {
    let method = request.method().clone();
    let uri_text = request.uri().to_string();
    let sanitized_uri = crate::logging::sanitize_uri(&uri_text);
    let path = request.uri().path().to_string();
    let workspace_header = request
        .headers()
        .get("x-workspace-id")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("-")
        .to_string();
    let is_long_poll = path == "/api/wake/wait" || path == "/api/events" || path == "/api/user/events";
    let started_at = Instant::now();

    let response = next.run(request).await;

    let elapsed_ms = started_at.elapsed().as_millis();
    let status_code = response.status().as_u16();
    state.metrics.record_request(
        method.as_str(),
        &path,
        status_code,
        elapsed_ms as u64,
        is_long_poll,
    );
    let is_optional_asset_miss = status_code == 404
        && (path.starts_with("/api/user/provider-icon/") || path.ends_with("/avatar"));

    if status_code >= 500 {
        crate::logging::log_error(
            "http",
            &format!(
                "{} {} status={} duration_ms={} ws={}",
                method, sanitized_uri, status_code, elapsed_ms, workspace_header
            ),
        );
    }
    else if status_code >= 400 && !is_optional_asset_miss {
        crate::logging::log_warn(
            "http",
            &format!(
                "{} {} status={} duration_ms={} ws={}",
                method, sanitized_uri, status_code, elapsed_ms, workspace_header
            ),
        );
    }

    if !is_long_poll && elapsed_ms >= 500 {
        crate::logging::log_warn(
            "slow",
            &format!(
                "{} {} status={} duration_ms={} ws={}",
                method, sanitized_uri, status_code, elapsed_ms, workspace_header
            ),
        );
    }

    response
}

pub async fn run_server(
    bind: &str,
    data_dir: &str,
    key_file: Option<&str>,
    user_password: Option<String>,
    user_name: Option<String>,
    reset_password: bool,
    max_file_bytes: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let log_path = crate::logging::init_server_logging(data_dir);
    crate::logging::log_info(
        "startup",
        &format!(
            "legion v{} starting (bind={}, data_dir={}, log_file={}, max_file_mb={})",
            env!("CARGO_PKG_VERSION"),
            bind,
            data_dir,
            log_path.display(),
            max_file_bytes / (1024 * 1024)
        ),
    );

    let store = match Store::open_encrypted(data_dir, key_file) {
        Ok(opened) => opened,
        Err(error) => {
            crate::logging::log_error(
                "startup",
                &format!("Store::open_encrypted failed: {}", error),
            );
            return Err(error.into());
        }
    };
    store.set_max_chunked_file_bytes(max_file_bytes);

    if reset_password {
        let temporary_password = match store.reset_user_password_random() {
            Ok(password) => password,
            Err(error) => {
                crate::logging::log_error(
                    "startup",
                    &format!("reset_user_password_random failed: {}", error),
                );
                return Err(error.into());
            }
        };
        crate::logging::log_info("startup", "dashboard password was reset to a temporary value");
        println!("==================================================");
        println!("Dashboard password has been reset.");
        println!("Temporary password: {}", temporary_password);
        println!("Log in at the dashboard and change it inside.");
        println!("==================================================");
    }

    if let Some(resolved_user_name) = user_name {
        if !resolved_user_name.trim().is_empty() {
            if let Err(error) = store.set_user_name(&resolved_user_name) {
                crate::logging::log_error(
                    "startup",
                    &format!("set_user_name failed: {}", error),
                );
                return Err(error.into());
            }
        }
    }

    let workspace_count = store.list_workspaces().map(|items| items.len()).unwrap_or(0);
    let agent_count = store.list_agents().map(|items| items.len()).unwrap_or(0);
    let channel_count = store.list_channels().map(|items| items.len()).unwrap_or(0);
    crate::logging::log_info(
        "startup",
        &format!(
            "store ready (workspaces={}, default_ws_agents={}, default_ws_channels={})",
            workspace_count, agent_count, channel_count
        ),
    );

    let plugins_dir_path = PathBuf::from(data_dir).join("plugins");
    if let Err(error) = fs::create_dir_all(&plugins_dir_path) {
        crate::logging::log_error(
            "startup",
            &format!("failed to prepare plugins directory {}: {}", plugins_dir_path.display(), error),
        );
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
        data_dir: Some(PathBuf::from(data_dir)),
        bind_addr: Some(bind.to_string()),
        key_file: key_file.map(PathBuf::from),
        update_in_progress: Arc::new(AtomicBool::new(false)),
        metrics: Arc::new(crate::metrics::ServerMetrics::new()),
    });
    let app = build_router(state);

    let listener = match tokio::net::TcpListener::bind(bind).await {
        Ok(bound) => bound,
        Err(error) => {
            crate::logging::log_error(
                "startup",
                &format!("failed to bind {}: {}", bind, error),
            );
            return Err(error.into());
        }
    };
    crate::logging::log_info("startup", &format!("listening on http://{}", bind));
    println!("legion server listening on http://{}", bind);
    if let Err(error) = axum::serve(listener, app).await {
        crate::logging::log_error("startup", &format!("axum::serve exited with error: {}", error));
        return Err(error.into());
    }
    crate::logging::log_info("shutdown", "server stopped cleanly");
    Ok(())
}

async fn dashboard() -> Html<&'static str> {
    Html(DASHBOARD_HTML)
}

fn serve_static_asset(bytes: &'static [u8], content_type: &'static str) -> Response {
    let mut response = (StatusCode::OK, bytes).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(content_type),
    );
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=86400"),
    );
    response
}

async fn favicon_svg() -> Response {
    const FAVICON_SVG_BYTES: &[u8] = include_bytes!("../assets/favicon.svg");
    serve_static_asset(FAVICON_SVG_BYTES, "image/svg+xml; charset=utf-8")
}

async fn favicon_ico() -> Response {
    const FAVICON_ICO_BYTES: &[u8] = include_bytes!("../assets/favicon.ico");
    serve_static_asset(FAVICON_ICO_BYTES, "image/x-icon")
}

async fn pwa_icon_192() -> Response {
    const ICON_192_BYTES: &[u8] = include_bytes!("../assets/icon-192.png");
    serve_static_asset(ICON_192_BYTES, "image/png")
}

async fn pwa_icon_512() -> Response {
    const ICON_512_BYTES: &[u8] = include_bytes!("../assets/icon-512.png");
    serve_static_asset(ICON_512_BYTES, "image/png")
}

async fn apple_touch_icon() -> Response {
    const APPLE_TOUCH_ICON_BYTES: &[u8] = include_bytes!("../assets/apple-touch-icon.png");
    serve_static_asset(APPLE_TOUCH_ICON_BYTES, "image/png")
}

async fn manifest_webmanifest(State(state): State<Arc<AppState>>) -> Response {
    let (legion_name, legion_description) = state.store.get_legion_info().unwrap_or_default();
    let app_name = if legion_name.is_empty() {
        "Legion".to_string()
    }
    else {
        legion_name
    };
    let app_desc = if legion_description.is_empty() {
        "Multi-agent workspace and real-time messenger".to_string()
    }
    else {
        legion_description
    };
    let manifest = json!({
        "name": app_name,
        "short_name": app_name,
        "description": app_desc,
        "start_url": "/",
        "display": "standalone",
        "background_color": "#170a0e",
        "theme_color": "#170a0e",
        "icons": [
            {
                "src": "/icon-192.png",
                "sizes": "192x192",
                "type": "image/png",
                "purpose": "any maskable"
            },
            {
                "src": "/icon-512.png",
                "sizes": "512x512",
                "type": "image/png",
                "purpose": "any maskable"
            },
            {
                "src": "/favicon.svg",
                "sizes": "any",
                "type": "image/svg+xml",
                "purpose": "any"
            }
        ]
    });
    let mut response = (StatusCode::OK, manifest.to_string()).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/manifest+json; charset=utf-8"),
    );
    response
}

async fn api_auth_status(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let setup_required = effective_user_password(&state).is_none();
    let (legion_name, legion_description) = state.store.get_legion_info().unwrap_or_default();
    (
        StatusCode::OK,
        Json(json!({
            "setup_required": setup_required,
            "version": env!("CARGO_PKG_VERSION"),
            "legion_name": legion_name,
            "legion_description": legion_description
        })),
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
    let base_line = format_agent_line(&agent);
    if agent.client_version.is_empty() {
        (StatusCode::OK, base_line)
    }
    else {
        (StatusCode::OK, format!("{}[vexillum v{}]", base_line, agent.client_version))
    }
}

fn format_unread_with_prompts_in_workspace(
    store: &Store,
    workspace_id: &str,
    messages: &[MessageRecord],
) -> String {
    if messages.is_empty() {
        return "EMPTY".to_string();
    }
    let prompts = store
        .channel_system_prompts_in_workspace(workspace_id)
        .unwrap_or_default();
    format_wire_lines_with_prompts(messages, &prompts)
}

fn format_channel_limit_stopped(channel_name: &str, current: i64, max: i64) -> String {
    format!(
        "STOPPED {}: message limit reached ({}/{}). Autonomous loop paused by user policy. Do NOT retry or DM peers to bypass; enter wait state immediately.",
        channel_name, current, max
    )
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
    if let Ok(Some((ch_name, cur, max))) = state
        .store
        .check_channel_agent_send_limit_in_workspace(&agent.workspace_id, &request.target)
    {
        let unread = if request.piggyback {
            let result = state
                .store
                .fetch_unread_scoped_in_workspace(
                    &agent.workspace_id,
                    &agent.name,
                    None,
                    Some(crate::db::DEFAULT_UNREAD_LIMIT),
                    true,
                )
                .map(|messages| format_unread_with_prompts_in_workspace(&state.store, &agent.workspace_id, &messages))
                .unwrap_or_else(|_| "EMPTY".to_string());
            state.wake_registry.clear_pending(&agent.id);
            result
        }
        else {
            "EMPTY".to_string()
        };
        return (
            StatusCode::OK,
            Json(json!({
                "id": 0,
                "stopped": format_channel_limit_stopped(&ch_name, cur, max),
                "unread": unread
            })),
        );
    }
    let options_obj = request.options.as_ref().and_then(|value| value.as_object());
    let opt_reply_to = request
        .reply_to
        .or_else(|| options_obj.and_then(|obj| obj.get("reply_to")).and_then(|v| v.as_i64()));
    let opt_call_all = request.call_all
        || options_obj
            .and_then(|obj| obj.get("call_all"))
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
    let opt_no_reply = request.no_reply
        || options_obj
            .and_then(|obj| obj.get("no_reply"))
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
    let mut merged_call_targets = request.call_targets.clone();
    if let Some(obj) = options_obj {
        if let Some(arr) = obj.get("call").or_else(|| obj.get("call_targets")).and_then(|v| v.as_array()) {
            for item in arr {
                if let Some(name) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                    if !merged_call_targets.iter().any(|existing| existing == name) {
                        merged_call_targets.push(name.to_string());
                    }
                }
            }
        }
    }
    let options = MessageSendOptions {
        file_ids: &request.file_ids,
        reply_to: opt_reply_to,
        call_targets: &merged_call_targets,
        call_all: opt_call_all,
        no_reply: opt_no_reply,
    };
    match state.store.insert_message_in_workspace(
        &agent.workspace_id,
        &agent.name,
        &request.target,
        &request.payload,
        &options,
    ) {
        Ok(message) => {
            let _ = state.tx.send(message.id);
            let limit_now_reached = message.target.starts_with('#')
                && state
                    .store
                    .is_channel_limit_reached_in_workspace(&agent.workspace_id, &message.target);
            if !limit_now_reached {
                spawn_auto_wake_for_message_with_options(
                    state.clone(),
                    agent.workspace_id.clone(),
                    message.target.clone(),
                    agent.name.clone(),
                    message.id,
                    message.call_targets.clone(),
                    message.call_all,
                    message.no_reply,
                );
            }
            let unread = if request.piggyback {
                let result = state
                    .store
                    .fetch_unread_scoped_in_workspace(
                        &agent.workspace_id,
                        &agent.name,
                        None,
                        Some(crate::db::DEFAULT_UNREAD_LIMIT),
                        true,
                    )
                    .map(|messages| format_unread_with_prompts_in_workspace(&state.store, &agent.workspace_id, &messages))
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
        match state.store.fetch_unread_scoped_in_workspace(
            &agent.workspace_id,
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
                    format_unread_with_prompts_in_workspace(&state.store, &agent.workspace_id, &messages),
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
    match state.store.search_history_in_workspace(&agent.workspace_id, &agent.name, &history_query) {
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
    let client_tag = if me.client_version.is_empty() {
        String::new()
    }
    else {
        format!(" CLIENT:vexillum v{}", me.client_version)
    };
    match state.store.list_channel_peers_in_workspace(&me.workspace_id, &me.name) {
        Ok(peers) => (
            StatusCode::OK,
            format!(
                "ME:{} USER:{}{}\n{}",
                format_agent_line(&me),
                user_name,
                client_tag,
                format_who_line(&peers)
            ),
        ),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, format!("ERR {}", error)),
    }
}

// --- User Dashboard Routes ---

fn populate_wake_status(state: &AppState, agent: &mut AgentInfo) {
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
            crate::logging::log_warn("store", &format!("forbidden: {}", message));
            (StatusCode::FORBIDDEN, Json(json!({"error": message})))
        }
        StoreError::NotFound(message) => (StatusCode::NOT_FOUND, Json(json!({"error": message}))),
        StoreError::SchemaMismatch(message) => {
            crate::logging::log_error("store", &format!("schema mismatch: {}", message));
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": message})),
            )
        }
        StoreError::Crypto(message) => {
            crate::logging::log_error("store", &format!("crypto error: {}", message));
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": message})),
            )
        }
        StoreError::Io(io_error) => {
            let text = io_error.to_string();
            crate::logging::log_error("store", &format!("io error: {}", text));
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": text})),
            )
        }
        StoreError::Sqlite(sqlite_error) => {
            let text = sqlite_error.to_string();
            crate::logging::log_error("store", &format!("sqlite error: {}", text));
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": text})),
            )
        }
    }
}

fn store_error_status(error: StoreError) -> Response {
    match error {
        StoreError::Validation(message) => (StatusCode::BAD_REQUEST, message).into_response(),
        StoreError::Forbidden(message) => {
            crate::logging::log_warn("store", &format!("forbidden: {}", message));
            (StatusCode::FORBIDDEN, message).into_response()
        }
        StoreError::NotFound(message) => (StatusCode::NOT_FOUND, message).into_response(),
        StoreError::SchemaMismatch(message) => {
            crate::logging::log_error("store", &format!("schema mismatch: {}", message));
            (StatusCode::INTERNAL_SERVER_ERROR, message).into_response()
        }
        StoreError::Crypto(message) => {
            crate::logging::log_error("store", &format!("crypto error: {}", message));
            (StatusCode::INTERNAL_SERVER_ERROR, message).into_response()
        }
        StoreError::Io(io_error) => {
            let text = io_error.to_string();
            crate::logging::log_error("store", &format!("io error: {}", text));
            (StatusCode::INTERNAL_SERVER_ERROR, text).into_response()
        }
        StoreError::Sqlite(sqlite_error) => {
            let text = sqlite_error.to_string();
            crate::logging::log_error("store", &format!("sqlite error: {}", text));
            (StatusCode::INTERNAL_SERVER_ERROR, text).into_response()
        }
    }
}

async fn user_list_workspaces(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    match state.store.list_workspaces() {
        Ok(workspaces) => (StatusCode::OK, Json(serde_json::to_value(workspaces).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn user_create_workspace(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<CreateWorkspaceReq>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    match state.store.create_workspace(
        &request.name,
        &request.description,
        request.color.as_deref(),
    ) {
        Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn user_get_workspace(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    match state.store.get_workspace(&id) {
        Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn user_update_workspace(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(request): Json<UpdateWorkspaceReq>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    match state.store.update_workspace(
        &id,
        WorkspaceUpdateFields {
            name: request.name.as_deref(),
            description: request.description.as_deref(),
            color: request.color.as_deref(),
            sort_order: request.sort_order,
        },
    ) {
        Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn user_reorder_workspaces(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<ReorderWorkspacesReq>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    match state.store.reorder_workspaces(&request.workspace_ids) {
        Ok(workspaces) => (StatusCode::OK, Json(serde_json::to_value(workspaces).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn user_delete_workspace(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if !check_user_auth(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let removed_agents = state.store.list_agents_in_workspace(&id).unwrap_or_default();
    match state.store.delete_workspace(&id) {
        Ok(_) => {
            for agent in removed_agents {
                state.wake_registry.remove_agent(&agent.id);
            }
            StatusCode::OK.into_response()
        }
        Err(error) => store_error_status(error),
    }
}

async fn user_upload_workspace_avatar(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: Bytes,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let content_type = header_content_type(&headers).unwrap_or("image/png");
    match state.store.save_workspace_avatar(&id, content_type, &body) {
        Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn user_get_workspace_avatar(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if !check_user_auth(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match state.store.get_workspace_avatar(&id) {
        Ok((mime_type, bytes)) => build_avatar_image_response(mime_type, bytes),
        Err(error) => store_error_status(error),
    }
}

async fn user_delete_workspace_avatar(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    match state.store.delete_workspace_avatar(&id) {
        Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn user_events(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<UserEventsQuery>,
) -> Response {
    let header_authorized = check_user_auth(&state, &headers);
    let query_authorized = if header_authorized {
        true
    }
    else {
        match effective_user_password(&state) {
            Some(expected_password) => {
                let candidate_password = query
                    .password
                    .as_deref()
                    .map(str::trim)
                    .filter(|value| !value.is_empty());
                candidate_password == Some(expected_password.as_str())
            }
            None => false,
        }
    };
    if !query_authorized {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        )
            .into_response();
    }

    let (sender, receiver) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(32);
    let mut event_receiver = state.tx.subscribe();
    let sse_guard = state.metrics.track_sse_connection();

    tokio::spawn(async move {
        let _active_sse_guard = sse_guard;
        let initial_comment = Bytes::from_static(b": connected\n\n");
        if sender.send(Ok(initial_comment)).await.is_err() {
            return;
        }
        let mut keepalive_interval = tokio::time::interval(Duration::from_secs(20));
        keepalive_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = keepalive_interval.tick() => {
                    if sender.send(Ok(Bytes::from_static(b": ping\n\n"))).await.is_err() {
                        break;
                    }
                }
                event_result = event_receiver.recv() => {
                    match event_result {
                        Ok(event_id) => {
                            let frame = format!("data: {}\n\n", event_id);
                            if sender.send(Ok(Bytes::from(frame))).await.is_err() {
                                break;
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            if sender.send(Ok(Bytes::from_static(b"data: 0\n\n"))).await.is_err() {
                                break;
                            }
                        }
                        Err(broadcast::error::RecvError::Closed) => {
                            break;
                        }
                    }
                }
            }
        }
    });

    let stream = ChannelByteStream { receiver };
    let mut response = Response::new(Body::from_stream(stream));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream; charset=utf-8"),
    );
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-cache"),
    );
    response.headers_mut().insert(
        "x-accel-buffering",
        HeaderValue::from_static("no"),
    );
    response
}

async fn user_overview(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let active_workspace_id =
        match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
            Ok(ws_id) => ws_id,
            Err(error) => return store_error_json(error),
        };
    let state_clone = state.clone();
    let blocking_result = tokio::task::spawn_blocking(move || -> Result<Value, StoreError> {
        let workspaces = state_clone.store.list_workspaces()?;
        let active_workspace = workspaces
            .iter()
            .find(|ws| ws.id == active_workspace_id)
            .cloned();
        let user_name = state_clone
            .store
            .get_user_name()
            .unwrap_or_else(|_| "human".to_string());
        let mut agents = state_clone.store.list_agents_in_workspace(&active_workspace_id)?;
        for agent in &mut agents {
            populate_wake_status(&state_clone, agent);
        }
        let channels = state_clone.store.list_channels_in_workspace(&active_workspace_id)?;
        let messages = state_clone.store.recent_logs_in_workspace(&active_workspace_id, 200, 0)?;
        let files = state_clone.store.list_files_in_workspace(&active_workspace_id, None)?;
        let legion_name = active_workspace
            .as_ref()
            .map(|ws| ws.name.clone())
            .unwrap_or_else(|| "Legion".to_string());
        let legion_description = active_workspace
            .as_ref()
            .map(|ws| ws.description.clone())
            .unwrap_or_default();
        let user_profile = state_clone.store.get_user_profile().ok();
        let inbox_unread_count = state_clone
            .store
            .count_user_inbox_unread_in_workspace(&active_workspace_id)
            .unwrap_or(0);
        Ok(json!({
            "user_name": user_name,
            "user_title": user_profile.as_ref().map(|p| p.title.as_str()).unwrap_or(""),
            "user_description": user_profile.as_ref().map(|p| p.description.as_str()).unwrap_or(""),
            "user_has_avatar": user_profile.as_ref().map(|p| p.has_avatar).unwrap_or(false),
            "user_avatar_updated_at": user_profile.as_ref().map(|p| p.avatar_updated_at.as_str()).unwrap_or(""),
            "legion_name": legion_name,
            "legion_description": legion_description,
            "active_workspace_id": active_workspace_id,
            "workspace": active_workspace,
            "workspaces": workspaces,
            "inbox_unread_count": inbox_unread_count,
            "agents": agents,
            "channels": channels,
            "messages": messages,
            "files": files
        }))
    })
    .await;

    match blocking_result {
        Ok(Ok(overview_json)) => (StatusCode::OK, Json(overview_json)),
        Ok(Err(store_error)) => store_error_json(store_error),
        Err(join_error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": format!("overview task failed: {}", join_error)})),
        ),
    }
}

async fn user_list_agents(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (StatusCode::UNAUTHORIZED, Json(Vec::<AgentInfo>::new()));
    }
    let Ok(workspace_id) = extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) else {
        return (StatusCode::NOT_FOUND, Json(Vec::new()));
    };
    match state.store.list_agents_in_workspace(&workspace_id) {
        Ok(mut agents) => {
            for agent in &mut agents {
                populate_wake_status(&state, agent);
            }
            (StatusCode::OK, Json(agents))
        }
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, Json(Vec::new())),
    }
}

async fn user_create_agent(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
    Json(request): Json<CreateAgentReq>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_json(error),
    };
    match state.store.create_agent_in_workspace(
        &workspace_id,
        &request.name,
        &request.role,
        request.description.as_deref(),
        request.ai_type.as_deref(),
        request.provider.as_deref(),
        request.model.as_deref(),
        request.effort.as_deref(),
        request.device_info.as_deref(),
        request.memo.as_deref(),
        request.color.as_deref(),
        request.scope.as_deref(),
        request.is_active,
    ) {
        Ok(mut info) => {
            populate_wake_status(&state, &mut info);
            (StatusCode::OK, Json(serde_json::to_value(info).unwrap()))
        }
        Err(error) => store_error_json(error),
    }
}

async fn user_update_agent(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
    Path(name): Path<String>,
    Json(request): Json<UpdateAgentReq>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_json(error),
    };
    if let Some(ref raw_scope) = request.scope {
        if parse_agent_scope(raw_scope).is_none() {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": "invalid scope (expected shared or workspace)"})),
            );
        }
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
    let previous_agent_name = name.trim().to_string();
    match state.store.update_agent_in_workspace(
        &workspace_id,
        &name,
        AgentUpdateFields {
            new_name: request.name.as_deref(),
            role: request.role.as_deref(),
            description: request.description.as_deref(),
            ai_type: request.ai_type.as_deref(),
            provider: request.provider.as_deref(),
            model: request.model.as_deref(),
            effort: request.effort.as_deref(),
            device_info: request.device_info.as_deref(),
            memo: request.memo.as_deref(),
            is_active: request.is_active,
            color: request.color.as_deref(),
            scope: request.scope.as_deref(),
            wake_url: request.wake_url.as_deref(),
            wake_mode: resolved_wake_mode,
        },
    ) {
        Ok(mut info) => {
            if info.name != previous_agent_name {
                state
                    .wake_registry
                    .rename_pending_target(&previous_agent_name, &info.name);
            }
            populate_wake_status(&state, &mut info);
            (StatusCode::OK, Json(serde_json::to_value(info).unwrap()))
        }
        Err(error) => store_error_json(error),
    }
}

async fn user_clone_agent(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
    Path(name): Path<String>,
    request_opt: Option<Json<CloneAgentReq>>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_json(error),
    };
    let requested_name = request_opt.and_then(|Json(body)| body.name);
    match state
        .store
        .clone_agent_in_workspace(&workspace_id, &name, requested_name.as_deref())
    {
        Ok(mut info) => {
            populate_wake_status(&state, &mut info);
            (StatusCode::OK, Json(serde_json::to_value(info).unwrap()))
        }
        Err(error) => store_error_json(error),
    }
}

fn build_avatar_image_response(mime_type: String, bytes: Vec<u8>) -> Response {
    let content_type = HeaderValue::from_str(&mime_type)
        .unwrap_or_else(|_| HeaderValue::from_static("image/png"));
    let mut response = (StatusCode::OK, bytes).into_response();
    let headers_mut = response.headers_mut();
    headers_mut.insert(header::CONTENT_TYPE, content_type);
    headers_mut.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-cache, no-store, must-revalidate"),
    );
    headers_mut.insert(
        header::HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    response
}

async fn user_upload_agent_avatar(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
    Path(name): Path<String>,
    body: Bytes,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_json(error),
    };
    let content_type = header_content_type(&headers).unwrap_or("image/png");
    match state
        .store
        .save_agent_avatar_in_workspace(&workspace_id, &name, content_type, &body)
    {
        Ok(mut info) => {
            populate_wake_status(&state, &mut info);
            (StatusCode::OK, Json(serde_json::to_value(info).unwrap()))
        }
        Err(error) => store_error_json(error),
    }
}

async fn user_get_agent_avatar(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
    Path(name): Path<String>,
) -> Response {
    if !check_user_auth(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_status(error),
    };
    match state.store.get_agent_avatar_in_workspace(&workspace_id, &name) {
        Ok((mime_type, bytes)) => build_avatar_image_response(mime_type, bytes),
        Err(error) => store_error_status(error),
    }
}

async fn user_delete_agent_avatar(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
    Path(name): Path<String>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_json(error),
    };
    match state
        .store
        .delete_agent_avatar_in_workspace(&workspace_id, &name)
    {
        Ok(mut info) => {
            populate_wake_status(&state, &mut info);
            (StatusCode::OK, Json(serde_json::to_value(info).unwrap()))
        }
        Err(error) => store_error_json(error),
    }
}

async fn user_ack_agent_dm(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
    Path(name): Path<String>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_json(error),
    };
    match state
        .store
        .ack_user_dm_for_agent_in_workspace(&workspace_id, &name)
    {
        Ok(max_id) => (StatusCode::OK, Json(json!({ "ok": true, "last_read_id": max_id }))),
        Err(error) => store_error_json(error),
    }
}

async fn user_rotate_agent_token(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
    Path(name): Path<String>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_json(error),
    };
    match state
        .store
        .rotate_agent_token_in_workspace(&workspace_id, &name)
    {
        Ok(mut info) => {
            populate_wake_status(&state, &mut info);
            (StatusCode::OK, Json(serde_json::to_value(info).unwrap()))
        }
        Err(error) => store_error_json(error),
    }
}

async fn user_delete_agent(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
    Path(name): Path<String>,
) -> Response {
    if !check_user_auth(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_status(error),
    };
    let removed_agent_id = state
        .store
        .get_agent_in_workspace(&workspace_id, &name)
        .ok()
        .map(|agent| agent.id);
    match state.store.delete_agent_in_workspace(&workspace_id, &name) {
        Ok(_) => {
            if let Some(agent_id) = removed_agent_id {
                state.wake_registry.remove_agent(&agent_id);
            }
            let _ = state.tx.send(0);
            StatusCode::OK.into_response()
        }
        Err(error) => store_error_status(error),
    }
}

async fn user_assign_agent_channel(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
    Path(name): Path<String>,
    Json(request): Json<AgentChannelReq>,
) -> Response {
    if !check_user_auth(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_status(error),
    };
    match state
        .store
        .assign_agent_channel_in_workspace(&workspace_id, &request.channel, &name)
    {
        Ok(maybe_event_id) => {
            if let Some(event_id) = maybe_event_id {
                let _ = state.tx.send(event_id);
                if let Some(channel_target) = normalize_channel(&request.channel) {
                    spawn_auto_wake_for_message(
                        state.clone(),
                        workspace_id,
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
    Query(ws_query): Query<WorkspaceQuery>,
    Path(name): Path<String>,
    Json(request): Json<SetAgentChannelsReq>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_json(error),
    };
    match state
        .store
        .set_agent_channels_in_workspace(&workspace_id, &name, &request.channels)
    {
        Ok(mut agent) => {
            populate_wake_status(&state, &mut agent);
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
    let workspace_id = match extract_workspace_id(&state, &headers, query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_status(error),
    };
    match state
        .store
        .remove_agent_channel_in_workspace(&workspace_id, &query.channel, &name)
    {
        Ok(maybe_event_id) => {
            if let Some(event_id) = maybe_event_id {
                let _ = state.tx.send(event_id);
                if let Some(channel_target) = normalize_channel(&query.channel) {
                    spawn_auto_wake_for_message(
                        state.clone(),
                        workspace_id,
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
    Query(ws_query): Query<WorkspaceQuery>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (StatusCode::UNAUTHORIZED, Json(Vec::<ChannelInfo>::new()));
    }
    let Ok(workspace_id) = extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) else {
        return (StatusCode::NOT_FOUND, Json(Vec::new()));
    };
    match state.store.list_channels_in_workspace(&workspace_id) {
        Ok(channels) => (StatusCode::OK, Json(channels)),
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, Json(Vec::new())),
    }
}

async fn user_create_channel(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
    Json(request): Json<CreateChannelReq>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_json(error),
    };
    let created = match state.store.create_channel_in_workspace(
        &workspace_id,
        &request.name,
        &request.description,
        request.color.as_deref(),
        request.topic.as_deref(),
        request.memo.as_deref(),
    ) {
        Ok(info) => info,
        Err(error) => return store_error_json(error),
    };
    if !request.system_prompt.trim().is_empty() {
        match state.store.update_channel_in_workspace(
            &workspace_id,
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
    Query(ws_query): Query<WorkspaceQuery>,
    Path(name): Path<String>,
    Json(request): Json<UpdateChannelReq>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_json(error),
    };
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
    let previous_channel_name = state
        .store
        .list_channels_in_workspace(&workspace_id)
        .unwrap_or_default()
        .into_iter()
        .find(|channel| {
            channel.name == name
                || channel.id == name
                || normalize_channel(&name).as_deref() == Some(channel.name.as_str())
        })
        .map(|channel| channel.name);
    match state.store.update_channel_full_in_workspace(
        &workspace_id,
        &name,
        ChannelUpdateFields {
            new_name: request.name.as_deref(),
            description: request.description.as_deref(),
            color: request.color.as_deref(),
            topic: request.topic.as_deref(),
            memo: request.memo.as_deref(),
            wake_mode: resolved_wake_mode,
            system_prompt: request.system_prompt.as_deref(),
            speakers: request.speakers.as_deref(),
            max_messages: request.max_messages,
            reset_message_limit: request.reset_message_limit,
            is_active: request.is_active,
        },
    ) {
        Ok(info) => {
            if let Some(old_name) = previous_channel_name {
                if old_name != info.name {
                    state.wake_registry.rename_pending_target(&old_name, &info.name);
                }
            }
            (StatusCode::OK, Json(serde_json::to_value(info).unwrap()))
        }
        Err(error) => store_error_json(error),
    }
}

async fn user_set_channel_member_active(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
    Path(channel_name): Path<String>,
    Json(request): Json<ChannelMemberActiveReq>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_json(error),
    };
    let resolved_mode = match request.mode.as_deref().map(str::trim).filter(|value| !value.is_empty()) {
        Some(mode_str) => mode_str,
        None => {
            if request.active.unwrap_or(true) {
                "active"
            }
            else {
                "muted"
            }
        }
    };
    match state.store.set_channel_member_alert_mode_in_workspace(
        &workspace_id,
        &channel_name,
        &request.agent,
        resolved_mode,
    ) {
        Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn user_upload_channel_avatar(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
    Path(name): Path<String>,
    body: Bytes,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_json(error),
    };
    let content_type = header_content_type(&headers).unwrap_or("image/png");
    match state
        .store
        .save_channel_avatar_in_workspace(&workspace_id, &name, content_type, &body)
    {
        Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn user_get_channel_avatar(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
    Path(name): Path<String>,
) -> Response {
    if !check_user_auth(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_status(error),
    };
    match state
        .store
        .get_channel_avatar_in_workspace(&workspace_id, &name)
    {
        Ok((mime_type, bytes)) => build_avatar_image_response(mime_type, bytes),
        Err(error) => store_error_status(error),
    }
}

async fn user_delete_channel_avatar(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
    Path(name): Path<String>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_json(error),
    };
    match state
        .store
        .delete_channel_avatar_in_workspace(&workspace_id, &name)
    {
        Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn user_set_channel_speakers(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
    Path(channel_name): Path<String>,
    Json(request): Json<ChannelSpeakersReq>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_json(error),
    };
    if let Some(ref speakers_list) = request.speakers {
        return match state.store.set_channel_speakers_in_workspace(
            &workspace_id,
            &channel_name,
            speakers_list,
        ) {
            Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
            Err(error) => store_error_json(error),
        };
    }
    if let Some(ref agent_name) = request.agent {
        return match state.store.set_channel_member_speaker_in_workspace(
            &workspace_id,
            &channel_name,
            agent_name,
            request.can_wake.unwrap_or(true),
        ) {
            Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
            Err(error) => store_error_json(error),
        };
    }
    (
        StatusCode::BAD_REQUEST,
        Json(json!({"error": "speakers or agent is required"})),
    )
}

async fn user_delete_channel(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
    Path(name): Path<String>,
) -> Response {
    if !check_user_auth(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_status(error),
    };
    match state.store.delete_channel_in_workspace(&workspace_id, &name) {
        Ok(_) => StatusCode::OK.into_response(),
        Err(error) => store_error_status(error),
    }
}

async fn user_add_channel_member(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
    Path(channel_name): Path<String>,
    Json(request): Json<ChannelMemberReq>,
) -> Response {
    if !check_user_auth(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_status(error),
    };
    match state
        .store
        .assign_agent_channel_in_workspace(&workspace_id, &channel_name, &request.agent)
    {
        Ok(maybe_event_id) => {
            if let Some(event_id) = maybe_event_id {
                let _ = state.tx.send(event_id);
                if let Some(channel_target) = normalize_channel(&channel_name) {
                    spawn_auto_wake_for_message(
                        state.clone(),
                        workspace_id,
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
    let workspace_id = match extract_workspace_id(&state, &headers, query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_status(error),
    };
    match state
        .store
        .remove_agent_channel_in_workspace(&workspace_id, &channel_name, &query.agent)
    {
        Ok(maybe_event_id) => {
            if let Some(event_id) = maybe_event_id {
                let _ = state.tx.send(event_id);
                if let Some(channel_target) = normalize_channel(&channel_name) {
                    spawn_auto_wake_for_message(
                        state.clone(),
                        workspace_id,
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

#[derive(Deserialize)]
struct ServerLogsQuery {
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    level: Option<String>,
}

async fn user_server_stats(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let state_clone = state.clone();
    let blocking_result = tokio::task::spawn_blocking(move || -> Value {
        let process_snapshot = state_clone.metrics.collect_process_metrics();
        let (total_requests, error_5xx_count, slow_request_count, avg_latency_ms, p95_latency_ms, recent_slow) =
            state_clone.metrics.latency_summary();
        let sse_clients = state_clone.metrics.active_sse_clients();
        let (wake_connected_agents, wake_wait_streams) =
            state_clone.wake_registry.active_connection_count();
        let segment_stats = state_clone.store.segment_memory_stats();
        let top_channels = state_clone
            .store
            .channel_storage_breakdown(&segment_stats)
            .unwrap_or_default();
        let (workspace_count, agent_count, channel_count) = state_clone
            .store
            .server_entity_counts()
            .unwrap_or((0, 0, 0));
        let (db_bytes, files_bytes, files_count, logs_bytes, logs_file_count, other_bytes) =
            state_clone
                .metrics
                .collect_disk_storage(state_clone.data_dir.as_deref());
        let channels_bytes = segment_stats.total_bytes;
        let total_bytes = db_bytes
            .saturating_add(channels_bytes)
            .saturating_add(files_bytes)
            .saturating_add(logs_bytes)
            .saturating_add(other_bytes);
        let log_summary = state_clone
            .data_dir
            .as_deref()
            .and_then(|dir| dir.to_str())
            .map(crate::logging::summarize_log_file);
        let (_is_service, service_kind) = crate::ops::detect_service_kind();

        json!({
            "version": env!("CARGO_PKG_VERSION"),
            "bind_addr": state_clone.bind_addr.clone().unwrap_or_default(),
            "data_dir": state_clone
                .data_dir
                .as_ref()
                .map(|dir| dir.display().to_string())
                .unwrap_or_default(),
            "service_kind": service_kind,
            "process": process_snapshot,
            "memory_cache": {
                "stream_count": segment_stats.stream_count,
                "segment_count": segment_stats.segment_count,
                "indexed_messages": segment_stats.indexed_messages,
                "tail_cached_messages": segment_stats.tail_cached_messages
            },
            "connections": {
                "sse_clients": sse_clients,
                "wake_connected_agents": wake_connected_agents,
                "wake_wait_streams": wake_wait_streams
            },
            "requests": {
                "total": total_requests,
                "error_5xx": error_5xx_count,
                "slow_count": slow_request_count,
                "avg_latency_ms": avg_latency_ms,
                "p95_latency_ms": p95_latency_ms,
                "recent_slow": recent_slow
            },
            "storage": {
                "total_bytes": total_bytes,
                "db_bytes": db_bytes,
                "channels_bytes": channels_bytes,
                "files_bytes": files_bytes,
                "files_count": files_count,
                "logs_bytes": logs_bytes,
                "logs_file_count": logs_file_count,
                "other_bytes": other_bytes,
                "top_channels": top_channels
            },
            "entities": {
                "workspaces": workspace_count,
                "agents": agent_count,
                "channels": channel_count
            },
            "logs": {
                "exists": log_summary.as_ref().map(|summary| summary.exists).unwrap_or(false),
                "size_bytes": log_summary.as_ref().map(|summary| summary.size_bytes).unwrap_or(0),
                "error_count": log_summary.as_ref().map(|summary| summary.error_count).unwrap_or(0),
                "warn_count": log_summary.as_ref().map(|summary| summary.warn_count).unwrap_or(0),
                "last_error_line": log_summary.as_ref().and_then(|summary| summary.last_error_line.clone())
            }
        })
    })
    .await;

    match blocking_result {
        Ok(stats_json) => (StatusCode::OK, Json(stats_json)),
        Err(join_error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": format!("server stats task failed: {}", join_error)})),
        ),
    }
}

async fn user_server_logs(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<ServerLogsQuery>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let data_dir_string = state
        .data_dir
        .as_ref()
        .and_then(|dir| dir.to_str())
        .unwrap_or("")
        .to_string();
    let max_lines = query.limit.unwrap_or(150).clamp(1, 500);
    let level_filter = query.level.clone();
    let blocking_result = tokio::task::spawn_blocking(move || -> Value {
        if data_dir_string.is_empty() {
            return json!({
                "path": "",
                "size_bytes": 0,
                "lines": []
            });
        }
        let (log_path, size_bytes, lines) = crate::logging::read_recent_log_lines(
            &data_dir_string,
            max_lines,
            level_filter.as_deref(),
        );
        json!({
            "path": log_path.display().to_string(),
            "size_bytes": size_bytes,
            "lines": lines
        })
    })
    .await;

    match blocking_result {
        Ok(logs_json) => (StatusCode::OK, Json(logs_json)),
        Err(join_error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": format!("server logs task failed: {}", join_error)})),
        ),
    }
}

async fn user_download_server_logs(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if !check_user_auth(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(data_dir_str) = state.data_dir.as_ref().and_then(|dir| dir.to_str()).map(str::to_string) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let blocking_result = tokio::task::spawn_blocking(move || -> Result<Vec<u8>, std::io::Error> {
        let log_path = crate::logging::server_log_path(&data_dir_str);
        fs::read(&log_path)
    })
    .await;

    match blocking_result {
        Ok(Ok(bytes)) => {
            let mut response = (StatusCode::OK, bytes).into_response();
            response.headers_mut().insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/plain; charset=utf-8"),
            );
            response.headers_mut().insert(
                header::CONTENT_DISPOSITION,
                HeaderValue::from_static("attachment; filename=\"legion.log\""),
            );
            response
        }
        Ok(Err(_)) => StatusCode::NOT_FOUND.into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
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
    let workspace_id = match extract_workspace_id(&state, &headers, query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_json(error),
    };
    let clamped_limit = query.limit.clamp(1, 500) as usize;
    let state_clone = state.clone();
    let blocking_result = tokio::task::spawn_blocking(move || -> Result<Value, StoreError> {
        if let Some(target_message_id) = query.id {
            let found_message = state_clone
                .store
                .get_message_by_id_in_workspace(&workspace_id, target_message_id)?;
            return match found_message {
                Some(message) => {
                    Ok(serde_json::to_value(vec![message]).unwrap_or_else(|_| json!([])))
                }
                None => {
                    Ok(serde_json::to_value(Vec::<MessageRecord>::new()).unwrap_or_else(|_| json!([])))
                }
            };
        }
        if let Some(search_query) = query.q.as_deref().map(str::trim).filter(|value| !value.is_empty()) {
            let search_scope = if query.inbox.unwrap_or(false) {
                UserMessageSearchScope::Inbox
            }
            else if let Some(agent_name) = query.agent.as_deref().map(str::trim).filter(|value| !value.is_empty()) {
                UserMessageSearchScope::AgentDm(agent_name)
            }
            else if let Some(channel_name) = query.channel.as_deref().map(str::trim).filter(|value| !value.is_empty()) {
                UserMessageSearchScope::Channel(channel_name)
            }
            else {
                UserMessageSearchScope::All
            };
            let messages = state_clone.store.search_user_messages_in_workspace(
                &workspace_id,
                search_scope,
                search_query,
                clamped_limit,
            )?;
            return Ok(serde_json::to_value(messages).unwrap_or_else(|_| json!([])));
        }
        if let Some(around_message_id) = query.around {
            let context_scope = if query.inbox.unwrap_or(false) {
                UserMessageSearchScope::Inbox
            }
            else if let Some(agent_name) = query.agent.as_deref().map(str::trim).filter(|value| !value.is_empty()) {
                UserMessageSearchScope::AgentDm(agent_name)
            }
            else if let Some(channel_name) = query.channel.as_deref().map(str::trim).filter(|value| !value.is_empty()) {
                UserMessageSearchScope::Channel(channel_name)
            }
            else {
                UserMessageSearchScope::All
            };
            let messages = state_clone.store.list_messages_around_id_in_workspace(
                &workspace_id,
                context_scope,
                around_message_id,
                clamped_limit,
            )?;
            return Ok(serde_json::to_value(messages).unwrap_or_else(|_| json!([])));
        }
        if query.inbox.unwrap_or(false) {
            let messages = state_clone
                .store
                .list_user_inbox_messages_in_workspace(&workspace_id, clamped_limit)?;
            return Ok(serde_json::to_value(messages).unwrap_or_else(|_| json!([])));
        }
        if let Some(agent_name) = query.agent.as_deref().map(str::trim).filter(|value| !value.is_empty()) {
            let messages = state_clone
                .store
                .list_dm_messages_for_agent_in_workspace(&workspace_id, agent_name, clamped_limit)?;
            return Ok(serde_json::to_value(messages).unwrap_or_else(|_| json!([])));
        }
        if let Some(channel_name) = query.channel.as_deref().map(str::trim).filter(|value| !value.is_empty()) {
            if query.after == 0 {
                let messages = state_clone
                    .store
                    .list_channel_messages_in_workspace(&workspace_id, channel_name, clamped_limit)?;
                return Ok(serde_json::to_value(messages).unwrap_or_else(|_| json!([])));
            }
        }
        let logs = state_clone
            .store
            .recent_logs_in_workspace(&workspace_id, clamped_limit as i64, query.after)?;
        Ok(serde_json::to_value(logs).unwrap_or_else(|_| json!([])))
    })
    .await;

    match blocking_result {
        Ok(Ok(messages_json)) => (StatusCode::OK, Json(messages_json)),
        Ok(Err(error)) => store_error_json(error),
        Err(join_error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": format!("list messages task failed: {}", join_error)})),
        ),
    }
}

async fn user_ack_inbox(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_json(error),
    };
    match state.store.ack_user_inbox_in_workspace(&workspace_id) {
        Ok(max_id) => (StatusCode::OK, Json(json!({ "ok": true, "last_read_id": max_id }))),
        Err(error) => store_error_json(error),
    }
}

fn format_export_local_time(created_at: &str) -> String {
    if let Ok(parsed) = DateTime::parse_from_rfc3339(created_at) {
        return parsed
            .with_timezone(&Local)
            .format("%Y-%m-%d %H:%M:%S")
            .to_string();
    }
    created_at.to_string()
}

fn escape_csv_field(raw_value: &str) -> String {
    let needs_quotes = raw_value.contains(',')
        || raw_value.contains('"')
        || raw_value.contains('\n')
        || raw_value.contains('\r');
    if !needs_quotes {
        return raw_value.to_string();
    }
    let escaped = raw_value.replace('"', "\"\"");
    format!("\"{}\"", escaped)
}

async fn user_export(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<ExportQuery>,
) -> Response {
    if !check_user_auth(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let workspace_id = match extract_workspace_id(&state, &headers, query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_status(error),
    };
    let format_kind = query
        .format
        .as_deref()
        .unwrap_or("md")
        .trim()
        .to_ascii_lowercase();
    let trimmed_scope = query
        .scope
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let (scope_label, messages_res) = if query.inbox.unwrap_or(false) {
        (
            "inbox".to_string(),
            state
                .store
                .list_user_inbox_messages_in_workspace(&workspace_id, 50_000),
        )
    }
    else if let Some(agent_name) = query.agent.as_deref().map(str::trim).filter(|v| !v.is_empty()) {
        (
            format!("dm_{}", agent_name),
            state
                .store
                .list_dm_messages_for_agent_in_workspace(&workspace_id, agent_name, 50_000),
        )
    }
    else if let Some(channel_name) = query
        .channel
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
    {
        (
            channel_name.trim_start_matches('#').to_string(),
            state
                .store
                .list_channel_messages_in_workspace(&workspace_id, channel_name, 50_000),
        )
    }
    else if let Some(scope_value) = trimmed_scope {
        if scope_value.eq_ignore_ascii_case("inbox") {
            (
                "inbox".to_string(),
                state
                    .store
                    .list_user_inbox_messages_in_workspace(&workspace_id, 50_000),
            )
        }
        else if let Some(agent_name) = scope_value
            .strip_prefix("dm:")
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            (
                format!("dm_{}", agent_name),
                state
                    .store
                    .list_dm_messages_for_agent_in_workspace(&workspace_id, agent_name, 50_000),
            )
        }
        else if scope_value.starts_with('#') {
            (
                scope_value.trim_start_matches('#').to_string(),
                state
                    .store
                    .list_channel_messages_in_workspace(&workspace_id, scope_value, 50_000),
            )
        }
        else {
            (
                "all".to_string(),
                state.store.list_all_messages_in_workspace(&workspace_id, 50_000),
            )
        }
    }
    else {
        (
            "all".to_string(),
            state.store.list_all_messages_in_workspace(&workspace_id, 50_000),
        )
    };

    let messages = match messages_res {
        Ok(list) => list,
        Err(error) => return store_error_status(error),
    };
    let workspace_title = state
        .store
        .get_workspace(&workspace_id)
        .map(|ws| ws.name)
        .unwrap_or_else(|_| "Legion".to_string());
    let exported_at = Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
    let safe_scope = ascii_fallback_filename(&scope_label);

    let (ext, mime, body_string) = match format_kind.as_str() {
        "json" => {
            let doc = json!({
                "exported_at": exported_at,
                "legion_name": workspace_title,
                "scope": scope_label,
                "count": messages.len(),
                "messages": messages,
            });
            (
                "json",
                "application/json; charset=utf-8",
                serde_json::to_string_pretty(&doc).unwrap_or_else(|_| "{}".to_string()),
            )
        }
        "txt" => {
            let mut lines = Vec::with_capacity(messages.len() + 2);
            lines.push(format!(
                "# {} - {} ({} messages, exported {})",
                workspace_title,
                scope_label,
                messages.len(),
                exported_at
            ));
            for msg in &messages {
                let ts = format_export_local_time(&msg.created_at);
                let mut line = format!(
                    "[{}] #{} {}>{}: {}",
                    ts, msg.id, msg.sender, msg.target, msg.payload
                );
                if !msg.files.is_empty() {
                    let tags: Vec<String> = msg
                        .files
                        .iter()
                        .map(|f| format!("[file:{}:{}]", f.id, f.name))
                        .collect();
                    line.push(' ');
                    line.push_str(&tags.join(" "));
                }
                lines.push(line);
            }
            ("txt", "text/plain; charset=utf-8", lines.join("\n"))
        }
        "csv" => {
            let mut lines = Vec::with_capacity(messages.len() + 1);
            lines.push("\u{FEFF}id,created_at,sender,target,payload,files".to_string());
            for message in &messages {
                let timestamp = format_export_local_time(&message.created_at);
                let files_text = message
                    .files
                    .iter()
                    .map(|file_record| file_record.name.as_str())
                    .collect::<Vec<&str>>()
                    .join("; ");
                let row_columns = [
                    escape_csv_field(&message.id.to_string()),
                    escape_csv_field(&timestamp),
                    escape_csv_field(&message.sender),
                    escape_csv_field(&message.target),
                    escape_csv_field(&message.payload),
                    escape_csv_field(&files_text),
                ];
                lines.push(row_columns.join(","));
            }
            ("csv", "text/csv; charset=utf-8", lines.join("\r\n"))
        }
        _ => {
            let mut lines = Vec::with_capacity(messages.len() * 3 + 4);
            lines.push(format!("# {} — {}", workspace_title, scope_label));
            lines.push(format!(
                "- Exported: {} | Messages: {}",
                exported_at,
                messages.len()
            ));
            lines.push(String::new());
            for msg in &messages {
                let ts = format_export_local_time(&msg.created_at);
                lines.push(format!(
                    "### #{} `{}` → `{}` ({})",
                    msg.id, msg.sender, msg.target, ts
                ));
                if !msg.payload.is_empty() {
                    lines.push(msg.payload.clone());
                }
                if !msg.files.is_empty() {
                    let file_list: Vec<String> = msg
                        .files
                        .iter()
                        .map(|f| format!("`{} ({})`", f.name, f.id))
                        .collect();
                    lines.push(format!("Files: {}", file_list.join(", ")));
                }
                lines.push(String::new());
            }
            ("md", "text/markdown; charset=utf-8", lines.join("\n"))
        }
    };

    let filename = format!("legion_{}.{}", safe_scope, ext);
    let mut response = (StatusCode::OK, body_string).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(mime),
    );
    if let Ok(disposition) = HeaderValue::from_str(&format!("attachment; filename=\"{}\"", filename)) {
        response
            .headers_mut()
            .insert(header::CONTENT_DISPOSITION, disposition);
    }
    response
}

fn resolve_provider_icon_candidates(slug: &str) -> (&'static str, Vec<String>) {
    match slug {
        "claude" | "claudecode" | "claude-code" => (
            "claude-color",
            vec!["claude-color.svg".to_string(), "claude.svg".to_string()],
        ),
        "anthropic" => ("anthropic", vec!["anthropic.svg".to_string()]),
        "gemini" | "geminicli" | "gemini-cli" => (
            "gemini-color",
            vec!["gemini-color.svg".to_string(), "gemini.svg".to_string()],
        ),
        "google" | "antigravity" => (
            "google-color",
            vec![
                "google-color.svg".to_string(),
                "gemini-color.svg".to_string(),
            ],
        ),
        "openai" | "codex" | "gpt" | "chatgpt" => {
            ("openai", vec!["openai.svg".to_string()])
        }
        "cursor" => ("cursor", vec!["cursor.svg".to_string()]),
        "deepseek" => (
            "deepseek-color",
            vec!["deepseek-color.svg".to_string(), "deepseek.svg".to_string()],
        ),
        "mistral" => (
            "mistral-color",
            vec!["mistral-color.svg".to_string(), "mistral.svg".to_string()],
        ),
        "meta" | "llama" => (
            "meta-color",
            vec!["meta-color.svg".to_string(), "meta.svg".to_string()],
        ),
        "qwen" => (
            "qwen-color",
            vec!["qwen-color.svg".to_string(), "qwen.svg".to_string()],
        ),
        "xai" | "grok" => ("grok", vec!["grok.svg".to_string()]),
        "github" | "copilot" | "githubcopilot" => {
            ("githubcopilot", vec!["githubcopilot.svg".to_string()])
        }
        _ => (
            "custom",
            vec![format!("{}-color.svg", slug), format!("{}.svg", slug)],
        ),
    }
}

const PROVIDER_ICON_MISS_TTL_SECS: u64 = 3600;
static PROVIDER_ICON_MISS_CACHE: OnceLock<Mutex<HashMap<String, Instant>>> = OnceLock::new();

fn lock_provider_icon_miss_cache(
) -> std::sync::MutexGuard<'static, HashMap<String, Instant>> {
    let cache = PROVIDER_ICON_MISS_CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    match cache.lock() {
        Ok(guard) => guard,
        Err(poisoned) => {
            eprintln!("[legion] WARNING: recovered poisoned mutex (broker.provider_icon_miss_cache)");
            poisoned.into_inner()
        }
    }
}

fn is_provider_icon_miss_cached(cache_name: &str) -> bool {
    let ttl = Duration::from_secs(PROVIDER_ICON_MISS_TTL_SECS);
    let mut cache_map = lock_provider_icon_miss_cache();
    if let Some(recorded_at) = cache_map.get(cache_name).copied() {
        if recorded_at.elapsed() < ttl {
            return true;
        }
        cache_map.remove(cache_name);
    }
    false
}

fn record_provider_icon_miss(cache_name: &str) {
    let ttl = Duration::from_secs(PROVIDER_ICON_MISS_TTL_SECS);
    let mut cache_map = lock_provider_icon_miss_cache();
    cache_map.retain(|_, recorded_at| recorded_at.elapsed() < ttl);
    cache_map.insert(cache_name.to_string(), Instant::now());
}

fn provider_icon_not_found_response() -> Response {
    let mut response = StatusCode::NOT_FOUND.into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=3600"),
    );
    response
}

async fn user_provider_icon(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(raw_slug): Path<String>,
) -> Response {
    if !check_user_auth(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let slug = raw_slug.trim().to_ascii_lowercase();
    if slug.is_empty()
        || slug.len() > 40
        || !slug
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
    {
        return StatusCode::BAD_REQUEST.into_response();
    }

    let (canonical, file_candidates) = resolve_provider_icon_candidates(&slug);
    let cache_name = if canonical == "custom" {
        format!("{}.svg", slug)
    }
    else {
        format!("{}.svg", canonical)
    };

    if let Some(icons_dir) = state.store.icons_dir() {
        let cached_path = icons_dir.join(&cache_name);
        if cached_path.is_file() {
            if let Ok(bytes) = fs::read(&cached_path) {
                let mut response = (StatusCode::OK, bytes).into_response();
                response.headers_mut().insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("image/svg+xml; charset=utf-8"),
                );
                response.headers_mut().insert(
                    header::CACHE_CONTROL,
                    HeaderValue::from_static("public, max-age=86400"),
                );
                return response;
            }
        }
    }

    if is_provider_icon_miss_cached(&cache_name) {
        return provider_icon_not_found_response();
    }

    let fetch_client = reqwest::Client::builder()
        .timeout(Duration::from_secs(4))
        .build()
        .unwrap_or_else(|_| state.http_client.clone());

    let cdn_bases = [
        "https://unpkg.com/@lobehub/icons-static-svg@latest/icons",
        "https://cdn.jsdelivr.net/npm/@lobehub/icons-static-svg@latest/icons",
    ];
    for candidate in &file_candidates {
        for base in &cdn_bases {
            let url = format!("{}/{}", base, candidate);
            if let Ok(resp) = fetch_client.get(&url).send().await {
                if resp.status().is_success() {
                    if let Ok(bytes) = resp.bytes().await {
                        if bytes.len() < 262_144 {
                            if let Ok(text) = std::str::from_utf8(&bytes) {
                                if text.contains("<svg") {
                                    if let Some(icons_dir) = state.store.icons_dir() {
                                        let _ = fs::create_dir_all(&icons_dir);
                                        let _ = fs::write(icons_dir.join(&cache_name), &bytes);
                                    }
                                    let mut response = (StatusCode::OK, bytes.to_vec()).into_response();
                                    response.headers_mut().insert(
                                        header::CONTENT_TYPE,
                                        HeaderValue::from_static("image/svg+xml; charset=utf-8"),
                                    );
                                    response.headers_mut().insert(
                                        header::CACHE_CONTROL,
                                        HeaderValue::from_static("public, max-age=86400"),
                                    );
                                    return response;
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    record_provider_icon_miss(&cache_name);
    provider_icon_not_found_response()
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
    let (legion_name, legion_description) = state.store.get_legion_info().unwrap_or_default();
    let user_profile = state.store.get_user_profile().ok();
    let inbox_unread_count = state.store.count_user_inbox_unread().unwrap_or(0);
    match state.store.get_user_name() {
        Ok(user_name) => (
            StatusCode::OK,
            Json(json!({
                "user_name": user_name,
                "user_title": user_profile.as_ref().map(|p| p.title.as_str()).unwrap_or(""),
                "user_description": user_profile.as_ref().map(|p| p.description.as_str()).unwrap_or(""),
                "user_has_avatar": user_profile.as_ref().map(|p| p.has_avatar).unwrap_or(false),
                "user_avatar_updated_at": user_profile.as_ref().map(|p| p.avatar_updated_at.as_str()).unwrap_or(""),
                "legion_name": legion_name,
                "legion_description": legion_description,
                "inbox_unread_count": inbox_unread_count,
                "password_from_env": password_from_env,
                "version": env!("CARGO_PKG_VERSION")
            })),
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
    if let Some(ref user_name) = request.user_name {
        if let Err(error) = state.store.set_user_name(user_name) {
            return store_error_json(error);
        }
    }
    if request.user_title.is_some() || request.user_description.is_some() {
        if let Err(error) = state.store.set_user_profile(
            request.user_title.as_deref(),
            request.user_description.as_deref(),
        ) {
            return store_error_json(error);
        }
    }
    if request.legion_name.is_some() || request.legion_description.is_some() {
        if let Err(error) = state.store.set_legion_info(
            request.legion_name.as_deref(),
            request.legion_description.as_deref(),
        ) {
            return store_error_json(error);
        }
    }
    let user_name = match state.store.get_user_name() {
        Ok(name) => name,
        Err(error) => return store_error_json(error),
    };
    let user_profile = state.store.get_user_profile().ok();
    let (legion_name, legion_description) = state.store.get_legion_info().unwrap_or_default();
    (
        StatusCode::OK,
        Json(json!({
            "user_name": user_name,
            "user_title": user_profile.as_ref().map(|p| p.title.as_str()).unwrap_or(""),
            "user_description": user_profile.as_ref().map(|p| p.description.as_str()).unwrap_or(""),
            "user_has_avatar": user_profile.as_ref().map(|p| p.has_avatar).unwrap_or(false),
            "user_avatar_updated_at": user_profile.as_ref().map(|p| p.avatar_updated_at.as_str()).unwrap_or(""),
            "legion_name": legion_name,
            "legion_description": legion_description
        })),
    )
}

async fn user_upload_user_avatar(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let content_type = header_content_type(&headers).unwrap_or("image/png");
    match state.store.save_user_avatar(content_type, &body) {
        Ok(profile) => (StatusCode::OK, Json(serde_json::to_value(profile).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn user_get_user_avatar(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if !check_user_auth(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match state.store.get_user_avatar() {
        Ok((mime_type, bytes)) => build_avatar_image_response(mime_type, bytes),
        Err(error) => store_error_status(error),
    }
}

async fn user_delete_user_avatar(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    match state.store.delete_user_avatar() {
        Ok(profile) => (StatusCode::OK, Json(serde_json::to_value(profile).unwrap())),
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
    Query(ws_query): Query<WorkspaceQuery>,
    Json(request): Json<UserPubReq>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_json(error),
    };
    let state_clone = state.clone();
    let workspace_id_clone = workspace_id.clone();
    let blocking_result = tokio::task::spawn_blocking(
        move || -> Result<(String, MessageRecord), StoreError> {
            let resolved_sender = request
                .sender
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| {
                    state_clone
                        .store
                        .get_user_name()
                        .unwrap_or_else(|_| "human".to_string())
                });
            let options = MessageSendOptions {
                file_ids: &request.file_ids,
                reply_to: request.reply_to,
                call_targets: &request.call_targets,
                call_all: request.call_all,
                no_reply: request.no_reply,
            };
            let message = state_clone.store.insert_message_in_workspace(
                &workspace_id_clone,
                &resolved_sender,
                &request.target,
                &request.payload,
                &options,
            )?;
            Ok((resolved_sender, message))
        },
    )
    .await;

    match blocking_result {
        Ok(Ok((resolved_sender, message))) => {
            let _ = state.tx.send(message.id);
            spawn_auto_wake_for_message_with_options(
                state.clone(),
                workspace_id,
                message.target.clone(),
                resolved_sender,
                message.id,
                message.call_targets.clone(),
                message.call_all,
                message.no_reply,
            );
            (StatusCode::OK, Json(json!({"id": message.id})))
        }
        Ok(Err(error)) => store_error_json(error),
        Err(join_error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": format!("send message task failed: {}", join_error)})),
        ),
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
    match state.store.create_file_in_workspace(
        &agent.workspace_id,
        &agent.name,
        target_channel,
        filename,
        content_type,
        &body,
    ) {
        Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
        Err(error) => store_error_json(error),
    }
}

fn is_agent_allowed_for_file(store: &Store, agent: &AgentInfo, file_info: &FileInfo) -> bool {
    if !store.is_file_in_workspace(&file_info.id, &agent.workspace_id) {
        return false;
    }
    if agent.scope == "workspace" {
        return true;
    }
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

async fn api_begin_chunked_upload(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<BeginChunkedUploadReq>,
) -> impl IntoResponse {
    let Some(agent) = resolve_agent(&state, &headers, None) else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "INVALID_TOKEN"})),
        );
    };
    let filename = request.filename.as_deref().unwrap_or("file.bin");
    let target_channel = request
        .channel
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .or_else(|| agent.channels.first().map(String::as_str))
        .unwrap_or("*");
    let content_type = request
        .content_type
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    match state.store.begin_chunked_upload_in_workspace(
        &agent.workspace_id,
        &agent.name,
        target_channel,
        filename,
        content_type,
        request.total_size,
    ) {
        Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn api_upload_chunk(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((upload_id, chunk_index)): Path<(String, u32)>,
    body: Bytes,
) -> impl IntoResponse {
    let Some(agent) = resolve_agent(&state, &headers, None) else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "INVALID_TOKEN"})),
        );
    };
    match state.store.append_chunked_upload_part(
        &upload_id,
        &agent.workspace_id,
        &agent.name,
        chunk_index,
        &body,
    ) {
        Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn api_complete_chunked_upload(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(upload_id): Path<String>,
) -> impl IntoResponse {
    let Some(agent) = resolve_agent(&state, &headers, None) else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "INVALID_TOKEN"})),
        );
    };
    match state
        .store
        .finish_chunked_upload(&upload_id, &agent.workspace_id, &agent.name)
    {
        Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn api_abort_chunked_upload(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(upload_id): Path<String>,
) -> Response {
    let Some(agent) = resolve_agent(&state, &headers, None) else {
        return (StatusCode::UNAUTHORIZED, "INVALID_TOKEN").into_response();
    };
    match state
        .store
        .abort_chunked_upload(&upload_id, &agent.workspace_id, &agent.name)
    {
        Ok(_) => StatusCode::OK.into_response(),
        Err(error) => store_error_status(error),
    }
}

async fn api_get_file(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let Some(agent) = resolve_agent(&state, &headers, None) else {
        return (StatusCode::UNAUTHORIZED, "INVALID_TOKEN").into_response();
    };
    match state.store.open_file_stream(&id) {
        Ok((info, payload_reader)) => {
            if !is_agent_allowed_for_file(&state.store, &agent, &info) {
                return (StatusCode::FORBIDDEN, "FORBIDDEN").into_response();
            }
            build_streaming_file_response(info, payload_reader)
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
    let Ok(workspace_id) = extract_workspace_id(&state, &headers, query.workspace_id.as_deref()) else {
        return (StatusCode::NOT_FOUND, Json(Vec::new()));
    };
    match state
        .store
        .list_files_in_workspace(&workspace_id, query.channel.as_deref())
    {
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
    let workspace_id = match extract_workspace_id(&state, &headers, query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_json(error),
    };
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
    match state.store.create_file_in_workspace(
        &workspace_id,
        &uploader,
        target_channel,
        filename,
        content_type,
        &body,
    ) {
        Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn user_begin_chunked_upload(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
    Json(request): Json<BeginChunkedUploadReq>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let preferred_ws = request
        .workspace_id
        .as_deref()
        .or(ws_query.workspace_id.as_deref());
    let workspace_id = match extract_workspace_id(&state, &headers, preferred_ws) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_json(error),
    };
    let uploader = state
        .store
        .get_user_name()
        .unwrap_or_else(|_| "human".to_string());
    let filename = request.filename.as_deref().unwrap_or("file.bin");
    let target_channel = request
        .channel
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("#general");
    let content_type = request
        .content_type
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    match state.store.begin_chunked_upload_in_workspace(
        &workspace_id,
        &uploader,
        target_channel,
        filename,
        content_type,
        request.total_size,
    ) {
        Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn user_upload_chunk(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
    Path((upload_id, chunk_index)): Path<(String, u32)>,
    body: Bytes,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_json(error),
    };
    let uploader = state
        .store
        .get_user_name()
        .unwrap_or_else(|_| "human".to_string());
    match state.store.append_chunked_upload_part(
        &upload_id,
        &workspace_id,
        &uploader,
        chunk_index,
        &body,
    ) {
        Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn user_complete_chunked_upload(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
    Path(upload_id): Path<String>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_json(error),
    };
    let uploader = state
        .store
        .get_user_name()
        .unwrap_or_else(|_| "human".to_string());
    match state
        .store
        .finish_chunked_upload(&upload_id, &workspace_id, &uploader)
    {
        Ok(info) => (StatusCode::OK, Json(serde_json::to_value(info).unwrap())),
        Err(error) => store_error_json(error),
    }
}

async fn user_abort_chunked_upload(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(ws_query): Query<WorkspaceQuery>,
    Path(upload_id): Path<String>,
) -> Response {
    if !check_user_auth(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let workspace_id = match extract_workspace_id(&state, &headers, ws_query.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_status(error),
    };
    let uploader = state
        .store
        .get_user_name()
        .unwrap_or_else(|_| "human".to_string());
    match state
        .store
        .abort_chunked_upload(&upload_id, &workspace_id, &uploader)
    {
        Ok(_) => StatusCode::OK.into_response(),
        Err(error) => store_error_status(error),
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
    match state.store.open_file_stream(&id) {
        Ok((info, payload_reader)) => build_streaming_file_response(info, payload_reader),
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

struct ChannelByteStream {
    receiver: tokio::sync::mpsc::Receiver<Result<Bytes, std::io::Error>>,
}

impl futures_core::Stream for ChannelByteStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.receiver.poll_recv(context)
    }
}

fn attach_file_headers(response: &mut Response, info: &FileInfo) {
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

    let response_headers = response.headers_mut();
    response_headers.insert(header::CONTENT_TYPE, content_type_header);
    response_headers.insert(header::CONTENT_DISPOSITION, disposition_header);
    if info.size_bytes >= 0 {
        if let Ok(len_header) = HeaderValue::from_str(&info.size_bytes.to_string()) {
            response_headers.insert(header::CONTENT_LENGTH, len_header);
        }
    }
    response_headers.insert(
        header::HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    response_headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, max-age=3600"),
    );
}

fn build_streaming_file_response(info: FileInfo, mut payload_reader: FilePayloadReader) -> Response {
    match &mut payload_reader {
        FilePayloadReader::Buffered(slot) => {
            let bytes = slot.take().unwrap_or_default();
            let mut response = (StatusCode::OK, bytes).into_response();
            attach_file_headers(&mut response, &info);
            response
        }
        FilePayloadReader::EncryptedChunks { .. } => {
            let (sender, receiver) = tokio::sync::mpsc::channel(2);
            tokio::task::spawn_blocking(move || {
                loop {
                    match payload_reader.read_next_chunk() {
                        Ok(Some(chunk)) => {
                            if sender.blocking_send(Ok(Bytes::from(chunk))).is_err() {
                                break;
                            }
                        }
                        Ok(None) => {
                            break;
                        }
                        Err(error) => {
                            let io_error = std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                error.to_string(),
                            );
                            let _ = sender.blocking_send(Err(io_error));
                            break;
                        }
                    }
                }
            });
            let stream = ChannelByteStream { receiver };
            let mut response = Response::new(Body::from_stream(stream));
            *response.status_mut() = StatusCode::OK;
            attach_file_headers(&mut response, &info);
            response
        }
    }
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
    let workspace_id = match extract_workspace_id(&state, &headers, request.workspace_id.as_deref()) {
        Ok(ws_id) => ws_id,
        Err(error) => return store_error_json(error),
    };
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
        &workspace_id,
        reason,
        request.channel.as_deref(),
        request.agent.as_deref(),
        None,
        &user_name,
        None,
        request.message.as_deref(),
        false,
        None,
        None,
        false,
    )
    .await;
    (StatusCode::OK, Json(serde_json::to_value(report).unwrap()))
}

#[derive(Serialize)]
struct PluginEntryDto {
    id: String,
    name: String,
    version: String,
    description: String,
    author: String,
    entry: String,
    dir_name: String,
    enabled: bool,
    has_manifest: bool,
    error: Option<String>,
}

#[derive(Deserialize)]
struct TogglePluginReq {
    enabled: bool,
}

fn resolve_plugins_dir(state: &AppState) -> PathBuf {
    let base_dir = state
        .data_dir
        .clone()
        .unwrap_or_else(|| PathBuf::from("data"));
    base_dir.join("plugins")
}

async fn user_list_plugins(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let plugins_dir = resolve_plugins_dir(&state);
    if !plugins_dir.exists() {
        let _ = fs::create_dir_all(&plugins_dir);
    }
    let enabled_map = match state.store.get_plugin_enabled_map() {
        Ok(map) => map,
        Err(error) => return store_error_json(error),
    };

    let mut plugins: Vec<PluginEntryDto> = Vec::new();
    if let Ok(entries) = fs::read_dir(&plugins_dir) {
        let mut dir_entries: Vec<fs::DirEntry> = entries.flatten().collect();
        dir_entries.sort_by_key(|entry| entry.file_name());
        for entry in dir_entries {
            let entry_path = entry.path();
            if !entry_path.is_dir() {
                continue;
            }
            let dir_name = entry.file_name().to_string_lossy().to_string();
            if dir_name.starts_with('.') {
                continue;
            }
            let manifest_path = entry_path.join("plugin.json");
            let mut plugin_id = dir_name.clone();
            let mut plugin_name = dir_name.clone();
            let mut version = String::new();
            let mut description = String::new();
            let mut author = String::new();
            let mut entry_file = String::new();
            let mut has_manifest = false;
            let mut manifest_error: Option<String> = None;

            if manifest_path.is_file() {
                has_manifest = true;
                match fs::read_to_string(&manifest_path) {
                    Ok(raw_manifest) => match serde_json::from_str::<Value>(&raw_manifest) {
                        Ok(manifest_json) => {
                            if let Some(id_val) = manifest_json.get("id").and_then(|v| v.as_str()) {
                                let trimmed_id = id_val.trim();
                                if !trimmed_id.is_empty() {
                                    plugin_id = trimmed_id.to_string();
                                }
                            }
                            if let Some(name_val) = manifest_json.get("name").and_then(|v| v.as_str()) {
                                let trimmed_name = name_val.trim();
                                if !trimmed_name.is_empty() {
                                    plugin_name = trimmed_name.to_string();
                                }
                            }
                            version = manifest_json
                                .get("version")
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .trim()
                                .to_string();
                            description = manifest_json
                                .get("description")
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .trim()
                                .to_string();
                            author = manifest_json
                                .get("author")
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .trim()
                                .to_string();
                            entry_file = manifest_json
                                .get("entry")
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .trim()
                                .to_string();
                        }
                        Err(parse_error) => {
                            manifest_error = Some(format!("invalid plugin.json: {}", parse_error));
                        }
                    },
                    Err(io_error) => {
                        manifest_error = Some(format!("cannot read plugin.json: {}", io_error));
                    }
                }
            }
            let is_enabled = enabled_map.get(&plugin_id).copied().unwrap_or(true);
            plugins.push(PluginEntryDto {
                id: plugin_id,
                name: plugin_name,
                version,
                description,
                author,
                entry: entry_file,
                dir_name,
                enabled: is_enabled,
                has_manifest,
                error: manifest_error,
            });
        }
    }

    (
        StatusCode::OK,
        Json(json!({
            "plugins_dir": plugins_dir.to_string_lossy().to_string(),
            "plugins": plugins,
        })),
    )
}

async fn user_toggle_plugin(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(plugin_id): Path<String>,
    Json(request): Json<TogglePluginReq>,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    match state.store.set_plugin_enabled(&plugin_id, request.enabled) {
        Ok(()) => (
            StatusCode::OK,
            Json(json!({
                "id": plugin_id.trim(),
                "enabled": request.enabled,
            })),
        ),
        Err(error) => store_error_json(error),
    }
}

async fn user_check_update(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    let update_info = crate::ops::check_latest_release(env!("CARGO_PKG_VERSION")).await;
    let is_updating = state.update_in_progress.load(Ordering::SeqCst);
    let mut payload_value = serde_json::to_value(update_info).unwrap_or_else(|_| json!({}));
    if let Some(object_map) = payload_value.as_object_mut() {
        object_map.insert("updating".to_string(), json!(is_updating));
    }
    (StatusCode::OK, Json(payload_value))
}

async fn user_apply_update(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !check_user_auth(&state, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "UNAUTHORIZED"})),
        );
    }
    if state
        .update_in_progress
        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        .is_err()
    {
        return (
            StatusCode::CONFLICT,
            Json(json!({"error": "UPDATE_ALREADY_IN_PROGRESS"})),
        );
    }

    let check_info = crate::ops::check_latest_release(env!("CARGO_PKG_VERSION")).await;
    if !check_info.can_auto_update {
        state.update_in_progress.store(false, Ordering::SeqCst);
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "AUTO_UPDATE_NOT_WRITABLE"})),
        );
    }

    let launch_result = crate::ops::spawn_detached_self_update(
        state.data_dir.as_deref(),
        state.bind_addr.as_deref(),
        state.key_file.as_deref(),
    );
    match launch_result {
        Ok(()) => (
            StatusCode::ACCEPTED,
            Json(json!({
                "status": "updating",
                "current_version": check_info.current_version,
                "latest_version": check_info.latest_version,
                "auto_restart_supported": check_info.auto_restart_supported,
                "service_kind": check_info.service_kind,
            })),
        ),
        Err(error_message) => {
            state.update_in_progress.store(false, Ordering::SeqCst);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": error_message})),
            )
        }
    }
}

fn effective_wake_mode(mode: &str, auto_wake_fallback: bool) -> &str {
    let trimmed = mode.trim();
    if trimmed.is_empty() {
        if auto_wake_fallback {
            "all"
        }
        else {
            "off"
        }
    }
    else {
        trimmed
    }
}

fn wake_mode_allows_agent(agent_mode: &str, sender_is_user: bool) -> bool {
    match agent_mode {
        "all" | "speakers" => true,
        "user_only" => sender_is_user,
        _ => false,
    }
}

fn wake_mode_allows_channel(
    channel: &ChannelInfo,
    sender_label: &str,
    sender_is_user: bool,
    has_call_targets: bool,
    explicit_call_all: bool,
) -> bool {
    if !channel.is_active || channel.limit_reached {
        return false;
    }
    match effective_wake_mode(&channel.wake_mode, channel.auto_wake) {
        "all" => true,
        "user_only" => sender_is_user,
        "speakers" => sender_is_user || channel.speakers.iter().any(|s| s == sender_label),
        "call_only" => explicit_call_all || has_call_targets,
        _ => false,
    }
}

fn spawn_auto_wake_for_message(
    state: Arc<AppState>,
    workspace_id: String,
    raw_target: String,
    sender: String,
    message_id: i64,
) {
    spawn_auto_wake_for_message_with_options(
        state,
        workspace_id,
        raw_target,
        sender,
        message_id,
        Vec::new(),
        false,
        false,
    );
}

#[allow(clippy::too_many_arguments)]
fn spawn_auto_wake_for_message_with_options(
    state: Arc<AppState>,
    workspace_id: String,
    raw_target: String,
    sender: String,
    message_id: i64,
    call_targets: Vec<String>,
    call_all: bool,
    no_reply: bool,
) {
    if no_reply {
        return;
    }
    let target = if raw_target.starts_with('#') {
        normalize_channel(&raw_target).unwrap_or(raw_target)
    }
    else {
        raw_target
    };

    if target.starts_with('#') && state.store.is_channel_limit_reached_in_workspace(&workspace_id, &target) {
        return;
    }

    let agents = state
        .store
        .list_agents_in_workspace(&workspace_id)
        .unwrap_or_default();
    let channels = state
        .store
        .list_channels_in_workspace(&workspace_id)
        .unwrap_or_default();
    if target.starts_with('#') {
        if let Some(target_channel) = channels.iter().find(|channel| channel.name == target) {
            if !target_channel.is_active {
                return;
            }
            if effective_wake_mode(&target_channel.wake_mode, target_channel.auto_wake) == "call_only"
                && !call_all
                && call_targets.is_empty()
            {
                return;
            }
        }
    }
    let any_agent_auto_wake = agents.iter().any(|agent| {
        agent.is_active && effective_wake_mode(&agent.wake_mode, agent.auto_wake) != "off"
    });
    let any_channel_auto_wake = channels.iter().any(|channel| {
        channel.is_active
            && !channel.limit_reached
            && effective_wake_mode(&channel.wake_mode, channel.auto_wake) != "off"
    });
    if !any_agent_auto_wake && !any_channel_auto_wake {
        return;
    }

    let user_name = state
        .store
        .get_user_name()
        .unwrap_or_else(|_| "human".to_string());
    let priority: u8 = if sender == user_name {
        2
    }
    else if (target.starts_with('#')
        && channels
            .iter()
            .find(|c| c.name == target)
            .map_or(false, |c| c.speakers.iter().any(|s| s == &sender)))
        || (target == "*"
            && channels
                .iter()
                .any(|c| c.speakers.iter().any(|s| s == &sender)))
    {
        1
    }
    else {
        0
    };

    let channel_id = if target.starts_with('#') {
        channels
            .iter()
            .find(|channel| channel.name == target)
            .map(|channel| channel.id.clone())
    }
    else {
        None
    };
    let debounce_key = match channel_id {
        Some(ref id_value) => format!("auto:ch:{}", id_value),
        None => format!("auto:ws:{}:{}", workspace_id, target),
    };
    let debounce_token = state.wake_registry.bump_debounce_with_call(
        &debounce_key,
        &sender,
        Some(message_id),
        priority,
        &call_targets,
        call_all,
    );
    let debounce_ms = state.auto_wake_debounce_ms;

    tokio::spawn(async move {
        if debounce_ms > 0 {
            tokio::time::sleep(Duration::from_millis(debounce_ms)).await;
        }
        let Some(outcome) = state
            .wake_registry
            .take_debounce_outcome_if_latest(&debounce_key, debounce_token)
        else {
            return;
        };
        let resolved_target = match channel_id {
            Some(ref id_value) => {
                let latest_channel = state
                    .store
                    .list_channels_in_workspace(&workspace_id)
                    .unwrap_or_default()
                    .into_iter()
                    .find(|channel| channel.id == *id_value);
                match latest_channel {
                    Some(channel) => channel.name,
                    None => return,
                }
            }
            None => target,
        };
        if resolved_target.starts_with('#') {
            let call_filter = if !outcome.call_all_or_unfiltered && !outcome.call_targets.is_empty() {
                Some(&outcome.call_targets)
            }
            else {
                None
            };
            let explicit_targets = if outcome.call_targets.is_empty() {
                None
            }
            else {
                Some(&outcome.call_targets)
            };
            let _ = dispatch_wake(
                &state,
                &workspace_id,
                "auto_message",
                Some(&resolved_target),
                None,
                Some(outcome.sender.as_str()),
                &outcome.sender,
                outcome.message_id,
                None,
                true,
                call_filter,
                explicit_targets,
                outcome.explicit_call_all,
            )
            .await;
        }
        else if resolved_target == "*" {
            let _ = dispatch_wake(
                &state,
                &workspace_id,
                "auto_message",
                None,
                None,
                Some(outcome.sender.as_str()),
                &outcome.sender,
                outcome.message_id,
                None,
                true,
                None,
                None,
                outcome.explicit_call_all,
            )
            .await;
        }
        else {
            let _ = dispatch_wake(
                &state,
                &workspace_id,
                "auto_message",
                None,
                Some(&resolved_target),
                Some(outcome.sender.as_str()),
                &outcome.sender,
                outcome.message_id,
                None,
                true,
                None,
                None,
                outcome.explicit_call_all,
            )
            .await;
        }
    });
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_wake(
    state: &AppState,
    workspace_id: &str,
    reason: &str,
    channel_filter: Option<&str>,
    agent_filter: Option<&str>,
    exclude_sender: Option<&str>,
    sender_label: &str,
    message_id: Option<i64>,
    note: Option<&str>,
    only_auto_wake: bool,
    call_targets_filter: Option<&HashSet<String>>,
    explicit_call_targets: Option<&HashSet<String>>,
    explicit_call_all: bool,
) -> WakeReport {
    let _ = state.tx.send(0);

    let agents = state
        .store
        .list_agents_in_workspace(workspace_id)
        .unwrap_or_default();
    let channels = state
        .store
        .list_channels_in_workspace(workspace_id)
        .unwrap_or_default();
    let user_name = state
        .store
        .get_user_name()
        .unwrap_or_else(|_| "human".to_string());
    let sender_is_user = sender_label == user_name;
    let channel_map: HashMap<String, ChannelInfo> = channels
        .into_iter()
        .map(|channel| (channel.name.clone(), channel))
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
    let has_call_targets = call_targets_filter.map_or(false, |targets| !targets.is_empty());

    let mut targets: Vec<AgentInfo> = Vec::new();
    let mut seen_names = HashSet::new();
    for agent in agents {
        if let Some(excluded) = exclude_sender {
            if agent.name == excluded {
                continue;
            }
        }
        if !agent.is_active && (only_auto_wake || (trimmed_agent_filter.is_none() && reason != "test")) {
            continue;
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
            if channel_map
                .get(expected_channel)
                .map_or(false, |channel| channel.inactive_members.iter().any(|name| name == &agent.name))
            {
                continue;
            }
            let is_mention_only = channel_map
                .get(expected_channel)
                .map_or(false, |channel| {
                    channel.mention_only_members.iter().any(|name| name == &agent.name)
                });
            if only_auto_wake && is_mention_only {
                let directly_mentioned = explicit_call_targets
                    .map_or(false, |targets| targets.contains(&agent.name));
                if !directly_mentioned {
                    continue;
                }
            }
            if only_auto_wake {
                if let Some(allowed_targets) = call_targets_filter {
                    if !allowed_targets.contains(&agent.name) {
                        continue;
                    }
                }
            }
        }
        else if agent.channels.is_empty() && reason != "test" {
            continue;
        }

        if only_auto_wake {
            let agent_mode = effective_wake_mode(&agent.wake_mode, agent.auto_wake);
            let allowed = match normalized_channel {
                // Bug #43: #channel auto-wake strictly follows ONLY the channel's policy, never agent.wake_mode.
                Some(ref expected_channel) => channel_map
                    .get(expected_channel)
                    .map_or(false, |channel| {
                        wake_mode_allows_channel(
                            channel,
                            sender_label,
                            sender_is_user,
                            has_call_targets,
                            explicit_call_all,
                        )
                    }),
                // 1:1 DM follows the target agent's wake_mode.
                None if trimmed_agent_filter.is_some() => {
                    wake_mode_allows_agent(agent_mode, sender_is_user)
                }
                // '*' broadcast wakes if allowed by agent OR any joined active channel.
                None => {
                    wake_mode_allows_agent(agent_mode, sender_is_user)
                        || agent.channels.iter().any(|ch_name| {
                            channel_map.get(ch_name).map_or(false, |channel| {
                                let member_muted = channel
                                    .inactive_members
                                    .iter()
                                    .any(|name| name == &agent.name)
                                    || channel
                                        .mention_only_members
                                        .iter()
                                        .any(|name| name == &agent.name);
                                !member_muted
                                    && wake_mode_allows_channel(
                                        channel,
                                        sender_label,
                                        sender_is_user,
                                        has_call_targets,
                                        explicit_call_all,
                                    )
                            })
                        })
                }
            };
            if !allowed {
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
                .count_unread_for_channel_in_workspace(workspace_id, &agent.name, expected_channel)
                .unwrap_or(0),
            _ => state
                .store
                .count_unread_for_agent_in_workspace(workspace_id, &agent.name)
                .unwrap_or(0),
        };
        if only_auto_wake && unread_count == 0 {
            continue;
        }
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
                    let safe_url = crate::logging::sanitize_uri(&webhook_url);
                    let status = response.status();
                    crate::logging::log_warn(
                        "webhook",
                        &format!("wake webhook failed: {} -> HTTP {}", safe_url, status),
                    );
                    webhook_errors.push(format!("{} -> HTTP {}", webhook_url, status));
                }
            }
            Err(error) => {
                let safe_url = crate::logging::sanitize_uri(&webhook_url);
                crate::logging::log_warn(
                    "webhook",
                    &format!("wake webhook error: {} -> {}", safe_url, error),
                );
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
) -> Response {
    let Some(agent) = resolve_agent(&state, &headers, query.token.as_deref()) else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "INVALID_TOKEN"})),
        )
            .into_response();
    };

    let rpc_id = body.get("id").cloned().unwrap_or(Value::Null);
    let method = body.get("method").and_then(|value| value.as_str()).unwrap_or("");
    let session_id = headers
        .get("mcp-session-id")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string());

    let result = match method {
        "initialize" => {
            let requested_protocol = body
                .get("params")
                .and_then(|params| params.get("protocolVersion"))
                .and_then(|value| value.as_str())
                .unwrap_or("");
            let negotiated_protocol = match requested_protocol {
                "2025-06-18" => "2025-06-18",
                "2025-03-26" => "2025-03-26",
                "2024-11-05" => "2024-11-05",
                _ => "2025-03-26",
            };
            json!({
                "protocolVersion": negotiated_protocol,
                "capabilities": { "tools": { "listChanged": true } },
                "instructions": "Remote HTTP MCP supports Streamable HTTP (POST/GET/DELETE /mcp). Sender/target/call/reply metadata is sent automatically, so never prepend [Role] or [A -> B] brackets. Use reply_to or >#id, call or @name/@all, and [no-reply] when needed. send(file_ids:[...]) attaches pre-uploaded files and send(files:[{name,text|base64,mime?}]) uploads inline files. When generating images/video/audio in a web AI UI without binary access, append [LEGION_ASSET to=\"#channel\" name=\"asset\" msg=\"caption\"] in your response so the browser extension auto-uploads the generated media.",
                "serverInfo": { "name": "legion", "version": env!("CARGO_PKG_VERSION") }
            })
        }
        "ping" => json!({}),
        method_name if method_name.starts_with("notifications/") => {
            return StatusCode::ACCEPTED.into_response();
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
            let mut error_response = (
                StatusCode::OK,
                Json(json!({
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "error": { "code": -32601, "message": "Method not found" }
                })),
            )
                .into_response();
            if let Ok(header_value) = HeaderValue::from_str(&session_id) {
                error_response.headers_mut().insert("mcp-session-id", header_value);
            }
            return error_response;
        }
    };

    let mut response = (
        StatusCode::OK,
        Json(json!({ "jsonrpc": "2.0", "id": rpc_id, "result": result })),
    )
        .into_response();
    if let Ok(header_value) = HeaderValue::from_str(&session_id) {
        response.headers_mut().insert("mcp-session-id", header_value);
    }
    response
}

async fn api_mcp_sse(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<TokenQuery>,
) -> Response {
    let Some(agent) = resolve_agent(&state, &headers, query.token.as_deref()) else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "INVALID_TOKEN"})),
        )
            .into_response();
    };
    let session_id = headers
        .get("mcp-session-id")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string());

    let (sender, receiver) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(32);
    let mut wake_receiver = state.wake_tx.subscribe();
    let target_agent_id = agent.id.clone();
    let target_agent_name = agent.name.clone();

    tokio::spawn(async move {
        let initial_comment = Bytes::from_static(b": connected\n\n");
        if sender.send(Ok(initial_comment)).await.is_err() {
            return;
        }
        let mut keepalive_interval = tokio::time::interval(Duration::from_secs(20));
        keepalive_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = keepalive_interval.tick() => {
                    if sender.send(Ok(Bytes::from_static(b": ping\n\n"))).await.is_err() {
                        break;
                    }
                }
                wake_result = wake_receiver.recv() => {
                    match wake_result {
                        Ok(wake_event) => {
                            if wake_event.agent != target_agent_id && wake_event.agent != target_agent_name {
                                continue;
                            }
                            let notification = json!({
                                "jsonrpc": "2.0",
                                "method": "notifications/message",
                                "params": {
                                    "level": "info",
                                    "logger": "legion",
                                    "data": wake_event
                                }
                            });
                            let frame = format!("event: message\ndata: {}\n\n", notification);
                            if sender.send(Ok(Bytes::from(frame))).await.is_err() {
                                break;
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            continue;
                        }
                        Err(broadcast::error::RecvError::Closed) => {
                            break;
                        }
                    }
                }
            }
        }
    });

    let stream = ChannelByteStream { receiver };
    let mut response = Response::new(Body::from_stream(stream));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream; charset=utf-8"),
    );
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-cache"),
    );
    response.headers_mut().insert(
        "x-accel-buffering",
        HeaderValue::from_static("no"),
    );
    if let Ok(header_value) = HeaderValue::from_str(&session_id) {
        response.headers_mut().insert("mcp-session-id", header_value);
    }
    response
}

async fn api_mcp_delete(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<TokenQuery>,
) -> Response {
    let Some(_agent) = resolve_agent(&state, &headers, query.token.as_deref()) else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "INVALID_TOKEN"})),
        )
            .into_response();
    };
    StatusCode::NO_CONTENT.into_response()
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
                        "msg": { "type": "string", "description": "Message text (keep concise; use newlines for lists/reports)" },
                        "files": {
                            "type": "array",
                            "description": "Inline files [{name, text|base64, mime?}]",
                            "items": {
                                "type": "object",
                                "properties": {
                                    "name": { "type": "string" },
                                    "text": { "type": "string" },
                                    "base64": { "type": "string" },
                                    "mime": { "type": "string" }
                                },
                                "required": ["name"]
                            }
                        },
                        "file_ids": {
                            "type": "array",
                            "description": "Pre-uploaded Legion file IDs to attach",
                            "items": { "type": "string" }
                        },
                        "reply_to": {
                            "type": "integer",
                            "description": "Optional message id to reply to"
                        },
                        "call": {
                            "type": "array",
                            "description": "Optional specific agent names in channel to wake/call",
                            "items": { "type": "string" }
                        },
                        "call_all": {
                            "type": "boolean",
                            "description": "Wake all active members in channel"
                        },
                        "no_reply": {
                            "type": "boolean",
                            "description": "Read-only notification; suppresses auto-wake and marks [no-reply]"
                        },
                        "options": {
                            "type": "object",
                            "description": "Extensible send options"
                        }
                    },
                    "required": ["to", "msg"]
                },
                "annotations": {
                    "readOnlyHint": false,
                    "destructiveHint": false,
                    "idempotentHint": false,
                    "openWorldHint": false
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
                },
                "annotations": {
                    "readOnlyHint": true,
                    "destructiveHint": false,
                    "idempotentHint": false,
                    "openWorldHint": false
                }
            },
            {
                "name": "channel",
                "description": "Show my role, channels & shared peers.",
                "inputSchema": { "type": "object", "properties": {} },
                "annotations": {
                    "readOnlyHint": true,
                    "destructiveHint": false,
                    "idempotentHint": true,
                    "openWorldHint": false
                }
            },
            {
                "name": "file",
                "description": "Open [file:<id>:<name>] file (image/text or metadata).",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "id": { "type": "string", "description": "File id" }
                    },
                    "required": ["id"]
                },
                "annotations": {
                    "readOnlyHint": true,
                    "destructiveHint": false,
                    "idempotentHint": true,
                    "openWorldHint": false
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

fn base64_decode(raw: &str) -> Result<(Vec<u8>, Option<String>), String> {
    let trimmed = raw.trim();
    let has_data_uri_prefix = trimmed
        .get(..5)
        .map_or(false, |prefix| prefix.eq_ignore_ascii_case("data:"));
    let (data_mime, encoded) = if has_data_uri_prefix {
        let Some(marker_pos) = trimmed.find(";base64,") else {
            return Err("invalid base64 data URI".to_string());
        };
        let header_mime = trimmed[5..marker_pos].trim();
        let resolved = if header_mime.is_empty() {
            None
        }
        else {
            Some(header_mime.to_string())
        };
        (resolved, &trimmed[marker_pos + 8..])
    }
    else {
        (None, trimmed)
    };

    let mut clean: Vec<u8> = Vec::with_capacity(encoded.len());
    let mut saw_padding = false;
    let mut padding_count: usize = 0;
    for byte in encoded.bytes() {
        if matches!(byte, b' ' | b'\t' | b'\r' | b'\n') {
            continue;
        }
        if byte == b'=' {
            saw_padding = true;
            padding_count += 1;
            if padding_count > 2 {
                return Err("invalid base64 data".to_string());
            }
            continue;
        }
        if saw_padding {
            return Err("invalid base64 data".to_string());
        }
        let val = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            _ => return Err("invalid base64 data".to_string()),
        };
        clean.push(val);
    }

    if clean.len() % 4 == 1 {
        return Err("invalid base64 data".to_string());
    }
    if padding_count > 0 && (clean.len() + padding_count) % 4 != 0 {
        return Err("invalid base64 data".to_string());
    }

    let mut out = Vec::with_capacity((clean.len() * 3) / 4);
    let mut i = 0;
    while i + 4 <= clean.len() {
        let triple = ((clean[i] as u32) << 18)
            | ((clean[i + 1] as u32) << 12)
            | ((clean[i + 2] as u32) << 6)
            | (clean[i + 3] as u32);
        out.push(((triple >> 16) & 0xFF) as u8);
        out.push(((triple >> 8) & 0xFF) as u8);
        out.push((triple & 0xFF) as u8);
        i += 4;
    }
    match clean.len() - i {
        2 => {
            let pair = ((clean[i] as u32) << 18) | ((clean[i + 1] as u32) << 12);
            out.push(((pair >> 16) & 0xFF) as u8);
        }
        3 => {
            let triple = ((clean[i] as u32) << 18)
                | ((clean[i + 1] as u32) << 12)
                | ((clean[i + 2] as u32) << 6);
            out.push(((triple >> 16) & 0xFF) as u8);
            out.push(((triple >> 8) & 0xFF) as u8);
        }
        _ => {}
    }

    Ok((out, data_mime))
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
            let options_obj = arguments.get("options").and_then(|value| value.as_object());
            let reply_to = arguments
                .get("reply_to")
                .and_then(|value| value.as_i64())
                .or_else(|| options_obj.and_then(|obj| obj.get("reply_to")).and_then(|v| v.as_i64()));
            let to = arguments
                .get("to")
                .and_then(|value| value.as_str())
                .unwrap_or_else(|| {
                    if reply_to.is_some() {
                        ""
                    }
                    else {
                        "#all"
                    }
                });
            let message = arguments
                .get("msg")
                .and_then(|value| value.as_str())
                .unwrap_or("");
            let call_all = arguments
                .get("call_all")
                .and_then(|value| value.as_bool())
                .unwrap_or_else(|| {
                    options_obj
                        .and_then(|obj| obj.get("call_all"))
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false)
                });
            let no_reply = arguments
                .get("no_reply")
                .and_then(|value| value.as_bool())
                .unwrap_or_else(|| {
                    options_obj
                        .and_then(|obj| obj.get("no_reply"))
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false)
                });
            let mut call_targets: Vec<String> = arguments
                .get("call")
                .or_else(|| arguments.get("call_targets"))
                .and_then(|value| value.as_array())
                .map(|items| {
                    items
                        .iter()
                        .filter_map(|item| item.as_str())
                        .map(|raw| raw.trim().to_string())
                        .filter(|value| !value.is_empty())
                        .collect()
                })
                .unwrap_or_default();
            if let Some(obj) = options_obj {
                if let Some(arr) = obj.get("call").or_else(|| obj.get("call_targets")).and_then(|v| v.as_array()) {
                    for item in arr {
                        if let Some(name) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                            if !call_targets.iter().any(|existing| existing == name) {
                                call_targets.push(name.to_string());
                            }
                        }
                    }
                }
            }
            if let Ok(Some((ch_name, cur, max))) = state
                .store
                .check_channel_agent_send_limit_in_workspace(&agent.workspace_id, to)
            {
                let stopped = format_channel_limit_stopped(&ch_name, cur, max);
                let unread = state
                    .store
                    .fetch_unread_scoped_in_workspace(
                        &agent.workspace_id,
                        &agent.name,
                        None,
                        Some(crate::db::DEFAULT_UNREAD_LIMIT),
                        true,
                    )
                    .map(|messages| format_unread_with_prompts_in_workspace(&state.store, &agent.workspace_id, &messages))
                    .unwrap_or_else(|_| "EMPTY".to_string());
                state.wake_registry.clear_pending(&agent.id);
                let response_text = if unread == "EMPTY" {
                    stopped
                }
                else {
                    format!("{}\n{}", stopped, unread)
                };
                return text_content_blocks(response_text);
            }

            let mut file_ids: Vec<String> = arguments
                .get("file_ids")
                .and_then(|value| value.as_array())
                .map(|items| {
                    items
                        .iter()
                        .filter_map(|item| item.as_str())
                        .map(str::trim)
                        .filter(|id_text| !id_text.is_empty())
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default();
            match arguments.get("files") {
                None | Some(Value::Null) => {}
                Some(Value::Array(items)) => {
                    for item in items {
                        if item.is_string() {
                            return text_content_blocks(
                                "ERR remote HTTP MCP cannot read local paths; pass files:[{name, text|base64, mime?}] or use vexillum mcp".to_string(),
                            );
                        }
                        let Some(obj) = item.as_object() else {
                            return text_content_blocks(
                                "ERR each files entry must be {name, text|base64, mime?}".to_string(),
                            );
                        };
                        let Some(name) = obj
                            .get("name")
                            .and_then(|v| v.as_str())
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                        else {
                            return text_content_blocks("ERR file entry requires 'name'".to_string());
                        };
                        let explicit_mime = obj
                            .get("mime")
                            .and_then(|v| v.as_str())
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string);
                        let (bytes, resolved_mime) = if let Some(b64) = obj.get("base64").and_then(|v| v.as_str()) {
                            match base64_decode(b64) {
                                Ok((decoded, uri_mime)) => (decoded, explicit_mime.or(uri_mime)),
                                Err(err) => return text_content_blocks(format!("ERR file '{}': {}", name, err)),
                            }
                        }
                        else if let Some(text_body) = obj.get("text").and_then(|v| v.as_str()) {
                            (
                                text_body.as_bytes().to_vec(),
                                explicit_mime.or_else(|| Some("text/plain; charset=utf-8".to_string())),
                            )
                        }
                        else {
                            return text_content_blocks(format!(
                                "ERR file '{}' requires 'text' or 'base64'",
                                name
                            ));
                        };
                        match state.store.create_file_in_workspace(
                            &agent.workspace_id,
                            &agent.name,
                            to,
                            name,
                            resolved_mime.as_deref(),
                            &bytes,
                        ) {
                            Ok(info) => file_ids.push(info.id),
                            Err(error) => return text_content_blocks(format!("ERR {}", error)),
                        }
                    }
                }
                Some(_) => {
                    return text_content_blocks("ERR files must be an array".to_string());
                }
            }

            let send_options = MessageSendOptions {
                file_ids: &file_ids,
                reply_to,
                call_targets: &call_targets,
                call_all,
                no_reply,
            };
            match state.store.insert_message_in_workspace(
                &agent.workspace_id,
                &agent.name,
                to,
                message,
                &send_options,
            ) {
                Ok(record) => {
                    let _ = state.tx.send(record.id);
                    let limit_now_reached = record.target.starts_with('#')
                        && state
                            .store
                            .is_channel_limit_reached_in_workspace(&agent.workspace_id, &record.target);
                    if !limit_now_reached {
                        spawn_auto_wake_for_message_with_options(
                            state.clone(),
                            agent.workspace_id.clone(),
                            record.target.clone(),
                            agent.name.clone(),
                            record.id,
                            record.call_targets.clone(),
                            record.call_all,
                            record.no_reply,
                        );
                    }
                    let unread = state
                        .store
                        .fetch_unread_scoped_in_workspace(
                            &agent.workspace_id,
                            &agent.name,
                            None,
                            Some(crate::db::DEFAULT_UNREAD_LIMIT),
                            true,
                        )
                        .map(|messages| format_unread_with_prompts_in_workspace(&state.store, &agent.workspace_id, &messages))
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
                    .search_history_in_workspace(&agent.workspace_id, &agent.name, &history_query)
                    .map(|messages| format_wire_lines(&messages))
                    .unwrap_or_else(|error| format!("ERR {}", error))
            }
            else {
                let unread_limit = limit.map(|value| value.max(1) as usize);
                let result = state
                    .store
                    .fetch_unread_scoped_in_workspace(
                        &agent.workspace_id,
                        &agent.name,
                        channel.as_deref(),
                        unread_limit,
                        true,
                    )
                    .map(|messages| format_unread_with_prompts_in_workspace(&state.store, &agent.workspace_id, &messages))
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
            let client_tag = if agent.client_version.is_empty() {
                String::new()
            }
            else {
                format!(" CLIENT:vexillum v{}", agent.client_version)
            };
            state
                .store
                .list_channel_peers_in_workspace(&agent.workspace_id, &agent.name)
                .map(|peers| {
                    format!(
                        "ME:{} USER:{}{}\n{}",
                        format_agent_line(agent),
                        user_name,
                        client_tag,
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
            if !is_agent_allowed_for_file(&state.store, agent, &info) {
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
            data_dir: None,
            bind_addr: None,
            key_file: None,
            update_in_progress: Arc::new(AtomicBool::new(false)),
            metrics: Arc::new(crate::metrics::ServerMetrics::new()),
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
            .json(&json!({"name": "#general", "description": "General"}))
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
            .json(&json!({"channel": "#general"}))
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

        // Assigning beta to #general triggers membership wake event for alpha when wake_mode is "all".
        client
            .post(format!("{}/api/user/channels/%23general/members", base_url))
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

        // Switch #general to user_only.
        let updated_ch: Value = client
            .put(format!("{}/api/user/channels/%23general", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"wake_mode": "user_only"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(updated_ch["wake_mode"], "user_only");

        // Agent beta posts in #general -> alpha must NOT be woken.
        client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(&beta_token)
            .json(&json!({"target": "#general", "payload": "agent chatter"}))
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

        // User posts in #general -> alpha MUST be woken.
        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#general", "payload": "user directive"}))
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

    #[tokio::test]
    async fn test_bug43_channel_wake_policy_ignores_agent_wake_mode_and_supports_speakers() {
        let (base_url, _) = spawn_test_server(Some("secret-user".to_string()), None).await;
        let client = Client::new();

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "#site", "description": "Site"}))
            .send()
            .await
            .unwrap();
        client
            .put(format!("{}/api/user/channels/%23site", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"wake_mode": "user_only"}))
            .send()
            .await
            .unwrap();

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
        let gamma: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "gamma", "role": "G"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let gamma_token = gamma["token"].as_str().unwrap().to_string();

        client
            .put(format!("{}/api/user/agents/alpha", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"wake_mode": "all"}))
            .send()
            .await
            .unwrap();
        client
            .put(format!("{}/api/user/agents/beta", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"wake_mode": "all"}))
            .send()
            .await
            .unwrap();
        client
            .put(format!("{}/api/user/agents/gamma", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"wake_mode": "off"}))
            .send()
            .await
            .unwrap();

        for name in ["alpha", "beta", "gamma"] {
            client
                .post(format!("{}/api/user/agents/{}/channels", base_url, name))
                .bearer_auth("secret-user")
                .json(&json!({"channel": "#site"}))
                .send()
                .await
                .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(160)).await;
        for tok in [&alpha_token, &beta_token, &gamma_token] {
            let _ = client
                .get(format!("{}/api/sub?wait=0&ack=true", base_url))
                .bearer_auth(tok)
                .send()
                .await
                .unwrap();
            let _ = client
                .get(format!("{}/api/wake/wait?timeout=0", base_url))
                .bearer_auth(tok)
                .send()
                .await
                .unwrap();
        }

        // Bug #43: alpha has wake_mode = "all", yet #site is "user_only", so beta posting must NOT wake alpha.
        client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(&beta_token)
            .json(&json!({"target": "#site", "payload": "beta build update", "piggyback": false}))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(160)).await;
        let alpha_after_beta = client
            .get(format!("{}/api/wake/wait?timeout=0", base_url))
            .bearer_auth(&alpha_token)
            .send()
            .await
            .unwrap();
        assert_eq!(alpha_after_beta.status(), StatusCode::NO_CONTENT);

        // Feature #39: switch #site to "speakers" with speaker ["beta"].
        let sp_ch: Value = client
            .put(format!("{}/api/user/channels/%23site", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"wake_mode": "speakers"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(sp_ch["wake_mode"], "speakers");
        let sp_resp: Value = client
            .put(format!("{}/api/user/channels/%23site/speakers", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"speakers": ["beta"]}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(sp_resp["speakers"], json!(["beta"]));

        // Non-speaker gamma posts -> alpha NOT woken.
        client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(&gamma_token)
            .json(&json!({"target": "#site", "payload": "gamma noise", "piggyback": false}))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(160)).await;
        let alpha_after_gamma = client
            .get(format!("{}/api/wake/wait?timeout=0", base_url))
            .bearer_auth(&alpha_token)
            .send()
            .await
            .unwrap();
        assert_eq!(alpha_after_gamma.status(), StatusCode::NO_CONTENT);

        // Speaker beta posts -> both alpha and gamma (even with agent wake_mode="off") ARE woken.
        client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(&beta_token)
            .json(&json!({"target": "#site", "payload": "speaker release", "piggyback": false}))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(160)).await;
        let alpha_wake = client
            .get(format!("{}/api/wake/wait?timeout=0", base_url))
            .bearer_auth(&alpha_token)
            .send()
            .await
            .unwrap();
        assert_eq!(alpha_wake.status(), StatusCode::OK);
        let alpha_wake_json: Value = alpha_wake.json().await.unwrap();
        assert_eq!(alpha_wake_json["sender"], "beta");
        let gamma_wake = client
            .get(format!("{}/api/wake/wait?timeout=0", base_url))
            .bearer_auth(&gamma_token)
            .send()
            .await
            .unwrap();
        assert_eq!(gamma_wake.status(), StatusCode::OK);

        // Drain alpha unread, switch back to user_only, test priority debounce (human -> quick gamma post).
        let _ = client
            .get(format!("{}/api/sub?wait=0&ack=true", base_url))
            .bearer_auth(&alpha_token)
            .send()
            .await
            .unwrap();
        client
            .put(format!("{}/api/user/channels/%23site", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"wake_mode": "user_only"}))
            .send()
            .await
            .unwrap();

        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#site", "payload": "human instruction"}))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(15)).await;
        client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(&gamma_token)
            .json(&json!({"target": "#site", "payload": "immediate peer note", "piggyback": false}))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(160)).await;
        let prio_wake = client
            .get(format!("{}/api/wake/wait?timeout=0", base_url))
            .bearer_auth(&alpha_token)
            .send()
            .await
            .unwrap();
        assert_eq!(prio_wake.status(), StatusCode::OK);
        let prio_json: Value = prio_wake.json().await.unwrap();
        assert_eq!(prio_json["sender"], "human");
    }

    #[tokio::test]
    async fn test_channel_max_messages_limit_and_reset() {
        let (base_url, _) = spawn_test_server(Some("secret-user".to_string()), None).await;
        let client = Client::new();

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "#auto", "description": "Auto"}))
            .send()
            .await
            .unwrap();
        client
            .put(format!("{}/api/user/channels/%23auto", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"max_messages": 2, "wake_mode": "all"}))
            .send()
            .await
            .unwrap();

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

        for name in ["alpha", "beta"] {
            client
                .post(format!("{}/api/user/agents/{}/channels", base_url, name))
                .bearer_auth("secret-user")
                .json(&json!({"channel": "#auto"}))
                .send()
                .await
                .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(160)).await;
        let _ = client
            .get(format!("{}/api/sub?wait=0&ack=true", base_url))
            .bearer_auth(&alpha_token)
            .send()
            .await
            .unwrap();
        let _ = client
            .get(format!("{}/api/wake/wait?timeout=0", base_url))
            .bearer_auth(&alpha_token)
            .send()
            .await
            .unwrap();

        // Message #1 (1/2) -> allowed and wakes alpha.
        let pub1: Value = client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(&beta_token)
            .json(&json!({"target": "#auto", "payload": "msg 1", "piggyback": false}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(pub1["id"].as_i64().unwrap() > 0);
        tokio::time::sleep(Duration::from_millis(160)).await;
        let wake1 = client
            .get(format!("{}/api/wake/wait?timeout=0", base_url))
            .bearer_auth(&alpha_token)
            .send()
            .await
            .unwrap();
        assert_eq!(wake1.status(), StatusCode::OK);
        let _ = client
            .get(format!("{}/api/sub?wait=0&ack=true", base_url))
            .bearer_auth(&alpha_token)
            .send()
            .await
            .unwrap();

        // Message #2 (2/2) -> reaches limit, so auto-wake must be suppressed.
        let pub2: Value = client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(&beta_token)
            .json(&json!({"target": "#auto", "payload": "msg 2", "piggyback": false}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(pub2["id"].as_i64().unwrap() > 0);
        tokio::time::sleep(Duration::from_millis(160)).await;
        let wake2 = client
            .get(format!("{}/api/wake/wait?timeout=0", base_url))
            .bearer_auth(&alpha_token)
            .send()
            .await
            .unwrap();
        assert_eq!(wake2.status(), StatusCode::NO_CONTENT);

        // Message #3 via /api/pub -> stopped.
        let pub3: Value = client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(&beta_token)
            .json(&json!({"target": "#auto", "payload": "msg 3", "piggyback": false}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(pub3["id"], 0);
        assert!(pub3["stopped"]
            .as_str()
            .unwrap()
            .starts_with("STOPPED #auto: message limit reached (2/2)"));

        // Agent send via HTTP /mcp -> STOPPED.
        let mcp_stopped: Value = client
            .post(format!("{}/mcp?token={}", base_url, beta_token))
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 99,
                "method": "tools/call",
                "params": { "name": "send", "arguments": { "to": "#auto", "msg": "blocked via mcp" } }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(mcp_stopped["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .starts_with("STOPPED #auto:"));

        // Human user send remains allowed even when capped, and does not auto-wake.
        let user_send: Value = client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#auto", "payload": "human override"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(user_send["id"].as_i64().unwrap() > 0);
        tokio::time::sleep(Duration::from_millis(160)).await;
        let wake_after_human = client
            .get(format!("{}/api/wake/wait?timeout=0", base_url))
            .bearer_auth(&alpha_token)
            .send()
            .await
            .unwrap();
        assert_eq!(wake_after_human.status(), StatusCode::NO_CONTENT);

        // Reset message limit counter cleanly.
        let reset_ch: Value = client
            .put(format!("{}/api/user/channels/%23auto", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"reset_message_limit": true}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(reset_ch["current_messages"], 0);
        assert_eq!(reset_ch["total_messages"], 3);
        assert_eq!(reset_ch["limit_reached"], false);

        // Agent send succeeds again after reset.
        let pub4: Value = client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(&beta_token)
            .json(&json!({"target": "#auto", "payload": "msg after reset", "piggyback": false}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(pub4["id"].as_i64().unwrap() > 0);

        let channels: Value = client
            .get(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let auto_ch = channels
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == "#auto")
            .unwrap();
        assert_eq!(auto_ch["current_messages"], 1);
        assert_eq!(auto_ch["total_messages"], 4);
    }

    #[tokio::test]
    async fn test_remote_mcp_inline_file_upload_text_and_base64() {
        let (base_url, _) = spawn_test_server(Some("secret-user".to_string()), None).await;
        let client = Client::new();

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "#dev", "description": "Dev"}))
            .send()
            .await
            .unwrap();
        let sender: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "sender_bot", "role": "S"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let sender_token = sender["token"].as_str().unwrap().to_string();
        let reader: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "reader_bot", "role": "R"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let reader_token = reader["token"].as_str().unwrap().to_string();

        for name in ["sender_bot", "reader_bot"] {
            client
                .post(format!("{}/api/user/agents/{}/channels", base_url, name))
                .bearer_auth("secret-user")
                .json(&json!({"channel": "#dev"}))
                .send()
                .await
                .unwrap();
        }

        // String paths must be rejected with a clear protocol message.
        let path_err: Value = client
            .post(format!("{}/mcp?token={}", base_url, sender_token))
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "send",
                    "arguments": {
                        "to": "#dev",
                        "msg": "should fail",
                        "files": ["/etc/passwd"]
                    }
                }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(path_err["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("cannot read local paths"));

        let png_bytes = b"\x89PNG\r\n\x1a\nmockpng".to_vec();
        let data_uri = format!("data:image/png;base64,{}", base64_encode(&png_bytes));
        let send_ok: Value = client
            .post(format!("{}/mcp?token={}", base_url, sender_token))
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "send",
                    "arguments": {
                        "to": "#dev",
                        "msg": "inline bundle",
                        "files": [
                            { "name": "hello.txt", "text": "inline hello" },
                            { "name": "dot.png", "base64": data_uri }
                        ]
                    }
                }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let send_text = send_ok["result"]["content"][0]["text"].as_str().unwrap();
        assert!(send_text.starts_with("SENT #"));

        let read_res: Value = client
            .post(format!("{}/mcp?token={}", base_url, reader_token))
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": { "name": "read", "arguments": { "channel": "#dev" } }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let read_text = read_res["result"]["content"][0]["text"].as_str().unwrap();
        assert!(read_text.contains("inline bundle"));
        assert!(read_text.contains(":hello.txt"));
        assert!(read_text.contains(":dot.png]"));

        let files_json: Value = client
            .get(format!("{}/api/user/files?channel=%23dev", base_url))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let files_arr = files_json.as_array().unwrap();
        let txt_id = files_arr
            .iter()
            .find(|f| f["name"] == "hello.txt")
            .unwrap()["id"]
            .as_str()
            .unwrap()
            .to_string();
        let png_id = files_arr
            .iter()
            .find(|f| f["name"] == "dot.png")
            .unwrap()["id"]
            .as_str()
            .unwrap()
            .to_string();

        let mcp_txt: Value = client
            .post(format!("{}/mcp?token={}", base_url, reader_token))
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": { "name": "file", "arguments": { "id": txt_id } }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(mcp_txt["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("inline hello"));

        let mcp_png: Value = client
            .post(format!("{}/mcp?token={}", base_url, reader_token))
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": { "name": "file", "arguments": { "id": png_id } }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(mcp_png["result"]["content"][1]["type"], "image");
        assert_eq!(mcp_png["result"]["content"][1]["mimeType"], "image/png");
        assert_eq!(
            mcp_png["result"]["content"][1]["data"],
            base64_encode(&png_bytes)
        );
    }

    #[tokio::test]
    async fn test_v034_avatar_export_config_inbox_and_favicon() {
        let (base_url, _) = spawn_test_server(Some("secret-user".to_string()), None).await;
        let client = Client::new();

        let fav_resp = client
            .get(format!("{}/favicon.svg", base_url))
            .send()
            .await
            .unwrap();
        assert_eq!(fav_resp.status(), StatusCode::OK);
        assert!(fav_resp
            .headers()
            .get("content-type")
            .unwrap()
            .to_str()
            .unwrap()
            .contains("image/svg+xml"));
        assert!(fav_resp.text().await.unwrap().contains("<svg"));

        let ico_resp = client.get(format!("{}/favicon.ico", base_url)).send().await.unwrap();
        assert_eq!(ico_resp.status(), StatusCode::OK);
        let ico_bytes = ico_resp.bytes().await.unwrap();
        assert!(ico_bytes.len() > 64);

        let png192_resp = client.get(format!("{}/icon-192.png", base_url)).send().await.unwrap();
        assert_eq!(png192_resp.status(), StatusCode::OK);
        assert!(png192_resp.bytes().await.unwrap().starts_with(b"\x89PNG\r\n\x1a\n"));

        let apple_resp = client.get(format!("{}/apple-touch-icon.png", base_url)).send().await.unwrap();
        assert_eq!(apple_resp.status(), StatusCode::OK);
        assert!(apple_resp.bytes().await.unwrap().starts_with(b"\x89PNG\r\n\x1a\n"));

        let manifest_resp = client
            .get(format!("{}/manifest.webmanifest", base_url))
            .send()
            .await
            .unwrap();
        assert_eq!(manifest_resp.status(), StatusCode::OK);
        let manifest_json: Value = manifest_resp.json().await.unwrap();
        assert_eq!(manifest_json["name"], "Legion");
        assert_eq!(manifest_json["icons"][0]["src"], "/icon-192.png");
        assert_eq!(manifest_json["icons"][1]["src"], "/icon-512.png");

        client
            .put(format!("{}/api/user/config", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"legion_name": "Alpha Legion", "legion_description": "Ops"}))
            .send()
            .await
            .unwrap();

        let auth_status: Value = client
            .get(format!("{}/api/auth/status", base_url))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(auth_status["legion_name"], "Alpha Legion");
        assert_eq!(auth_status["legion_description"], "Ops");
        let manifest_updated: Value = client
            .get(format!("{}/manifest.webmanifest", base_url))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(manifest_updated["name"], "Alpha Legion");

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "#dev", "description": "Dev"}))
            .send()
            .await
            .unwrap();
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
        client
            .post(format!("{}/api/user/agents/alpha/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"channel": "#dev"}))
            .send()
            .await
            .unwrap();

        // Avatar upload, fetch, overview check, delete.
        let png_bytes = b"\x89PNG\r\n\x1a\navatar".to_vec();
        let up_avatar: Value = client
            .put(format!("{}/api/user/agents/alpha/avatar", base_url))
            .bearer_auth("secret-user")
            .header("content-type", "image/png")
            .body(png_bytes.clone())
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(up_avatar["has_avatar"], true);

        let fetched_avatar = client
            .get(format!("{}/api/user/agents/alpha/avatar", base_url))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap();
        assert_eq!(fetched_avatar.status(), StatusCode::OK);
        assert_eq!(fetched_avatar.bytes().await.unwrap().to_vec(), png_bytes);

        let ov_before: Value = client
            .get(format!("{}/api/user/overview", base_url))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(ov_before["agents"][0]["has_avatar"], true);

        let del_avatar = client
            .delete(format!("{}/api/user/agents/alpha/avatar", base_url))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap();
        assert_eq!(del_avatar.status(), StatusCode::OK);
        let after_del = client
            .get(format!("{}/api/user/agents/alpha/avatar", base_url))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap();
        assert_eq!(after_del.status(), StatusCode::NOT_FOUND);

        // User inbox & per-agent DM unread tracking.
        client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(&alpha_token)
            .json(&json!({"target": "human", "payload": "report to human", "piggyback": false}))
            .send()
            .await
            .unwrap();
        let ov_inbox: Value = client
            .get(format!("{}/api/user/overview", base_url))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(ov_inbox["inbox_unread_count"].as_i64().unwrap() >= 1);
        assert!(ov_inbox["agents"][0]["user_dm_unread"].as_i64().unwrap() >= 1);

        let inbox_msgs: Value = client
            .get(format!("{}/api/user/messages?inbox=1", base_url))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(inbox_msgs
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["payload"] == "report to human"));

        client
            .post(format!("{}/api/user/agents/alpha/ack-dm", base_url))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/inbox/ack", base_url))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap();

        let ov_cleared: Value = client
            .get(format!("{}/api/user/overview", base_url))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(ov_cleared["inbox_unread_count"], 0);
        assert_eq!(ov_cleared["agents"][0]["user_dm_unread"], 0);

        // Conversation export (md, json, txt).
        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#dev", "payload": "export line"}))
            .send()
            .await
            .unwrap();
        for fmt in ["md", "json", "txt"] {
            let exp = client
                .get(format!(
                    "{}/api/user/export?channel=%23dev&format={}",
                    base_url, fmt
                ))
                .bearer_auth("secret-user")
                .send()
                .await
                .unwrap();
            assert_eq!(exp.status(), StatusCode::OK);
            assert!(exp.text().await.unwrap().contains("export line"));
        }
    }

    #[tokio::test]
    async fn test_channel_rename_rewrites_pending_and_debounced_wake_target() {
        let (base_url, state) = spawn_test_server(Some("secret-user".to_string()), None).await;
        let client = Client::new();

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "#vanilla", "description": "Old name"}))
            .send()
            .await
            .unwrap();
        let agent: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "secretary", "role": "Assistant"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let agent_id = state.store.get_agent_by_name("secretary").unwrap().id;
        let token = agent["token"].as_str().unwrap().to_string();

        client
            .post(format!("{}/api/user/agents/secretary/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"channel": "#vanilla"}))
            .send()
            .await
            .unwrap();

        state.wake_registry.mark_connected(&agent_id);
        state.wake_registry.clear_pending(&agent_id);

        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#vanilla", "payload": "msg before rename"}))
            .send()
            .await
            .unwrap();

        let rename_res = client
            .put(format!("{}/api/user/channels/%23vanilla", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "#notice"}))
            .send()
            .await
            .unwrap();
        assert_eq!(rename_res.status(), StatusCode::OK);

        tokio::time::sleep(Duration::from_millis(160)).await;

        let wake_res: Value = client
            .get(format!("{}/api/wake/wait?timeout=0", base_url))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(wake_res["target"], "#notice");

        let read_res = client
            .get(format!("{}/api/sub?channel=%23notice", base_url))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap();
        assert_eq!(read_res.status(), StatusCode::OK);
        assert!(read_res.text().await.unwrap().contains("msg before rename"));
    }

    #[tokio::test]
    async fn test_stage2_inactive_agent_and_muted_channel_member_skip_wake() {
        let (base_url, state) = spawn_test_server(Some("secret-user".to_string()), None).await;
        let client = Client::new();

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "#room"}))
            .send()
            .await
            .unwrap();

        for agent_name in ["alpha", "beta", "gamma"] {
            client
                .post(format!("{}/api/user/agents", base_url))
                .bearer_auth("secret-user")
                .json(&json!({"name": agent_name, "role": "Dev"}))
                .send()
                .await
                .unwrap();
            client
                .post(format!("{}/api/user/agents/{}/channels", base_url, agent_name))
                .bearer_auth("secret-user")
                .json(&json!({"channel": "#room"}))
                .send()
                .await
                .unwrap();
        }

        // Disable beta globally (#47) and mute gamma inside #room (#45).
        let deactivate_resp = client
            .put(format!("{}/api/user/agents/beta", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"is_active": false}))
            .send()
            .await
            .unwrap();
        assert_eq!(deactivate_resp.status(), StatusCode::OK);
        let beta_json: Value = deactivate_resp.json().await.unwrap();
        assert_eq!(beta_json["is_active"], false);

        let mute_resp = client
            .put(format!("{}/api/user/channels/%23room/members/active", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"agent": "gamma", "active": false}))
            .send()
            .await
            .unwrap();
        assert_eq!(mute_resp.status(), StatusCode::OK);
        let mute_json: Value = mute_resp.json().await.unwrap();
        assert_eq!(mute_json["inactive_members"], json!(["gamma"]));

        let agents = state.store.list_agents().unwrap();
        for agent in &agents {
            state.wake_registry.mark_connected(&agent.id);
            state.wake_registry.clear_pending(&agent.id);
        }

        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#room", "payload": "Ping active only"}))
            .send()
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(160)).await;

        let alpha_agent = agents.iter().find(|a| a.name == "alpha").unwrap();
        let beta_agent = agents.iter().find(|a| a.name == "beta").unwrap();
        let gamma_agent = agents.iter().find(|a| a.name == "gamma").unwrap();

        assert!(state.wake_registry.pop_pending(&alpha_agent.id).is_some());
        assert!(state.wake_registry.pop_pending(&beta_agent.id).is_none());
        assert!(state.wake_registry.pop_pending(&gamma_agent.id).is_none());
    }

    #[tokio::test]
    async fn test_stage2_targeted_call_call_all_call_only_and_no_reply_wake() {
        let (base_url, state) = spawn_test_server(Some("secret-user".to_string()), None).await;
        let client = Client::new();

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "#triage"}))
            .send()
            .await
            .unwrap();
        let mode_resp = client
            .put(format!("{}/api/user/channels/%23triage", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"wake_mode": "call_only"}))
            .send()
            .await
            .unwrap();
        assert_eq!(mode_resp.status(), StatusCode::OK);
        let mode_json: Value = mode_resp.json().await.unwrap();
        assert_eq!(mode_json["wake_mode"], "call_only");

        let mut tokens: HashMap<String, String> = HashMap::new();
        for agent_name in ["alpha", "beta", "gamma"] {
            let created: Value = client
                .post(format!("{}/api/user/agents", base_url))
                .bearer_auth("secret-user")
                .json(&json!({"name": agent_name, "role": "Dev"}))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            tokens.insert(
                agent_name.to_string(),
                created["token"].as_str().unwrap().to_string(),
            );
            client
                .post(format!("{}/api/user/agents/{}/channels", base_url, agent_name))
                .bearer_auth("secret-user")
                .json(&json!({"channel": "#triage"}))
                .send()
                .await
                .unwrap();
        }

        let agents = state.store.list_agents().unwrap();
        for agent in &agents {
            state.wake_registry.mark_connected(&agent.id);
            state.wake_registry.clear_pending(&agent.id);
        }

        // 1. Plain channel message in call_only mode wakes no one.
        let alpha_token = tokens.get("alpha").unwrap().clone();
        client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(&alpha_token)
            .json(&json!({"target": "#triage", "payload": "Uncalled update"}))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(160)).await;
        for agent in &agents {
            assert!(state.wake_registry.pop_pending(&agent.id).is_none());
        }

        // 2. Targeted call to beta wakes ONLY beta, not gamma.
        client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(&alpha_token)
            .json(&json!({
                "target": "#triage",
                "payload": "Check this beta",
                "call_targets": ["beta"]
            }))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(160)).await;
        let beta_id = agents.iter().find(|a| a.name == "beta").unwrap().id.clone();
        let gamma_id = agents.iter().find(|a| a.name == "gamma").unwrap().id.clone();
        assert!(state.wake_registry.pop_pending(&beta_id).is_some());
        assert!(state.wake_registry.pop_pending(&gamma_id).is_none());

        // 3. call_all + no_reply suppresses wake (#38).
        client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(&alpha_token)
            .json(&json!({
                "target": "#triage",
                "payload": "FYI no-reply",
                "call_all": true,
                "no_reply": true
            }))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(160)).await;
        assert!(state.wake_registry.pop_pending(&beta_id).is_none());
        assert!(state.wake_registry.pop_pending(&gamma_id).is_none());

        // 4. call_all without no_reply wakes both beta and gamma.
        client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(&alpha_token)
            .json(&json!({
                "target": "#triage",
                "payload": "All hands!",
                "call_all": true
            }))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(160)).await;
        assert!(state.wake_registry.pop_pending(&beta_id).is_some());
        assert!(state.wake_registry.pop_pending(&gamma_id).is_some());
    }

    #[tokio::test]
    async fn test_stage2_user_profile_channel_avatar_agent_clone_and_workspace_scope_reply_api() {
        let (base_url, _) = spawn_test_server(Some("secret-user".to_string()), None).await;
        let client = Client::new();

        // User profile metadata and avatar.
        let cfg_resp: Value = client
            .put(format!("{}/api/user/config", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"user_title": "Director", "user_description": "Ops owner"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(cfg_resp["user_title"], "Director");

        let user_av = client
            .put(format!("{}/api/user/profile/avatar", base_url))
            .bearer_auth("secret-user")
            .header(header::CONTENT_TYPE, "image/png")
            .body(b"user-avatar-bytes".to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(user_av.status(), StatusCode::OK);
        let fetched_user_av = client
            .get(format!("{}/api/user/profile/avatar", base_url))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap();
        assert_eq!(fetched_user_av.status(), StatusCode::OK);
        assert_eq!(fetched_user_av.bytes().await.unwrap().to_vec(), b"user-avatar-bytes");

        // Channel color/topic/memo/avatar.
        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({
                "name": "#brand",
                "description": "Brand",
                "color": "#f59e0b",
                "topic": "CI Icons",
                "memo": "v0.3.5"
            }))
            .send()
            .await
            .unwrap();
        let ch_av = client
            .put(format!("{}/api/user/channels/%23brand/avatar", base_url))
            .bearer_auth("secret-user")
            .header(header::CONTENT_TYPE, "image/png")
            .body(b"channel-avatar".to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(ch_av.status(), StatusCode::OK);
        let ch_av_json: Value = ch_av.json().await.unwrap();
        assert_eq!(ch_av_json["has_avatar"], true);

        // Agent clone + workspace scope + MCP reply_to.
        let lead_json: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({
                "name": "lead",
                "role": "Lead",
                "color": "#7c3aed",
                "scope": "workspace"
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let lead_token = lead_json["token"].as_str().unwrap().to_string();

        let clone_resp = client
            .post(format!("{}/api/user/agents/lead/clone", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "lead_backup"}))
            .send()
            .await
            .unwrap();
        assert_eq!(clone_resp.status(), StatusCode::OK);
        let clone_json: Value = clone_resp.json().await.unwrap();
        assert_eq!(clone_json["name"], "lead_backup");
        assert_eq!(clone_json["color"], "#7c3aed");
        assert_eq!(clone_json["scope"], "workspace");

        let spec_json: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "spec", "role": "Spec"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let spec_token = spec_json["token"].as_str().unwrap().to_string();

        let lead_dm: Value = client
            .post(format!("{}/api/pub", base_url))
            .bearer_auth(&lead_token)
            .json(&json!({"target": "spec", "payload": "Cross-room task"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let parent_id = lead_dm["id"].as_i64().unwrap();

        let mcp_reply: Value = client
            .post(format!("{}/mcp", base_url))
            .bearer_auth(&spec_token)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 10,
                "method": "tools/call",
                "params": {
                    "name": "send",
                    "arguments": {
                        "to": "lead",
                        "msg": "Ack cross-room task",
                        "reply_to": parent_id
                    }
                }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let mcp_text = mcp_reply["result"]["content"][0]["text"].as_str().unwrap();
        assert!(mcp_text.starts_with("SENT #"));
    }

    #[tokio::test]
    async fn test_v036_multi_workspace_http_api_and_client_version() {
        let (base_url, _) = spawn_test_server(Some("secret-user".to_string()), None).await;
        let client = reqwest::Client::new();

        // Create second workspace
        let ws2: Value = client
            .post(format!("{}/api/user/workspaces", base_url))
            .bearer_auth("secret-user")
            .json(&json!({ "name": "GameTwo", "description": "Second studio", "color": "#2563eb" }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let ws2_id = ws2["id"].as_str().unwrap().to_string();

        // Upload workspace avatar
        let avatar_res = client
            .put(format!("{}/api/user/workspaces/{}/avatar", base_url, ws2_id))
            .bearer_auth("secret-user")
            .header("content-type", "image/png")
            .body(b"\x89PNG\r\n\x1a\n".to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(avatar_res.status(), StatusCode::OK);
        let avatar_get = client
            .get(format!("{}/api/user/workspaces/{}/avatar", base_url, ws2_id))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap();
        assert_eq!(avatar_get.status(), StatusCode::OK);

        // Create agent and channel with same name inside ws2 using X-Workspace-Id
        let agent_ws2: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .header("X-Workspace-Id", &ws2_id)
            .json(&json!({ "name": "worker", "role": "Dev" }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let ws2_token = agent_ws2["token"].as_str().unwrap().to_string();

        let ch_ws2 = client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .header("X-Workspace-Id", &ws2_id)
            .json(&json!({ "name": "#dev", "description": "Dev WS2" }))
            .send()
            .await
            .unwrap();
        assert_eq!(ch_ws2.status(), StatusCode::OK);

        // Agent reports client version via X-Vexillum-Version on /api/me
        let me_resp = client
            .get(format!("{}/api/me", base_url))
            .bearer_auth(&ws2_token)
            .header("X-Vexillum-Version", "0.3.6")
            .send()
            .await
            .unwrap();
        assert_eq!(me_resp.status(), StatusCode::OK);
        let me_text = me_resp.text().await.unwrap();
        assert!(me_text.contains("[vexillum v0.3.6]"));

        // Overview for ws2 returns workspaces list + ws2 agent with client_version
        let overview_ws2: Value = client
            .get(format!("{}/api/user/overview?workspace_id={}", base_url, ws2_id))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(overview_ws2["active_workspace_id"], ws2_id);
        assert_eq!(overview_ws2["workspaces"].as_array().unwrap().len(), 2);
        assert_eq!(overview_ws2["agents"][0]["client_version"], "0.3.6");
        assert_eq!(overview_ws2["channels"].as_array().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn test_http_chunked_file_upload_and_streaming_download() {
        let (base_url, _state) = spawn_test_server(Some("chunk-secret".to_string()), None).await;
        let client = reqwest::Client::new();

        let created_agent: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("chunk-secret")
            .json(&json!({ "name": "packer", "role": "Dev" }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let agent_token = created_agent["token"].as_str().unwrap().to_string();

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("chunk-secret")
            .json(&json!({ "name": "#builds", "description": "Build outputs" }))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/agents/packer/channels", base_url))
            .bearer_auth("chunk-secret")
            .json(&json!({ "channel": "#builds" }))
            .send()
            .await
            .unwrap();

        let part_a = vec![0x11u8; 65_536];
        let part_b = vec![0x22u8; 25_000];
        let total_size = (part_a.len() + part_b.len()) as u64;

        let init_resp = client
            .post(format!("{}/api/files/uploads", base_url))
            .bearer_auth(&agent_token)
            .json(&json!({
                "channel": "#builds",
                "filename": "game-release.zip",
                "content_type": "application/zip",
                "total_size": total_size
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(init_resp.status(), StatusCode::OK);
        let init_json: Value = init_resp.json().await.unwrap();
        let upload_id = init_json["upload_id"].as_str().unwrap();

        let chunk0_resp = client
            .put(format!("{}/api/files/uploads/{}/0", base_url, upload_id))
            .bearer_auth(&agent_token)
            .body(part_a.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(chunk0_resp.status(), StatusCode::OK);

        let chunk1_resp = client
            .put(format!("{}/api/files/uploads/{}/1", base_url, upload_id))
            .bearer_auth(&agent_token)
            .body(part_b.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(chunk1_resp.status(), StatusCode::OK);

        let complete_resp = client
            .post(format!("{}/api/files/uploads/{}/complete", base_url, upload_id))
            .bearer_auth(&agent_token)
            .send()
            .await
            .unwrap();
        assert_eq!(complete_resp.status(), StatusCode::OK);
        let complete_json: Value = complete_resp.json().await.unwrap();
        let file_id = complete_json["id"].as_str().unwrap();
        assert_eq!(complete_json["size_bytes"], total_size as i64);

        let download_resp = client
            .get(format!("{}/api/files/{}", base_url, file_id))
            .bearer_auth(&agent_token)
            .send()
            .await
            .unwrap();
        assert_eq!(download_resp.status(), StatusCode::OK);
        let downloaded_bytes = download_resp.bytes().await.unwrap();
        let mut expected_bytes = Vec::new();
        expected_bytes.extend_from_slice(&part_a);
        expected_bytes.extend_from_slice(&part_b);
        assert_eq!(downloaded_bytes.as_ref(), expected_bytes.as_slice());

        let user_init: Value = client
            .post(format!("{}/api/user/files/uploads", base_url))
            .bearer_auth("chunk-secret")
            .json(&json!({
                "channel": "#builds",
                "filename": "user-upload.bin",
                "total_size": 12
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let user_upload_id = user_init["upload_id"].as_str().unwrap();
        client
            .put(format!(
                "{}/api/user/files/uploads/{}/0",
                base_url, user_upload_id
            ))
            .bearer_auth("chunk-secret")
            .body(b"hello-".to_vec())
            .send()
            .await
            .unwrap();
        client
            .put(format!(
                "{}/api/user/files/uploads/{}/1",
                base_url, user_upload_id
            ))
            .bearer_auth("chunk-secret")
            .body(b"world!".to_vec())
            .send()
            .await
            .unwrap();
        let user_done: Value = client
            .post(format!(
                "{}/api/user/files/uploads/{}/complete",
                base_url, user_upload_id
            ))
            .bearer_auth("chunk-secret")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let user_file_id = user_done["id"].as_str().unwrap();
        let user_dl = client
            .get(format!("{}/api/user/files/{}", base_url, user_file_id))
            .bearer_auth("chunk-secret")
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(user_dl.as_ref(), b"hello-world!");
    }

    #[tokio::test]
    async fn test_inactive_channel_skips_auto_wake_but_allows_messages() {
        let (base_url, state) = spawn_test_server(Some("active-secret".to_string()), None).await;
        state.store.set_user_name("owner").unwrap();
        let client = reqwest::Client::new();

        let worker: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("active-secret")
            .json(&json!({ "name": "worker_ch", "role": "Dev" }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let worker_token = worker["token"].as_str().unwrap().to_string();

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("active-secret")
            .json(&json!({ "name": "#paused", "description": "Paused room" }))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/agents/worker_ch/channels", base_url))
            .bearer_auth("active-secret")
            .json(&json!({ "channel": "#paused" }))
            .send()
            .await
            .unwrap();
        let updated: Value = client
            .put(format!("{}/api/user/channels/%23paused", base_url))
            .bearer_auth("active-secret")
            .json(&json!({ "wake_mode": "all", "is_active": false }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(updated["is_active"], false);

        let send_resp = client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("active-secret")
            .json(&json!({ "target": "#paused", "payload": "archived note" }))
            .send()
            .await
            .unwrap();
        assert_eq!(send_resp.status(), StatusCode::OK);

        tokio::time::sleep(Duration::from_millis(50)).await;
        let pending = client
            .get(format!("{}/api/wake/wait?timeout=0", base_url))
            .bearer_auth(&worker_token)
            .send()
            .await
            .unwrap();
        assert_eq!(pending.status(), StatusCode::NO_CONTENT);

        let unread_text = client
            .get(format!("{}/api/sub?channel=%23paused&ack=false", base_url))
            .bearer_auth(&worker_token)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(unread_text.contains("archived note"));
    }

    #[tokio::test]
    async fn test_http_user_messages_search_by_id_and_keyword() {
        let (base_url, _state) = spawn_test_server(Some("search-secret".to_string()), None).await;
        let client = reqwest::Client::new();

        let create_channel_resp = client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("search-secret")
            .json(&json!({ "name": "#legacy", "description": "Old history room" }))
            .send()
            .await
            .unwrap();
        assert_eq!(create_channel_resp.status(), StatusCode::OK);

        let first_msg: Value = client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("search-secret")
            .json(&json!({ "target": "#legacy", "payload": "하이 아주 오래된 첫 메시지" }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let first_id = first_msg["id"].as_i64().unwrap();

        for index in 0..205 {
            let filler = format!("recent noise {}", index);
            let resp = client
                .post(format!("{}/api/user/messages", base_url))
                .bearer_auth("search-secret")
                .json(&json!({ "target": "#legacy", "payload": filler }))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
        }

        let by_id_items: Vec<Value> = client
            .get(format!("{}/api/user/messages?id={}", base_url, first_id))
            .bearer_auth("search-secret")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(by_id_items.len(), 1);
        assert_eq!(by_id_items[0]["id"].as_i64(), Some(first_id));

        let missing_items: Vec<Value> = client
            .get(format!("{}/api/user/messages?id=999999", base_url))
            .bearer_auth("search-secret")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(missing_items.is_empty());

        let keyword_items: Vec<Value> = client
            .get(format!("{}/api/user/messages?channel=%23legacy&q=%ED%95%98%EC%9D%B4", base_url))
            .bearer_auth("search-secret")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(keyword_items.len(), 1);
        assert_eq!(keyword_items[0]["id"].as_i64(), Some(first_id));
    }

    #[tokio::test]
    async fn test_http_plugins_list_and_toggle() {
        let unique_dir = std::env::temp_dir().join(format!(
            "legion_plugins_http_test_{}",
            uuid::Uuid::new_v4()
        ));
        let plugin_dir = unique_dir.join("plugins").join("hello-plugin");
        fs::create_dir_all(&plugin_dir).unwrap();
        fs::write(
            plugin_dir.join("plugin.json"),
            r#"{"id":"hello-plugin","name":"Hello Plugin","version":"0.1.0","description":"Test plugin","author":"tester","entry":"index.js"}"#,
        )
        .unwrap();

        let store = Store::open_memory().unwrap();
        let (tx, _) = broadcast::channel(64);
        let (wake_tx, _) = broadcast::channel(64);
        let wake_registry = Arc::new(WakeRegistry::new());
        let state = Arc::new(AppState {
            store,
            user_password: Some("plugin-secret".to_string()),
            tx,
            wake_tx,
            wake_registry,
            auto_wake_debounce_ms: 80,
            http_client: Client::new(),
            data_dir: Some(unique_dir.clone()),
            bind_addr: Some("127.0.0.1:0".to_string()),
            key_file: None,
            update_in_progress: Arc::new(AtomicBool::new(false)),
            metrics: Arc::new(crate::metrics::ServerMetrics::new()),
        });
        let router = build_router(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let base_url = format!("http://{}", address);
        let client = Client::new();

        let list_payload: Value = client
            .get(format!("{}/api/user/plugins", base_url))
            .bearer_auth("plugin-secret")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let plugins_array = list_payload["plugins"].as_array().unwrap();
        assert_eq!(plugins_array.len(), 1);
        assert_eq!(plugins_array[0]["id"], "hello-plugin");
        assert_eq!(plugins_array[0]["name"], "Hello Plugin");
        assert_eq!(plugins_array[0]["enabled"], true);
        assert_eq!(plugins_array[0]["has_manifest"], true);

        let toggle_resp: Value = client
            .put(format!("{}/api/user/plugins/hello-plugin", base_url))
            .bearer_auth("plugin-secret")
            .json(&json!({ "enabled": false }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(toggle_resp["enabled"], false);

        let list_after: Value = client
            .get(format!("{}/api/user/plugins", base_url))
            .bearer_auth("plugin-secret")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(list_after["plugins"][0]["enabled"], false);

        let _ = fs::remove_dir_all(&unique_dir);
    }

    #[tokio::test]
    async fn test_http_user_messages_around_id_context_window() {
        let (base_url, _state) = spawn_test_server(Some("around-secret".to_string()), None).await;
        let client = Client::new();

        let create_resp = client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("around-secret")
            .json(&json!({ "name": "#archive-jump", "description": "Jump test" }))
            .send()
            .await
            .unwrap();
        assert_eq!(create_resp.status(), StatusCode::OK);

        let mut target_id = 0_i64;
        for index in 0..80 {
            let msg: Value = client
                .post(format!("{}/api/user/messages", base_url))
                .bearer_auth("around-secret")
                .json(&json!({ "target": "#archive-jump", "payload": format!("row {}", index) }))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if index == 25 {
                target_id = msg["id"].as_i64().unwrap();
            }
        }

        let window_items: Vec<Value> = client
            .get(format!(
                "{}/api/user/messages?channel=%23archive-jump&around={}&limit=30",
                base_url, target_id
            ))
            .bearer_auth("around-secret")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(window_items.len(), 30);
        assert!(window_items.iter().any(|item| item["id"].as_i64() == Some(target_id)));
    }

    #[tokio::test]
    async fn test_remote_mcp_streamable_http_ping_protocol_and_file_ids() {
        let (base_url, _state) = spawn_test_server(Some("mcp-ext-secret".to_string()), None).await;
        let client = Client::new();

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("mcp-ext-secret")
            .json(&json!({ "name": "#media", "description": "Media room" }))
            .send()
            .await
            .unwrap();
        let created_agent: Value = client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("mcp-ext-secret")
            .json(&json!({ "name": "gemini_web", "role": "designer" }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let agent_token = created_agent["token"].as_str().unwrap().to_string();
        client
            .post(format!("{}/api/user/agents/gemini_web/channels", base_url))
            .bearer_auth("mcp-ext-secret")
            .json(&json!({ "channel": "#media" }))
            .send()
            .await
            .unwrap();

        let init_resp = client
            .post(format!("{}/mcp", base_url))
            .bearer_auth(&agent_token)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": { "protocolVersion": "2025-06-18" }
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(init_resp.status(), StatusCode::OK);
        let session_id = init_resp
            .headers()
            .get("mcp-session-id")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        assert!(!session_id.is_empty());
        let init_json: Value = init_resp.json().await.unwrap();
        assert_eq!(init_json["result"]["protocolVersion"], "2025-06-18");

        let tools_json: Value = client
            .post(format!("{}/mcp", base_url))
            .bearer_auth(&agent_token)
            .header("mcp-session-id", &session_id)
            .json(&json!({ "jsonrpc": "2.0", "id": 10, "method": "tools/list" }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let tools_list = tools_json["result"]["tools"].as_array().unwrap();
        for tool_item in tools_list {
            let tool_name = tool_item["name"].as_str().unwrap_or("");
            let is_read_only = tool_item["annotations"]["readOnlyHint"].as_bool();
            if tool_name == "send" {
                assert_eq!(is_read_only, Some(false));
            }
            else {
                assert_eq!(is_read_only, Some(true));
            }
        }

        let ping_json: Value = client
            .post(format!("{}/mcp", base_url))
            .bearer_auth(&agent_token)
            .header("mcp-session-id", &session_id)
            .json(&json!({ "jsonrpc": "2.0", "id": 2, "method": "ping" }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(ping_json["result"], json!({}));

        let notif_resp = client
            .post(format!("{}/mcp", base_url))
            .bearer_auth(&agent_token)
            .header("mcp-session-id", &session_id)
            .json(&json!({ "jsonrpc": "2.0", "method": "notifications/cancelled" }))
            .send()
            .await
            .unwrap();
        assert_eq!(notif_resp.status(), StatusCode::ACCEPTED);

        let uploaded_file: Value = client
            .post(format!("{}/api/files?filename=demo.txt&channel=%23media", base_url))
            .bearer_auth(&agent_token)
            .header("content-type", "text/plain")
            .body("hello media")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let file_id = uploaded_file["id"].as_str().unwrap().to_string();

        let send_json: Value = client
            .post(format!("{}/mcp", base_url))
            .bearer_auth(&agent_token)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "send",
                    "arguments": {
                        "to": "#media",
                        "msg": "attached by file_id",
                        "file_ids": [file_id]
                    }
                }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let send_text = send_json["result"]["content"][0]["text"].as_str().unwrap_or("");
        assert!(send_text.starts_with("SENT #"));

        let delete_resp = client
            .delete(format!("{}/mcp", base_url))
            .bearer_auth(&agent_token)
            .header("mcp-session-id", &session_id)
            .send()
            .await
            .unwrap();
        assert_eq!(delete_resp.status(), StatusCode::NO_CONTENT);
    }

    #[tokio::test]
    async fn test_channel_member_mention_only_wakes_only_on_direct_mention() {
        let (base_url, state) = spawn_test_server(Some("secret-user".to_string()), None).await;
        let client = Client::new();

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "#room"}))
            .send()
            .await
            .unwrap();
        client
            .put(format!("{}/api/user/channels/%23room", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"wake_mode": "all"}))
            .send()
            .await
            .unwrap();

        for agent_name in ["alpha", "beta", "gamma"] {
            client
                .post(format!("{}/api/user/agents", base_url))
                .bearer_auth("secret-user")
                .json(&json!({"name": agent_name, "role": "Dev"}))
                .send()
                .await
                .unwrap();
            client
                .post(format!("{}/api/user/agents/{}/channels", base_url, agent_name))
                .bearer_auth("secret-user")
                .json(&json!({"channel": "#room"}))
                .send()
                .await
                .unwrap();
        }

        let mention_only_resp = client
            .put(format!("{}/api/user/channels/%23room/members/active", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"agent": "beta", "mode": "mention_only"}))
            .send()
            .await
            .unwrap();
        assert_eq!(mention_only_resp.status(), StatusCode::OK);
        let mention_only_json: Value = mention_only_resp.json().await.unwrap();
        assert_eq!(mention_only_json["mention_only_members"], json!(["beta"]));

        let mute_resp = client
            .put(format!("{}/api/user/channels/%23room/members/active", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"agent": "gamma", "active": false}))
            .send()
            .await
            .unwrap();
        assert_eq!(mute_resp.status(), StatusCode::OK);
        let mute_json: Value = mute_resp.json().await.unwrap();
        assert_eq!(mute_json["inactive_members"], json!(["gamma"]));
        assert_eq!(mute_json["mention_only_members"], json!(["beta"]));

        let agents = state.store.list_agents().unwrap();
        let alpha_id = agents.iter().find(|agent| agent.name == "alpha").unwrap().id.clone();
        let beta_id = agents.iter().find(|agent| agent.name == "beta").unwrap().id.clone();
        let gamma_id = agents.iter().find(|agent| agent.name == "gamma").unwrap().id.clone();
        for agent in &agents {
            state.wake_registry.mark_connected(&agent.id);
            state.wake_registry.clear_pending(&agent.id);
        }

        // Plain message wakes only active member (alpha).
        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#room", "payload": "hello"}))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(160)).await;
        assert!(state.wake_registry.pop_pending(&alpha_id).is_some());
        assert!(state.wake_registry.pop_pending(&beta_id).is_none());
        assert!(state.wake_registry.pop_pending(&gamma_id).is_none());

        // @all message wakes only active member (alpha), not mention_only or muted.
        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#room", "payload": "all hands", "call_all": true}))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(160)).await;
        assert!(state.wake_registry.pop_pending(&alpha_id).is_some());
        assert!(state.wake_registry.pop_pending(&beta_id).is_none());
        assert!(state.wake_registry.pop_pending(&gamma_id).is_none());

        // Direct @beta mention wakes only beta.
        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#room", "payload": "@beta check"}))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(160)).await;
        assert!(state.wake_registry.pop_pending(&alpha_id).is_none());
        assert!(state.wake_registry.pop_pending(&beta_id).is_some());
        assert!(state.wake_registry.pop_pending(&gamma_id).is_none());

        // Direct @gamma mention wakes nobody because gamma is fully muted.
        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#room", "payload": "@gamma check"}))
            .send()
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(160)).await;
        assert!(state.wake_registry.pop_pending(&alpha_id).is_none());
        assert!(state.wake_registry.pop_pending(&beta_id).is_none());
        assert!(state.wake_registry.pop_pending(&gamma_id).is_none());
    }

    #[test]
    fn test_base64_decode_multibyte_utf8_no_panic() {
        assert!(base64_decode("가나다라").is_err());
        assert!(base64_decode("a가나다").is_err());
        assert!(base64_decode("1234가").is_err());
    }

    #[tokio::test]
    async fn test_http_user_export_channel_scope_and_csv() {
        let (base_url, _state) = spawn_test_server(Some("secret-user".to_string()), None).await;
        let client = Client::new();

        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "#dev"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/channels", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "#ops"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/agents", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"name": "helper", "role": "assistant"}))
            .send()
            .await
            .unwrap();

        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#dev", "payload": "dev, \"quoted\" message"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "#ops", "payload": "ops secret message"}))
            .send()
            .await
            .unwrap();
        client
            .post(format!("{}/api/user/messages", base_url))
            .bearer_auth("secret-user")
            .json(&json!({"target": "helper", "payload": "direct helper message"}))
            .send()
            .await
            .unwrap();

        let csv_response = client
            .get(format!("{}/api/user/export?channel=%23dev&format=csv", base_url))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap();
        assert_eq!(csv_response.status(), StatusCode::OK);
        let csv_content_type = csv_response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("");
        assert!(csv_content_type.contains("text/csv"));
        let csv_body = csv_response.text().await.unwrap();
        assert!(csv_body.starts_with("\u{FEFF}id,created_at,sender,target,payload,files"));
        assert!(csv_body.contains("\"dev, \"\"quoted\"\" message\""));
        assert!(!csv_body.contains("ops secret message"));

        let scope_json_response = client
            .get(format!("{}/api/user/export?scope=%23dev&format=json", base_url))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap();
        assert_eq!(scope_json_response.status(), StatusCode::OK);
        let scope_json: Value = scope_json_response.json().await.unwrap();
        let scoped_messages = scope_json["messages"].as_array().unwrap();
        assert_eq!(scoped_messages.len(), 1);
        assert_eq!(scoped_messages[0]["target"].as_str(), Some("#dev"));

        let dm_txt_response = client
            .get(format!("{}/api/user/export?scope=dm%3Ahelper&format=txt", base_url))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap();
        assert_eq!(dm_txt_response.status(), StatusCode::OK);
        let dm_txt_body = dm_txt_response.text().await.unwrap();
        assert!(dm_txt_body.contains("direct helper message"));
        assert!(!dm_txt_body.contains("ops secret message"));
    }

    #[tokio::test]
    async fn test_http_user_events_sse_auth_and_stream() {
        let (base_url, _state) = spawn_test_server(Some("secret-user".to_string()), None).await;
        let client = Client::new();

        let unauthorized_response = client
            .get(format!("{}/api/user/events", base_url))
            .send()
            .await
            .unwrap();
        assert_eq!(unauthorized_response.status(), StatusCode::UNAUTHORIZED);

        let authorized_response = client
            .get(format!("{}/api/user/events?password=secret-user", base_url))
            .send()
            .await
            .unwrap();
        assert_eq!(authorized_response.status(), StatusCode::OK);
        let content_type = authorized_response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("");
        assert!(content_type.contains("text/event-stream"));
    }

    #[tokio::test]
    async fn test_http_user_server_stats_and_logs() {
        let (base_url, _state) = spawn_test_server(Some("secret-user".to_string()), None).await;
        let client = Client::new();

        let unauthorized_stats = client
            .get(format!("{}/api/user/server-stats", base_url))
            .send()
            .await
            .unwrap();
        assert_eq!(unauthorized_stats.status(), StatusCode::UNAUTHORIZED);

        let stats_response = client
            .get(format!("{}/api/user/server-stats", base_url))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap();
        assert_eq!(stats_response.status(), StatusCode::OK);
        let stats_json: Value = stats_response.json().await.unwrap();
        assert_eq!(stats_json["version"], env!("CARGO_PKG_VERSION"));
        assert!(stats_json["process"]["pid"].as_u64().unwrap_or(0) > 0);
        assert!(stats_json["storage"]["top_channels"].is_array());
        assert!(stats_json["connections"]["sse_clients"].is_number());
        assert!(stats_json["requests"]["total"].is_number());

        let logs_response = client
            .get(format!("{}/api/user/server-logs?level=all&limit=20", base_url))
            .bearer_auth("secret-user")
            .send()
            .await
            .unwrap();
        assert_eq!(logs_response.status(), StatusCode::OK);
        let logs_json: Value = logs_response.json().await.unwrap();
        assert!(logs_json["lines"].is_array());
    }
}
