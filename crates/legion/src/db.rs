use crate::segment::{
    MessageIndexEntry, SegmentMemoryStats, SegmentStore, StoredMessage, DEFAULT_SEGMENT_MAX_BYTES,
};
use aes_gcm::aead::{Aead, AeadCore, KeyInit, OsRng, Payload};
use aes_gcm::{Aes256Gcm, Key, Nonce};
use chrono::{DateTime, Local, NaiveDate, NaiveDateTime, TimeZone, Utc};
use rusqlite::ffi;
use rusqlite::serialize::OwnedData;
use rusqlite::{params, Connection, DatabaseName};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fs;
use std::io::{Cursor, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use uuid::Uuid;

const DB_MAGIC: &[u8; 6] = b"LGNDB1";
const FILE_MAGIC: &[u8; 6] = b"LGNAT1";
const FILE_CHUNKED_MAGIC: &[u8; 6] = b"LGNAT2";
const NONCE_LEN: usize = 12;
pub const MAX_FILE_BYTES: usize = 25 * 1024 * 1024;
pub const MAX_UPLOAD_CHUNK_BYTES: usize = 16 * 1024 * 1024;
pub const DEFAULT_UPLOAD_CHUNK_BYTES: usize = 8 * 1024 * 1024;
pub const DEFAULT_MAX_CHUNKED_FILE_BYTES: u64 = 1024 * 1024 * 1024;
pub const MAX_AVATAR_BYTES: usize = 5 * 1024 * 1024;
const CHUNK_SESSION_TTL_SECS: i64 = 2 * 60 * 60;
pub const CURRENT_SCHEMA_VERSION: &str = env!("CARGO_PKG_VERSION");
pub const SYSTEM_SENDER: &str = "system";
pub const DEFAULT_UNREAD_LIMIT: usize = 50;
const STREAM_BROADCAST: &str = "_broadcast";
const STREAM_DM: &str = "_dm";
const STREAM_MISC: &str = "_misc";

#[derive(Debug)]
pub enum StoreError {
    Validation(String),
    Forbidden(String),
    NotFound(String),
    SchemaMismatch(String),
    Crypto(String),
    Io(std::io::Error),
    Sqlite(rusqlite::Error),
}

impl fmt::Display for StoreError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StoreError::Validation(message) => {
                write!(formatter, "{}", message)
            }
            StoreError::Forbidden(message) => {
                write!(formatter, "{}", message)
            }
            StoreError::NotFound(message) => {
                write!(formatter, "{}", message)
            }
            StoreError::SchemaMismatch(message) => {
                write!(formatter, "{}", message)
            }
            StoreError::Crypto(message) => {
                write!(formatter, "{}", message)
            }
            StoreError::Io(error) => {
                write!(formatter, "{}", error)
            }
            StoreError::Sqlite(error) => {
                write!(formatter, "{}", error)
            }
        }
    }
}

impl std::error::Error for StoreError {}

impl From<rusqlite::Error> for StoreError {
    fn from(error: rusqlite::Error) -> Self {
        StoreError::Sqlite(error)
    }
}

impl From<std::io::Error> for StoreError {
    fn from(error: std::io::Error) -> Self {
        StoreError::Io(error)
    }
}

pub type StoreResult<T> = Result<T, StoreError>;

pub fn wake_mode_from_int(value: i64) -> String {
    match value {
        1 => "all".to_string(),
        2 => "user_only".to_string(),
        3 => "speakers".to_string(),
        4 => "call_only".to_string(),
        _ => "off".to_string(),
    }
}

pub fn parse_wake_mode_int(mode: &str) -> Option<i64> {
    let normalized = mode.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "off" | "none" | "0" => Some(0),
        "all" | "on" | "1" => Some(1),
        "user_only" | "user" | "human" | "2" => Some(2),
        "speakers" | "speaker" | "3" => Some(3),
        "call_only" | "call" | "targeted" | "4" => Some(4),
        _ => None,
    }
}

pub fn parse_agent_scope(raw: &str) -> Option<&'static str> {
    let normalized = raw.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "shared" | "channel" | "channels" | "" => Some("shared"),
        "workspace" | "all" | "global" => Some("workspace"),
        _ => None,
    }
}

fn default_true() -> bool {
    true
}

fn default_shared_scope() -> String {
    "shared".to_string()
}

fn is_false(value: &bool) -> bool {
    !*value
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceInfo {
    pub id: String,
    pub name: String,
    pub description: String,
    #[serde(default)]
    pub color: String,
    #[serde(default)]
    pub has_avatar: bool,
    #[serde(default)]
    pub avatar_updated_at: String,
    #[serde(default)]
    pub sort_order: i64,
    #[serde(default)]
    pub agent_count: i64,
    #[serde(default)]
    pub channel_count: i64,
    #[serde(default)]
    pub unread_count: i64,
    #[serde(default)]
    pub created_at: String,
}

#[derive(Debug, Clone, Default)]
pub struct WorkspaceUpdateFields<'a> {
    pub name: Option<&'a str>,
    pub description: Option<&'a str>,
    pub color: Option<&'a str>,
    pub sort_order: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentInfo {
    #[serde(default, skip_serializing)]
    pub id: String,
    #[serde(default)]
    pub workspace_id: String,
    pub name: String,
    pub token: String,
    pub role: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub ai_type: String,
    #[serde(default)]
    pub provider: String,
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub effort: String,
    #[serde(default)]
    pub device_info: String,
    #[serde(default)]
    pub client_version: String,
    #[serde(default)]
    pub memo: String,
    #[serde(default)]
    pub has_avatar: bool,
    #[serde(default)]
    pub avatar_updated_at: String,
    #[serde(default = "default_true")]
    pub is_active: bool,
    #[serde(default)]
    pub color: String,
    #[serde(default = "default_shared_scope")]
    pub scope: String,
    #[serde(default)]
    pub inactive_channels: Vec<String>,
    #[serde(default)]
    pub created_at: String,
    #[serde(default)]
    pub sent_count: i64,
    #[serde(default)]
    pub last_recv_at: String,
    #[serde(default)]
    pub user_dm_unread: i64,
    pub channels: Vec<String>,
    #[serde(default)]
    pub channel_unread: HashMap<String, i64>,
    pub last_read_id: i64,
    pub last_seen: String,
    #[serde(default)]
    pub wake_url: String,
    #[serde(default)]
    pub auto_wake: bool,
    #[serde(default)]
    pub wake_mode: String,
    #[serde(default)]
    pub wake_connected: bool,
}

#[derive(Debug, Clone, Default)]
pub struct AgentUpdateFields<'a> {
    pub new_name: Option<&'a str>,
    pub role: Option<&'a str>,
    pub description: Option<&'a str>,
    pub ai_type: Option<&'a str>,
    pub provider: Option<&'a str>,
    pub model: Option<&'a str>,
    pub effort: Option<&'a str>,
    pub device_info: Option<&'a str>,
    pub memo: Option<&'a str>,
    pub is_active: Option<bool>,
    pub color: Option<&'a str>,
    pub scope: Option<&'a str>,
    pub wake_url: Option<&'a str>,
    pub wake_mode: Option<i64>,
}

#[derive(Debug, Clone, Default)]
pub struct ChannelUpdateFields<'a> {
    pub new_name: Option<&'a str>,
    pub description: Option<&'a str>,
    pub color: Option<&'a str>,
    pub topic: Option<&'a str>,
    pub memo: Option<&'a str>,
    pub wake_mode: Option<i64>,
    pub system_prompt: Option<&'a str>,
    pub speakers: Option<&'a [String]>,
    pub max_messages: Option<i64>,
    pub reset_message_limit: Option<bool>,
    pub is_active: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileInfo {
    pub id: String,
    pub message_id: Option<i64>,
    pub channel: String,
    pub uploader: String,
    pub name: String,
    pub mime_type: String,
    pub size_bytes: i64,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct ChannelStorageSummary {
    pub name: String,
    pub message_count: usize,
    pub segment_bytes: u64,
    pub file_count: usize,
    pub file_bytes: u64,
    pub total_bytes: u64,
}

#[derive(Debug, Clone, Default)]
pub struct HistoryQuery {
    pub channel: Option<String>,
    pub from: Option<String>,
    pub since: Option<String>,
    pub until: Option<String>,
    pub query: Option<String>,
    pub limit: Option<i64>,
    pub before: Option<i64>,
}

#[derive(Debug, Clone, Copy)]
pub enum UserMessageSearchScope<'a> {
    All,
    Inbox,
    Channel(&'a str),
    AgentDm(&'a str),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChannelInfo {
    #[serde(default, skip_serializing)]
    pub id: String,
    #[serde(default)]
    pub workspace_id: String,
    pub name: String,
    pub description: String,
    #[serde(default)]
    pub color: String,
    #[serde(default)]
    pub topic: String,
    #[serde(default)]
    pub memo: String,
    #[serde(default)]
    pub has_avatar: bool,
    #[serde(default)]
    pub avatar_updated_at: String,
    #[serde(default)]
    pub members: Vec<String>,
    #[serde(default)]
    pub inactive_members: Vec<String>,
    #[serde(default)]
    pub mention_only_members: Vec<String>,
    #[serde(default)]
    pub speakers: Vec<String>,
    #[serde(default)]
    pub auto_wake: bool,
    #[serde(default)]
    pub wake_mode: String,
    #[serde(default)]
    pub system_prompt: String,
    #[serde(default)]
    pub max_messages: i64,
    #[serde(default)]
    pub current_messages: i64,
    #[serde(default)]
    pub total_messages: i64,
    #[serde(default)]
    pub limit_reached: bool,
    #[serde(default = "default_true")]
    pub is_active: bool,
    #[serde(default)]
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserProfile {
    pub name: String,
    pub title: String,
    pub description: String,
    pub has_avatar: bool,
    pub avatar_updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplyPreview {
    pub id: i64,
    pub sender: String,
    pub target: String,
    pub payload_excerpt: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MessageRecord {
    pub id: i64,
    pub sender: String,
    pub target: String,
    pub payload: String,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<FileInfo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_preview: Option<ReplyPreview>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub call_targets: Vec<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub call_all: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub no_reply: bool,
}

#[derive(Debug, Clone, Default)]
pub struct MessageSendOptions<'a> {
    pub file_ids: &'a [String],
    pub reply_to: Option<i64>,
    pub call_targets: &'a [String],
    pub call_all: bool,
    pub no_reply: bool,
}

#[derive(Debug, Clone, Default)]
pub struct OwnedMessageSendOptions {
    pub file_ids: Vec<String>,
    pub reply_to: Option<i64>,
    pub call_targets: Vec<String>,
    pub call_all: bool,
    pub no_reply: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WakeConfig {
    pub webhook_url: String,
    pub webhook_token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkedUploadInitInfo {
    pub upload_id: String,
    pub chunk_size: usize,
    pub max_file_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkedUploadPartInfo {
    pub upload_id: String,
    pub chunk_index: u32,
    pub received_bytes: u64,
}

enum ChunkUploadSink {
    Disk {
        part_path: PathBuf,
        final_path: PathBuf,
        file: fs::File,
        key: [u8; 32],
    },
    Memory {
        buffer: Vec<u8>,
        key: [u8; 32],
    },
}

struct ChunkedUploadSession {
    upload_id: String,
    file_id: String,
    workspace_id: String,
    uploader: String,
    channel: String,
    filename: String,
    mime_type: String,
    expected_size: Option<u64>,
    next_chunk_index: u32,
    received_bytes: u64,
    created_epoch_secs: i64,
    sink: ChunkUploadSink,
}

pub enum FilePayloadReader {
    Buffered(Option<Vec<u8>>),
    EncryptedChunks {
        reader: Box<dyn Read + Send>,
        key: [u8; 32],
        next_chunk_index: u32,
        finished: bool,
    },
}

impl FilePayloadReader {
    pub fn read_next_chunk(&mut self) -> StoreResult<Option<Vec<u8>>> {
        match self {
            FilePayloadReader::Buffered(slot) => Ok(slot.take()),
            FilePayloadReader::EncryptedChunks {
                reader,
                key,
                next_chunk_index,
                finished,
            } => {
                if *finished {
                    return Ok(None);
                }
                let Some(plaintext) =
                    decrypt_next_chunk_from_reader(reader, key, *next_chunk_index)?
                else {
                    *finished = true;
                    return Ok(None);
                };
                *next_chunk_index = next_chunk_index
                    .checked_add(1)
                    .ok_or_else(|| StoreError::Crypto("chunk index overflow".to_string()))?;
                Ok(Some(plaintext))
            }
        }
    }
}

#[derive(Clone)]
struct PersistenceConfig {
    db_path: PathBuf,
    files_dir: PathBuf,
    avatars_dir: PathBuf,
    key: [u8; 32],
}

#[derive(Clone)]
pub struct Store {
    connection: Arc<Mutex<Connection>>,
    segments: Arc<SegmentStore>,
    persistence: Option<PersistenceConfig>,
    memory_files: Arc<Mutex<HashMap<String, Vec<u8>>>>,
    memory_avatars: Arc<Mutex<HashMap<String, (String, Vec<u8>)>>>,
    upload_sessions: Arc<Mutex<HashMap<String, Arc<Mutex<ChunkedUploadSession>>>>>,
    max_chunked_file_bytes: Arc<AtomicU64>,
}

fn lock_mutex_recover<'a, T>(
    mutex: &'a Mutex<T>,
    label: &str,
) -> std::sync::MutexGuard<'a, T> {
    match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => {
            eprintln!("[legion] WARNING: recovered poisoned mutex ({})", label);
            poisoned.into_inner()
        }
    }
}

impl Store {
    fn lock_connection(&self) -> std::sync::MutexGuard<'_, Connection> {
        lock_mutex_recover(&self.connection, "db.connection")
    }

    fn lock_memory_files(&self) -> std::sync::MutexGuard<'_, HashMap<String, Vec<u8>>> {
        lock_mutex_recover(&self.memory_files, "db.memory_files")
    }

    fn lock_memory_avatars(&self) -> std::sync::MutexGuard<'_, HashMap<String, (String, Vec<u8>)>> {
        lock_mutex_recover(&self.memory_avatars, "db.memory_avatars")
    }

    fn lock_upload_sessions(
        &self,
    ) -> std::sync::MutexGuard<'_, HashMap<String, Arc<Mutex<ChunkedUploadSession>>>> {
        lock_mutex_recover(&self.upload_sessions, "db.upload_sessions")
    }

    #[cfg(test)]
    pub fn open_memory() -> StoreResult<Self> {
        let connection = Connection::open_in_memory()?;
        connection.execute_batch("PRAGMA foreign_keys = ON;")?;
        Self::ensure_schema(&connection)?;
        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
            segments: Arc::new(SegmentStore::open_memory()),
            persistence: None,
            memory_files: Arc::new(Mutex::new(HashMap::new())),
            memory_avatars: Arc::new(Mutex::new(HashMap::new())),
            upload_sessions: Arc::new(Mutex::new(HashMap::new())),
            max_chunked_file_bytes: Arc::new(AtomicU64::new(DEFAULT_MAX_CHUNKED_FILE_BYTES)),
        })
    }

    pub fn open_encrypted(data_dir: &str, key_path: Option<&str>) -> StoreResult<Self> {
        Self::open_encrypted_with_segment_bytes(data_dir, key_path, DEFAULT_SEGMENT_MAX_BYTES)
    }

    fn is_supported_gen7_schema_version(version: &str) -> bool {
        matches!(
            version.trim(),
            "0.3.6" | "0.3.7" | "0.3.8" | "0.3.9" | "0.3.10" | "0.3.11" | "0.3.12" | "0.3.13" | CURRENT_SCHEMA_VERSION
        )
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn open_encrypted_with_segment_bytes(
        data_dir: &str,
        key_path: Option<&str>,
        max_segment_bytes: u64,
    ) -> StoreResult<Self> {
        let data_path = PathBuf::from(data_dir);
        fs::create_dir_all(&data_path)?;

        let key_file_path = match key_path.map(str::trim).filter(|value| !value.is_empty()) {
            Some(custom_path) => PathBuf::from(custom_path),
            None => data_path.join("legion.key"),
        };
        let db_file_path = data_path.join("legion.db");
        let files_dir = data_path.join("files");
        let avatars_dir = data_path.join("avatars");
        let channels_dir = data_path.join("channels");

        let key = load_or_create_key(&key_file_path)?;
        let persistence = PersistenceConfig {
            db_path: db_file_path.clone(),
            files_dir,
            avatars_dir,
            key,
        };

        let mut connection = Connection::open_in_memory()?;
        if db_file_path.exists() {
            let encrypted_bytes = fs::read(&db_file_path)?;
            let plaintext = decrypt_database_bytes(&key, &encrypted_bytes)?;
            if !plaintext.is_empty() {
                let byte_length = plaintext.len();
                let raw_pointer = unsafe { ffi::sqlite3_malloc64(byte_length as u64) } as *mut u8;
                let Some(non_null_pointer) = NonNull::new(raw_pointer) else {
                    return Err(StoreError::Crypto(
                        "failed to allocate sqlite memory buffer".to_string(),
                    ));
                };
                unsafe {
                    std::ptr::copy_nonoverlapping(plaintext.as_ptr(), raw_pointer, byte_length);
                }
                let owned_data = unsafe { OwnedData::from_raw_nonnull(non_null_pointer, byte_length) };
                connection.deserialize(DatabaseName::Main, owned_data, false)?;
            }
            connection.execute_batch("PRAGMA foreign_keys = ON;")?;
            let needs_version_stamp = Self::verify_existing_schema(&connection, &data_path)?;
            if needs_version_stamp {
                connection.execute(
                    "INSERT OR REPLACE INTO settings (key, value) VALUES ('schema_version', ?1)",
                    params![CURRENT_SCHEMA_VERSION],
                )?;
                save_locked(&connection, &persistence)?;
            }
        }
        else {
            connection.execute_batch("PRAGMA foreign_keys = ON;")?;
            Self::ensure_schema(&connection)?;
            save_locked(&connection, &persistence)?;
        }

        // Open channel segment logs only after the index DB key and schema version are verified.
        let segments = SegmentStore::open_disk(channels_dir, key, max_segment_bytes)?;
        let uploads_dir = persistence.files_dir.join("uploads");
        if uploads_dir.exists() {
            if let Ok(entries) = fs::read_dir(&uploads_dir) {
                for entry in entries.flatten() {
                    let entry_path = entry.path();
                    if entry_path.extension().and_then(|value| value.to_str()) == Some("part") {
                        let _ = fs::remove_file(entry_path);
                    }
                }
            }
        }

        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
            segments: Arc::new(segments),
            persistence: Some(persistence),
            memory_files: Arc::new(Mutex::new(HashMap::new())),
            memory_avatars: Arc::new(Mutex::new(HashMap::new())),
            upload_sessions: Arc::new(Mutex::new(HashMap::new())),
            max_chunked_file_bytes: Arc::new(AtomicU64::new(DEFAULT_MAX_CHUNKED_FILE_BYTES)),
        })
    }

    pub fn set_max_chunked_file_bytes(&self, max_bytes: u64) {
        let clamped = max_bytes.max(MAX_FILE_BYTES as u64);
        self.max_chunked_file_bytes.store(clamped, Ordering::Relaxed);
    }

    pub fn max_chunked_file_bytes(&self) -> u64 {
        self.max_chunked_file_bytes.load(Ordering::Relaxed)
    }

    fn verify_existing_schema(connection: &Connection, data_path: &Path) -> StoreResult<bool> {
        let has_settings: bool = connection
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'settings'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .map(|count| count > 0)?;

        let found_version = if has_settings {
            connection
                .query_row(
                    "SELECT value FROM settings WHERE key = 'schema_version'",
                    [],
                    |row| row.get::<_, String>(0),
                )
                .ok()
        }
        else {
            None
        };

        let is_supported_version = found_version
            .as_deref()
            .map(Self::is_supported_gen7_schema_version)
            .unwrap_or(false);

        let columns_present = if is_supported_version {
            let has_workspaces_table: bool = connection
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'workspaces'",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .map(|count| count > 0)?;
            let workspace_count: i64 = if has_workspaces_table {
                connection
                    .query_row("SELECT COUNT(*) FROM workspaces", [], |row| row.get(0))
                    .unwrap_or(0)
            }
            else {
                0
            };
            let mut agent_stmt = connection.prepare("PRAGMA table_info(\"agents\")")?;
            let agent_cols: Vec<String> = agent_stmt
                .query_map([], |row| row.get(1))?
                .collect::<rusqlite::Result<Vec<String>>>()?;
            let mut channel_stmt = connection.prepare("PRAGMA table_info(\"channels\")")?;
            let channel_cols: Vec<String> = channel_stmt
                .query_map([], |row| row.get(1))?
                .collect::<rusqlite::Result<Vec<String>>>()?;
            let mut member_stmt = connection.prepare("PRAGMA table_info(\"channel_members\")")?;
            let member_cols: Vec<String> = member_stmt
                .query_map([], |row| row.get(1))?
                .collect::<rusqlite::Result<Vec<String>>>()?;
            let mut file_stmt = connection.prepare("PRAGMA table_info(\"files\")")?;
            let file_cols: Vec<String> = file_stmt
                .query_map([], |row| row.get(1))?
                .collect::<rusqlite::Result<Vec<String>>>()?;
            has_workspaces_table
                && workspace_count > 0
                && agent_cols.iter().any(|c| c == "ai_type")
                && agent_cols.iter().any(|c| c == "is_active")
                && agent_cols.iter().any(|c| c == "color")
                && agent_cols.iter().any(|c| c == "scope")
                && agent_cols.iter().any(|c| c == "workspace_id")
                && agent_cols.iter().any(|c| c == "client_version")
                && channel_cols.iter().any(|c| c == "max_messages")
                && channel_cols.iter().any(|c| c == "color")
                && channel_cols.iter().any(|c| c == "topic")
                && channel_cols.iter().any(|c| c == "memo")
                && channel_cols.iter().any(|c| c == "avatar_updated_at")
                && channel_cols.iter().any(|c| c == "workspace_id")
                && member_cols.iter().any(|c| c == "can_wake")
                && member_cols.iter().any(|c| c == "is_active")
                && file_cols.iter().any(|c| c == "workspace_id")
        }
        else {
            false
        };

        if !columns_present {
            let detected_label = found_version.unwrap_or_else(|| "<=0.3.3 (unversioned)".to_string());
            return Err(StoreError::SchemaMismatch(format!(
                "DB 스키마 버전이 서버 버전(v{})과 일치하지 않습니다 (감지됨: {}). 서버를 시작하기 전에 마이그레이터를 실행하세요: recension --data-dir {}",
                CURRENT_SCHEMA_VERSION,
                detected_label,
                data_path.display()
            )));
        }

        Ok(found_version.as_deref() != Some(CURRENT_SCHEMA_VERSION))
    }

    fn ensure_schema(connection: &Connection) -> rusqlite::Result<()> {
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS workspaces (
                 id TEXT PRIMARY KEY,
                 name TEXT NOT NULL UNIQUE,
                 description TEXT NOT NULL DEFAULT '',
                 color TEXT NOT NULL DEFAULT '',
                 avatar_updated_at TEXT NOT NULL DEFAULT '',
                 sort_order INTEGER NOT NULL DEFAULT 0,
                 created_at TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS agents (
                 id TEXT PRIMARY KEY,
                 workspace_id TEXT NOT NULL DEFAULT '',
                 name TEXT NOT NULL,
                 token TEXT NOT NULL UNIQUE,
                 role TEXT NOT NULL DEFAULT '',
                 description TEXT NOT NULL DEFAULT '',
                 ai_type TEXT NOT NULL DEFAULT '',
                 provider TEXT NOT NULL DEFAULT '',
                 model TEXT NOT NULL DEFAULT '',
                 effort TEXT NOT NULL DEFAULT '',
                 device_info TEXT NOT NULL DEFAULT '',
                 client_version TEXT NOT NULL DEFAULT '',
                 memo TEXT NOT NULL DEFAULT '',
                 avatar_updated_at TEXT NOT NULL DEFAULT '',
                 is_active INTEGER NOT NULL DEFAULT 1,
                 color TEXT NOT NULL DEFAULT '',
                 scope TEXT NOT NULL DEFAULT 'shared',
                 created_at TEXT NOT NULL DEFAULT '',
                 sent_count INTEGER NOT NULL DEFAULT 0,
                 last_recv_at TEXT NOT NULL DEFAULT '',
                 last_read_id INTEGER NOT NULL DEFAULT 0,
                 last_seen TEXT NOT NULL,
                 wake_url TEXT NOT NULL DEFAULT '',
                 auto_wake INTEGER NOT NULL DEFAULT 0,
                 UNIQUE(workspace_id, name)
             );
             CREATE TABLE IF NOT EXISTS channels (
                 id TEXT PRIMARY KEY,
                 workspace_id TEXT NOT NULL DEFAULT '',
                 name TEXT NOT NULL,
                 description TEXT NOT NULL DEFAULT '',
                 color TEXT NOT NULL DEFAULT '',
                 topic TEXT NOT NULL DEFAULT '',
                 memo TEXT NOT NULL DEFAULT '',
                 avatar_updated_at TEXT NOT NULL DEFAULT '',
                 system_prompt TEXT NOT NULL DEFAULT '',
                 auto_wake INTEGER NOT NULL DEFAULT 0,
                 max_messages INTEGER NOT NULL DEFAULT 0,
                 limit_baseline_count INTEGER NOT NULL DEFAULT 0,
                 created_at TEXT NOT NULL,
                 UNIQUE(workspace_id, name)
             );
             CREATE TABLE IF NOT EXISTS channel_members (
                 channel_id TEXT NOT NULL,
                 agent_id TEXT NOT NULL,
                 last_read_id INTEGER NOT NULL DEFAULT 0,
                 can_wake INTEGER NOT NULL DEFAULT 0,
                 is_active INTEGER NOT NULL DEFAULT 1,
                 PRIMARY KEY (channel_id, agent_id),
                 FOREIGN KEY (channel_id) REFERENCES channels(id) ON DELETE CASCADE,
                 FOREIGN KEY (agent_id) REFERENCES agents(id) ON DELETE CASCADE
             );
             CREATE TABLE IF NOT EXISTS settings (
                 key TEXT PRIMARY KEY,
                 value TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS files (
                 id TEXT PRIMARY KEY,
                 workspace_id TEXT NOT NULL DEFAULT '',
                 name TEXT NOT NULL,
                 mime_type TEXT NOT NULL,
                 size_bytes INTEGER NOT NULL,
                 uploader TEXT NOT NULL,
                 channel TEXT NOT NULL DEFAULT '',
                 message_id INTEGER,
                 created_at TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS idx_files_message_id ON files(message_id);
             CREATE INDEX IF NOT EXISTS idx_files_channel ON files(channel);
             CREATE INDEX IF NOT EXISTS idx_files_workspace_id ON files(workspace_id);",
        )?;
        let workspace_count: i64 = connection.query_row(
            "SELECT COUNT(*) FROM workspaces",
            [],
            |row| row.get(0),
        )?;
        if workspace_count == 0 {
            let stored_name: String = connection
                .query_row(
                    "SELECT value FROM settings WHERE key = 'legion_name'",
                    [],
                    |row| row.get(0),
                )
                .unwrap_or_default();
            let trimmed_name = stored_name.trim();
            let default_name = if trimmed_name.is_empty() {
                "Legion".to_string()
            }
            else {
                trimmed_name.to_string()
            };
            let default_desc: String = connection
                .query_row(
                    "SELECT value FROM settings WHERE key = 'legion_description'",
                    [],
                    |row| row.get(0),
                )
                .unwrap_or_default();
            let default_ws_id = generate_workspace_id();
            let now = Utc::now().to_rfc3339();
            connection.execute(
                "INSERT INTO workspaces (id, name, description, color, avatar_updated_at, sort_order, created_at)
                 VALUES (?1, ?2, ?3, '', '', 0, ?4)",
                params![default_ws_id, default_name, default_desc.trim(), now],
            )?;
            connection.execute(
                "INSERT OR REPLACE INTO settings (key, value) VALUES ('default_workspace_id', ?1)",
                params![default_ws_id],
            )?;
        }
        connection.execute(
            "INSERT OR REPLACE INTO settings (key, value) VALUES ('schema_version', ?1)",
            params![CURRENT_SCHEMA_VERSION],
        )?;
        Ok(())
    }

    fn persist_locked(&self, connection: &Connection) -> StoreResult<()> {
        if let Some(persistence) = &self.persistence {
            save_locked(connection, persistence)?;
        }
        Ok(())
    }

    fn default_workspace_id_locked(&self, connection: &Connection) -> StoreResult<String> {
        let configured: Option<String> = connection
            .query_row(
                "SELECT value FROM settings WHERE key = 'default_workspace_id'",
                [],
                |row| row.get(0),
            )
            .ok();
        if let Some(ws_id) = configured.map(|value| value.trim().to_string()).filter(|value| !value.is_empty()) {
            let exists = connection
                .query_row(
                    "SELECT 1 FROM workspaces WHERE id = ?1",
                    params![ws_id],
                    |row| row.get::<_, i64>(0),
                )
                .is_ok();
            if exists {
                return Ok(ws_id);
            }
        }
        let fallback: Option<String> = connection
            .query_row(
                "SELECT id FROM workspaces ORDER BY sort_order ASC, created_at ASC LIMIT 1",
                [],
                |row| row.get(0),
            )
            .ok();
        fallback.ok_or_else(|| StoreError::NotFound("no workspace configured".to_string()))
    }

    fn resolve_workspace_id_locked(
        &self,
        connection: &Connection,
        workspace_id: Option<&str>,
    ) -> StoreResult<String> {
        if let Some(trimmed) = workspace_id.map(str::trim).filter(|value| !value.is_empty()) {
            let exists = connection
                .query_row(
                    "SELECT 1 FROM workspaces WHERE id = ?1",
                    params![trimmed],
                    |row| row.get::<_, i64>(0),
                )
                .is_ok();
            if !exists {
                return Err(StoreError::NotFound("workspace not found".to_string()));
            }
            return Ok(trimmed.to_string());
        }
        self.default_workspace_id_locked(connection)
    }

    pub fn default_workspace_id(&self) -> StoreResult<String> {
        let connection = self.lock_connection();
        self.default_workspace_id_locked(&connection)
    }

    pub fn resolve_workspace_id(&self, workspace_id: Option<&str>) -> StoreResult<String> {
        let connection = self.lock_connection();
        self.resolve_workspace_id_locked(&connection, workspace_id)
    }

    fn get_workspace_locked(&self, connection: &Connection, workspace_id: &str) -> StoreResult<WorkspaceInfo> {
        let row_data = connection.query_row(
            "SELECT id, name, description, color, avatar_updated_at, sort_order, created_at
             FROM workspaces WHERE id = ?1",
            params![workspace_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, String>(6)?,
                ))
            },
        );
        let (id, name, description, color, avatar_updated_at, sort_order, created_at) = match row_data {
            Ok(data) => data,
            Err(rusqlite::Error::QueryReturnedNoRows) => {
                return Err(StoreError::NotFound("workspace not found".to_string()));
            }
            Err(error) => {
                return Err(StoreError::Sqlite(error));
            }
        };
        let agent_count: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM agents WHERE workspace_id = ?1",
                params![id],
                |row| row.get(0),
            )
            .unwrap_or(0);
        let channel_count: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM channels WHERE workspace_id = ?1",
                params![id],
                |row| row.get(0),
            )
            .unwrap_or(0);
        let unread_count = self
            .count_user_inbox_unread_in_workspace_locked(connection, &id)
            .unwrap_or(0);
        let has_avatar = !avatar_updated_at.trim().is_empty();
        Ok(WorkspaceInfo {
            id,
            name,
            description,
            color,
            has_avatar,
            avatar_updated_at,
            sort_order,
            agent_count,
            channel_count,
            unread_count,
            created_at,
        })
    }

    pub fn list_workspaces(&self) -> StoreResult<Vec<WorkspaceInfo>> {
        let connection = self.lock_connection();
        let mut statement = connection.prepare(
            "SELECT id FROM workspaces ORDER BY sort_order ASC, created_at ASC",
        )?;
        let ids: rusqlite::Result<Vec<String>> = statement.query_map([], |row| row.get(0))?.collect();
        let mut workspaces = Vec::new();
        for workspace_id in ids? {
            workspaces.push(self.get_workspace_locked(&connection, &workspace_id)?);
        }
        Ok(workspaces)
    }

    pub fn get_workspace(&self, workspace_id: &str) -> StoreResult<WorkspaceInfo> {
        let connection = self.lock_connection();
        self.get_workspace_locked(&connection, workspace_id.trim())
    }

    pub fn create_workspace(
        &self,
        raw_name: &str,
        description: &str,
        color: Option<&str>,
    ) -> StoreResult<WorkspaceInfo> {
        let trimmed_name = raw_name.trim();
        if trimmed_name.is_empty() {
            return Err(StoreError::Validation(
                "workspace name cannot be empty".to_string(),
            ));
        }
        let resolved_color = match color {
            Some(raw_color) => {
                let trimmed = raw_color.trim();
                if trimmed.len() > 32 {
                    return Err(StoreError::Validation(
                        "workspace color exceeds 32 characters".to_string(),
                    ));
                }
                trimmed.to_string()
            }
            None => String::new(),
        };
        let connection = self.lock_connection();
        let duplicate = connection
            .query_row(
                "SELECT 1 FROM workspaces WHERE name = ?1",
                params![trimmed_name],
                |row| row.get::<_, i64>(0),
            )
            .is_ok();
        if duplicate {
            return Err(StoreError::Validation(
                "workspace name already exists".to_string(),
            ));
        }
        let next_order: i64 = connection
            .query_row(
                "SELECT COALESCE(MAX(sort_order), -1) + 1 FROM workspaces",
                [],
                |row| row.get(0),
            )
            .unwrap_or(0);
        let workspace_id = generate_workspace_id();
        let now = Utc::now().to_rfc3339();
        connection.execute(
            "INSERT INTO workspaces (id, name, description, color, avatar_updated_at, sort_order, created_at)
             VALUES (?1, ?2, ?3, ?4, '', ?5, ?6)",
            params![
                workspace_id,
                trimmed_name,
                description.trim(),
                resolved_color,
                next_order,
                now
            ],
        )?;
        self.persist_locked(&connection)?;
        self.get_workspace_locked(&connection, &workspace_id)
    }

    pub fn update_workspace(
        &self,
        workspace_id: &str,
        fields: WorkspaceUpdateFields<'_>,
    ) -> StoreResult<WorkspaceInfo> {
        let connection = self.lock_connection();
        let existing = self.get_workspace_locked(&connection, workspace_id.trim())?;
        let resolved_name = match fields.name {
            Some(raw_name) => {
                let trimmed = raw_name.trim();
                if trimmed.is_empty() {
                    return Err(StoreError::Validation(
                        "workspace name cannot be empty".to_string(),
                    ));
                }
                if trimmed != existing.name {
                    let duplicate = connection
                        .query_row(
                            "SELECT 1 FROM workspaces WHERE name = ?1 AND id != ?2",
                            params![trimmed, existing.id],
                            |row| row.get::<_, i64>(0),
                        )
                        .is_ok();
                    if duplicate {
                        return Err(StoreError::Validation(
                            "workspace name already exists".to_string(),
                        ));
                    }
                }
                trimmed.to_string()
            }
            None => existing.name.clone(),
        };
        let resolved_description = fields
            .description
            .map(|value| value.trim().to_string())
            .unwrap_or(existing.description);
        let resolved_color = match fields.color {
            Some(raw_color) => {
                let trimmed = raw_color.trim();
                if trimmed.len() > 32 {
                    return Err(StoreError::Validation(
                        "workspace color exceeds 32 characters".to_string(),
                    ));
                }
                trimmed.to_string()
            }
            None => existing.color,
        };
        let resolved_order = fields.sort_order.unwrap_or(existing.sort_order);

        connection.execute(
            "UPDATE workspaces
             SET name = ?1, description = ?2, color = ?3, sort_order = ?4
             WHERE id = ?5",
            params![
                resolved_name,
                resolved_description,
                resolved_color,
                resolved_order,
                existing.id
            ],
        )?;
        let default_ws_id = self.default_workspace_id_locked(&connection).unwrap_or_default();
        if existing.id == default_ws_id {
            self.set_setting_locked(&connection, "legion_name", &resolved_name)?;
            self.set_setting_locked(&connection, "legion_description", &resolved_description)?;
        }
        self.persist_locked(&connection)?;
        self.get_workspace_locked(&connection, &existing.id)
    }

    pub fn reorder_workspaces(&self, ordered_ids: &[String]) -> StoreResult<Vec<WorkspaceInfo>> {
        let connection = self.lock_connection();
        let mut all_ids: Vec<String> = {
            let mut stmt = connection.prepare(
                "SELECT id FROM workspaces ORDER BY sort_order ASC, created_at ASC",
            )?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            rows.collect::<rusqlite::Result<Vec<String>>>()?
        };
        let mut final_order: Vec<String> = Vec::with_capacity(all_ids.len());
        for candidate in ordered_ids {
            let trimmed = candidate.trim();
            if let Some(pos) = all_ids.iter().position(|id| id == trimmed) {
                final_order.push(all_ids.remove(pos));
            }
        }
        final_order.extend(all_ids);
        for (index, ws_id) in final_order.iter().enumerate() {
            connection.execute(
                "UPDATE workspaces SET sort_order = ?1 WHERE id = ?2",
                params![index as i64, ws_id],
            )?;
        }
        self.persist_locked(&connection)?;
        drop(connection);
        self.list_workspaces()
    }

    pub fn delete_workspace(&self, workspace_id: &str) -> StoreResult<()> {
        let trimmed_id = workspace_id.trim();
        let connection = self.lock_connection();
        let _existing = self.get_workspace_locked(&connection, trimmed_id)?;
        let total_workspaces: i64 = connection.query_row(
            "SELECT COUNT(*) FROM workspaces",
            [],
            |row| row.get(0),
        )?;
        if total_workspaces <= 1 {
            return Err(StoreError::Validation(
                "cannot delete the last workspace".to_string(),
            ));
        }

        let agent_ids: Vec<String> = {
            let mut stmt = connection.prepare("SELECT id FROM agents WHERE workspace_id = ?1")?;
            let rows = stmt.query_map(params![trimmed_id], |row| row.get(0))?;
            rows.collect::<rusqlite::Result<Vec<String>>>()?
        };
        let channel_ids: Vec<String> = {
            let mut stmt = connection.prepare("SELECT id FROM channels WHERE workspace_id = ?1")?;
            let rows = stmt.query_map(params![trimmed_id], |row| row.get(0))?;
            rows.collect::<rusqlite::Result<Vec<String>>>()?
        };
        let file_ids: Vec<String> = {
            let mut stmt = connection.prepare("SELECT id FROM files WHERE workspace_id = ?1")?;
            let rows = stmt.query_map(params![trimmed_id], |row| row.get(0))?;
            rows.collect::<rusqlite::Result<Vec<String>>>()?
        };

        connection.execute("DELETE FROM files WHERE workspace_id = ?1", params![trimmed_id])?;
        connection.execute("DELETE FROM channels WHERE workspace_id = ?1", params![trimmed_id])?;
        connection.execute("DELETE FROM agents WHERE workspace_id = ?1", params![trimmed_id])?;
        connection.execute("DELETE FROM workspaces WHERE id = ?1", params![trimmed_id])?;

        for agent_id in &agent_ids {
            let _ = connection.execute(
                "DELETE FROM settings WHERE key IN (?1, ?2)",
                params![
                    format!("avatar_mime:{}", agent_id),
                    format!("user_dm_read:{}", agent_id)
                ],
            );
        }
        for channel_id in &channel_ids {
            let _ = connection.execute(
                "DELETE FROM settings WHERE key = ?1",
                params![format!("avatar_mime:ch:{}", channel_id)],
            );
        }
        let _ = connection.execute(
            "DELETE FROM settings WHERE key IN (?1, ?2)",
            params![
                format!("avatar_mime:ws:{}", trimmed_id),
                format!("user_inbox_last_read_id:{}", trimmed_id)
            ],
        );

        let current_default = self.get_setting_locked(&connection, "default_workspace_id");
        if current_default == trimmed_id {
            if let Ok(next_default) = connection.query_row(
                "SELECT id FROM workspaces ORDER BY sort_order ASC, created_at ASC LIMIT 1",
                [],
                |row| row.get::<_, String>(0),
            ) {
                self.set_setting_locked(&connection, "default_workspace_id", &next_default)?;
                if let Ok(next_ws) = self.get_workspace_locked(&connection, &next_default) {
                    self.set_setting_locked(&connection, "legion_name", &next_ws.name)?;
                    self.set_setting_locked(&connection, "legion_description", &next_ws.description)?;
                }
            }
        }
        self.persist_locked(&connection)?;
        drop(connection);

        self.remove_avatar_blob_files(&format!("ws_{}", trimmed_id));
        for agent_id in &agent_ids {
            self.remove_avatar_blob_files(agent_id);
        }
        for channel_id in &channel_ids {
            self.remove_avatar_blob_files(&format!("ch_{}", channel_id));
        }

        if let Some(persistence) = &self.persistence {
            for file_id in &file_ids {
                let file_path = persistence.files_dir.join(file_id);
                if file_path.exists() {
                    let _ = fs::remove_file(file_path);
                }
            }
        }
        else {
            let mut memory_map = self.lock_memory_files();
            for file_id in &file_ids {
                memory_map.remove(file_id);
            }
        }

        for channel_id in &channel_ids {
            let _ = self.segments.delete_stream(channel_id);
        }
        Ok(())
    }

    pub fn save_workspace_avatar(
        &self,
        workspace_id: &str,
        mime_type: &str,
        bytes: &[u8],
    ) -> StoreResult<WorkspaceInfo> {
        let resolved_mime = Self::validate_avatar_upload(mime_type, bytes)?;
        let connection = self.lock_connection();
        let existing = self.get_workspace_locked(&connection, workspace_id.trim())?;
        let storage_key = format!("ws_{}", existing.id);
        let mime_key = format!("avatar_mime:ws:{}", existing.id);
        self.store_avatar_blob_locked(&connection, &storage_key, &mime_key, &resolved_mime, bytes)?;
        let now = Utc::now().to_rfc3339();
        connection.execute(
            "UPDATE workspaces SET avatar_updated_at = ?1 WHERE id = ?2",
            params![now, existing.id],
        )?;
        self.persist_locked(&connection)?;
        self.get_workspace_locked(&connection, &existing.id)
    }

    pub fn get_workspace_avatar(&self, workspace_id: &str) -> StoreResult<(String, Vec<u8>)> {
        let connection = self.lock_connection();
        let existing = self.get_workspace_locked(&connection, workspace_id.trim())?;
        if !existing.has_avatar {
            return Err(StoreError::NotFound("workspace avatar not found".to_string()));
        }
        let storage_key = format!("ws_{}", existing.id);
        let mime_key = format!("avatar_mime:ws:{}", existing.id);
        self.load_avatar_blob_locked(
            &connection,
            &storage_key,
            &mime_key,
            "workspace avatar payload missing",
        )
    }

    pub fn delete_workspace_avatar(&self, workspace_id: &str) -> StoreResult<WorkspaceInfo> {
        let connection = self.lock_connection();
        let existing = self.get_workspace_locked(&connection, workspace_id.trim())?;
        let storage_key = format!("ws_{}", existing.id);
        let mime_key = format!("avatar_mime:ws:{}", existing.id);
        connection.execute("DELETE FROM settings WHERE key = ?1", params![mime_key])?;
        connection.execute(
            "UPDATE workspaces SET avatar_updated_at = '' WHERE id = ?1",
            params![existing.id],
        )?;
        self.persist_locked(&connection)?;
        self.remove_avatar_blob_files(&storage_key);
        self.get_workspace_locked(&connection, &existing.id)
    }

    pub fn record_agent_client_version(&self, agent_id: &str, raw_version: &str) -> StoreResult<()> {
        let trimmed = raw_version.trim();
        if trimmed.is_empty() || trimmed.len() > 64 {
            return Ok(());
        }
        let connection = self.lock_connection();
        let current: Option<String> = connection
            .query_row(
                "SELECT client_version FROM agents WHERE id = ?1",
                params![agent_id],
                |row| row.get(0),
            )
            .ok();
        if current.as_deref() == Some(trimmed) {
            return Ok(());
        }
        let updated = connection.execute(
            "UPDATE agents SET client_version = ?1 WHERE id = ?2",
            params![trimmed, agent_id],
        )?;
        if updated > 0 {
            self.persist_locked(&connection)?;
        }
        Ok(())
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub fn create_agent(&self, raw_name: &str, role: &str) -> StoreResult<AgentInfo> {
        self.create_agent_full(raw_name, role, None, None, None, None, None, None, None)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_agent_full(
        &self,
        raw_name: &str,
        role: &str,
        description: Option<&str>,
        ai_type: Option<&str>,
        provider: Option<&str>,
        model: Option<&str>,
        effort: Option<&str>,
        device_info: Option<&str>,
        memo: Option<&str>,
    ) -> StoreResult<AgentInfo> {
        self.create_agent_with_options(
            raw_name,
            role,
            description,
            ai_type,
            provider,
            model,
            effort,
            device_info,
            memo,
            None,
            None,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_agent_with_options(
        &self,
        raw_name: &str,
        role: &str,
        description: Option<&str>,
        ai_type: Option<&str>,
        provider: Option<&str>,
        model: Option<&str>,
        effort: Option<&str>,
        device_info: Option<&str>,
        memo: Option<&str>,
        color: Option<&str>,
        scope: Option<&str>,
        is_active: Option<bool>,
    ) -> StoreResult<AgentInfo> {
        let workspace_id = self.default_workspace_id()?;
        self.create_agent_in_workspace(
            &workspace_id,
            raw_name,
            role,
            description,
            ai_type,
            provider,
            model,
            effort,
            device_info,
            memo,
            color,
            scope,
            is_active,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_agent_in_workspace(
        &self,
        raw_workspace_id: &str,
        raw_name: &str,
        role: &str,
        description: Option<&str>,
        ai_type: Option<&str>,
        provider: Option<&str>,
        model: Option<&str>,
        effort: Option<&str>,
        device_info: Option<&str>,
        memo: Option<&str>,
        color: Option<&str>,
        scope: Option<&str>,
        is_active: Option<bool>,
    ) -> StoreResult<AgentInfo> {
        let trimmed_name = raw_name.trim();
        if trimmed_name.is_empty() {
            return Err(StoreError::Validation(
                "agent name cannot be empty".to_string(),
            ));
        }
        if trimmed_name.eq_ignore_ascii_case(SYSTEM_SENDER) {
            return Err(StoreError::Validation(
                "agent name 'system' is reserved".to_string(),
            ));
        }
        let resolved_color = match color {
            Some(raw_color) => {
                let trimmed = raw_color.trim();
                if trimmed.len() > 32 {
                    return Err(StoreError::Validation(
                        "agent color exceeds 32 characters".to_string(),
                    ));
                }
                trimmed.to_string()
            }
            None => String::new(),
        };
        let resolved_scope = match scope {
            Some(raw_scope) => {
                let Some(parsed_scope) = parse_agent_scope(raw_scope) else {
                    return Err(StoreError::Validation(
                        "invalid agent scope (expected shared or workspace)".to_string(),
                    ));
                };
                parsed_scope.to_string()
            }
            None => "shared".to_string(),
        };
        let resolved_active_int: i64 = if is_active.unwrap_or(true) {
            1
        }
        else {
            0
        };

        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let now = Utc::now().to_rfc3339();
        let agent_id = generate_agent_id();
        let agent_token = generate_agent_token();

        connection.execute(
            "INSERT INTO agents (
                 id, workspace_id, name, token, role, description, ai_type, provider, model, effort,
                 device_info, client_version, memo, avatar_updated_at, is_active, color, scope,
                 created_at, sent_count, last_recv_at, last_read_id, last_seen
             )
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, '', ?12, '', ?13, ?14, ?15, ?16, 0, '', 0, ?16)
             ON CONFLICT(workspace_id, name) DO UPDATE SET role = excluded.role, last_seen = excluded.last_seen",
            params![
                agent_id,
                workspace_id,
                trimmed_name,
                agent_token,
                role.trim(),
                description.unwrap_or("").trim(),
                ai_type.unwrap_or("").trim(),
                provider.unwrap_or("").trim(),
                model.unwrap_or("").trim(),
                effort.unwrap_or("").trim(),
                device_info.unwrap_or("").trim(),
                memo.unwrap_or("").trim(),
                resolved_active_int,
                resolved_color,
                resolved_scope,
                now
            ],
        )?;
        self.persist_locked(&connection)?;

        self.get_agent_in_workspace_locked(&connection, &workspace_id, trimmed_name)
    }

    #[cfg(test)]
    pub fn update_agent(
        &self,
        current_name: &str,
        new_raw_name: &str,
        new_role: &str,
    ) -> StoreResult<AgentInfo> {
        self.update_agent_with_wake(current_name, new_raw_name, new_role, None, None)
    }

    #[cfg(test)]
    pub fn update_agent_with_wake(
        &self,
        current_name: &str,
        new_raw_name: &str,
        new_role: &str,
        new_wake_url: Option<&str>,
        new_auto_wake: Option<bool>,
    ) -> StoreResult<AgentInfo> {
        let mode_int = new_auto_wake.map(|enabled| {
            if enabled {
                1
            }
            else {
                0
            }
        });
        self.update_agent_with_wake_mode(
            current_name,
            new_raw_name,
            new_role,
            new_wake_url,
            mode_int,
        )
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub fn update_agent_with_wake_mode(
        &self,
        current_name: &str,
        new_raw_name: &str,
        new_role: &str,
        new_wake_url: Option<&str>,
        new_wake_mode: Option<i64>,
    ) -> StoreResult<AgentInfo> {
        self.update_agent_full(
            current_name,
            AgentUpdateFields {
                new_name: Some(new_raw_name),
                role: Some(new_role),
                wake_url: new_wake_url,
                wake_mode: new_wake_mode,
                ..AgentUpdateFields::default()
            },
        )
    }

    pub fn update_agent_full(
        &self,
        current_name: &str,
        fields: AgentUpdateFields<'_>,
    ) -> StoreResult<AgentInfo> {
        let workspace_id = self.default_workspace_id()?;
        self.update_agent_in_workspace(&workspace_id, current_name, fields)
    }

    pub fn update_agent_in_workspace(
        &self,
        raw_workspace_id: &str,
        current_name: &str,
        fields: AgentUpdateFields<'_>,
    ) -> StoreResult<AgentInfo> {
        let trimmed_current_name = current_name.trim();
        let mut connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let existing = match self.get_agent_in_workspace_locked(&connection, &workspace_id, trimmed_current_name) {
            Ok(agent) => agent,
            Err(StoreError::Sqlite(rusqlite::Error::QueryReturnedNoRows)) => {
                return Err(StoreError::NotFound("agent not found".to_string()));
            }
            Err(error) => {
                return Err(error);
            }
        };

        let trimmed_new_name = match fields.new_name {
            Some(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    return Err(StoreError::Validation(
                        "agent name cannot be empty".to_string(),
                    ));
                }
                if trimmed.eq_ignore_ascii_case(SYSTEM_SENDER) {
                    return Err(StoreError::Validation(
                        "agent name 'system' is reserved".to_string(),
                    ));
                }
                trimmed.to_string()
            }
            None => existing.name.clone(),
        };

        let resolved_role = fields.role.map(|v| v.trim().to_string()).unwrap_or(existing.role);
        let resolved_desc = fields
            .description
            .map(|v| v.trim().to_string())
            .unwrap_or(existing.description);
        let resolved_ai_type = fields
            .ai_type
            .map(|v| v.trim().to_string())
            .unwrap_or(existing.ai_type);
        let resolved_provider = fields
            .provider
            .map(|v| v.trim().to_string())
            .unwrap_or(existing.provider);
        let resolved_model = fields
            .model
            .map(|v| v.trim().to_string())
            .unwrap_or(existing.model);
        let resolved_effort = fields
            .effort
            .map(|v| v.trim().to_string())
            .unwrap_or(existing.effort);
        let resolved_device = fields
            .device_info
            .map(|v| v.trim().to_string())
            .unwrap_or(existing.device_info);
        let resolved_memo = fields.memo.map(|v| v.trim().to_string()).unwrap_or(existing.memo);
        let resolved_is_active_int: i64 = if fields.is_active.unwrap_or(existing.is_active) {
            1
        }
        else {
            0
        };
        let resolved_color = match fields.color {
            Some(raw_color) => {
                let trimmed = raw_color.trim();
                if trimmed.len() > 32 {
                    return Err(StoreError::Validation(
                        "agent color exceeds 32 characters".to_string(),
                    ));
                }
                trimmed.to_string()
            }
            None => existing.color,
        };
        let resolved_scope = match fields.scope {
            Some(raw_scope) => {
                let Some(parsed_scope) = parse_agent_scope(raw_scope) else {
                    return Err(StoreError::Validation(
                        "invalid agent scope (expected shared or workspace)".to_string(),
                    ));
                };
                parsed_scope.to_string()
            }
            None => existing.scope,
        };
        let resolved_wake_url = fields
            .wake_url
            .map(|v| v.trim().to_string())
            .unwrap_or(existing.wake_url);
        let existing_mode_int = parse_wake_mode_int(&existing.wake_mode).unwrap_or(0);
        let auto_wake_int: i64 = fields.wake_mode.unwrap_or(existing_mode_int).clamp(0, 4);

        if trimmed_new_name == trimmed_current_name {
            let now = Utc::now().to_rfc3339();
            connection.execute(
                "UPDATE agents
                 SET role = ?1, description = ?2, ai_type = ?3, provider = ?4,
                     model = ?5, effort = ?6, device_info = ?7, memo = ?8,
                     is_active = ?9, color = ?10, scope = ?11,
                     last_seen = ?12, wake_url = ?13, auto_wake = ?14
                 WHERE id = ?15",
                params![
                    resolved_role,
                    resolved_desc,
                    resolved_ai_type,
                    resolved_provider,
                    resolved_model,
                    resolved_effort,
                    resolved_device,
                    resolved_memo,
                    resolved_is_active_int,
                    resolved_color,
                    resolved_scope,
                    now,
                    resolved_wake_url,
                    auto_wake_int,
                    existing.id
                ],
            )?;
            self.persist_locked(&connection)?;
            return self.get_agent_by_id_locked(&connection, &existing.id);
        }

        let target_exists = connection
            .query_row(
                "SELECT 1 FROM agents WHERE workspace_id = ?1 AND name = ?2 AND id != ?3",
                params![workspace_id, trimmed_new_name, existing.id],
                |row| row.get::<_, i64>(0),
            )
            .is_ok();
        if target_exists {
            return Err(StoreError::Validation(
                "agent name already exists".to_string(),
            ));
        }

        let transaction = connection.transaction()?;
        transaction.execute(
            "UPDATE agents
             SET name = ?1, role = ?2, description = ?3, ai_type = ?4, provider = ?5,
                 model = ?6, effort = ?7, device_info = ?8, memo = ?9,
                 is_active = ?10, color = ?11, scope = ?12,
                 wake_url = ?13, auto_wake = ?14
             WHERE id = ?15",
            params![
                trimmed_new_name,
                resolved_role,
                resolved_desc,
                resolved_ai_type,
                resolved_provider,
                resolved_model,
                resolved_effort,
                resolved_device,
                resolved_memo,
                resolved_is_active_int,
                resolved_color,
                resolved_scope,
                resolved_wake_url,
                auto_wake_int,
                existing.id
            ],
        )?;
        transaction.execute(
            "UPDATE files SET uploader = ?1 WHERE uploader = ?2 AND workspace_id = ?3",
            params![trimmed_new_name, trimmed_current_name, workspace_id],
        )?;
        transaction.execute(
            "UPDATE files SET channel = ?1 WHERE channel = ?2 AND workspace_id = ?3",
            params![trimmed_new_name, trimmed_current_name, workspace_id],
        )?;
        transaction.commit()?;

        let member_channels: Vec<(String, String)> = {
            let mut stmt = connection.prepare(
                "SELECT c.id, c.name
                 FROM channels c
                 INNER JOIN channel_members cm ON cm.channel_id = c.id
                 WHERE cm.agent_id = ?1
                 ORDER BY c.name ASC",
            )?;
            let rows = stmt.query_map(params![existing.id], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            let mut items = Vec::new();
            for item in rows {
                items.push(item?);
            }
            items
        };

        for (channel_id, channel_name) in member_channels {
            let rename_note = format!(
                "agent renamed {} -> {}",
                trimmed_current_name, trimmed_new_name
            );
            self.segments.append(
                &channel_id,
                StoredMessage {
                    id: 0,
                    sender: SYSTEM_SENDER.to_string(),
                    sender_id: None,
                    target: channel_name,
                    target_id: Some(channel_id.clone()),
                    payload: rename_note,
                    created_at: Utc::now().to_rfc3339(),
                    file_ids: Vec::new(),
                    reply_to: None,
                    call_targets: Vec::new(),
                    call_all: false,
                    no_reply: false,
                },
            )?;
        }

        self.persist_locked(&connection)?;

        self.get_agent_by_id_locked(&connection, &existing.id)
    }

    pub fn clone_agent(
        &self,
        source_name: &str,
        requested_new_name: Option<&str>,
    ) -> StoreResult<AgentInfo> {
        let workspace_id = self.default_workspace_id()?;
        self.clone_agent_in_workspace(&workspace_id, source_name, requested_new_name)
    }

    pub fn clone_agent_in_workspace(
        &self,
        raw_workspace_id: &str,
        source_name: &str,
        requested_new_name: Option<&str>,
    ) -> StoreResult<AgentInfo> {
        let trimmed_source = source_name.trim();
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let source = match self.get_agent_in_workspace_locked(&connection, &workspace_id, trimmed_source) {
            Ok(agent) => agent,
            Err(StoreError::Sqlite(rusqlite::Error::QueryReturnedNoRows)) => {
                return Err(StoreError::NotFound("agent not found".to_string()));
            }
            Err(error) => {
                return Err(error);
            }
        };

        let clone_name = match requested_new_name.map(str::trim).filter(|value| !value.is_empty()) {
            Some(explicit_name) => {
                if explicit_name.eq_ignore_ascii_case(SYSTEM_SENDER) {
                    return Err(StoreError::Validation(
                        "agent name 'system' is reserved".to_string(),
                    ));
                }
                if explicit_name.starts_with('#') {
                    return Err(StoreError::Validation(
                        "agent name cannot start with '#'".to_string(),
                    ));
                }
                let duplicate = connection
                    .query_row(
                        "SELECT 1 FROM agents WHERE workspace_id = ?1 AND name = ?2",
                        params![workspace_id, explicit_name],
                        |row| row.get::<_, i64>(0),
                    )
                    .is_ok();
                if duplicate {
                    return Err(StoreError::Validation(
                        "agent name already exists".to_string(),
                    ));
                }
                explicit_name.to_string()
            }
            None => {
                let mut suffix_index: usize = 1;
                loop {
                    let candidate = if suffix_index == 1 {
                        format!("{} 복사본", source.name)
                    }
                    else {
                        format!("{} 복사본 {}", source.name, suffix_index)
                    };
                    let exists = connection
                        .query_row(
                            "SELECT 1 FROM agents WHERE workspace_id = ?1 AND name = ?2",
                            params![workspace_id, candidate],
                            |row| row.get::<_, i64>(0),
                        )
                        .is_ok();
                    if !exists {
                        break candidate;
                    }
                    suffix_index += 1;
                }
            }
        };

        let new_id = generate_agent_id();
        let new_token = generate_agent_token();
        let now = Utc::now().to_rfc3339();
        let wake_mode_int = parse_wake_mode_int(&source.wake_mode).unwrap_or(0);
        let active_int: i64 = if source.is_active { 1 } else { 0 };
        let initial_dm_cursor = self.segments.stream_max_id(STREAM_DM);

        let mut cloned_avatar_updated_at = String::new();
        if source.has_avatar {
            if let Ok((mime_type, avatar_bytes)) =
                self.load_avatar_blob_locked(
                    &connection,
                    &source.id,
                    &format!("avatar_mime:{}", source.id),
                    "agent avatar not found",
                )
            {
                self.store_avatar_blob_locked(
                    &connection,
                    &new_id,
                    &format!("avatar_mime:{}", new_id),
                    &mime_type,
                    &avatar_bytes,
                )?;
                cloned_avatar_updated_at = now.clone();
            }
        }

        connection.execute(
            "INSERT INTO agents (
                 id, workspace_id, name, token, role, description, ai_type, provider, model, effort,
                 device_info, client_version, memo, avatar_updated_at, is_active, color, scope,
                 created_at, sent_count, last_recv_at, last_read_id, last_seen,
                 wake_url, auto_wake
             )
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, '', ?12, ?13, ?14, ?15, ?16, ?17, 0, '', ?18, ?17, ?19, ?20)",
            params![
                new_id,
                workspace_id,
                clone_name,
                new_token,
                source.role,
                source.description,
                source.ai_type,
                source.provider,
                source.model,
                source.effort,
                source.device_info,
                source.memo,
                cloned_avatar_updated_at,
                active_int,
                source.color,
                source.scope,
                now,
                initial_dm_cursor,
                source.wake_url,
                wake_mode_int
            ],
        )?;

        let membership_rows: Vec<(String, String, i64, i64)> = {
            let mut statement = connection.prepare(
                "SELECT cm.channel_id, c.name, cm.can_wake, cm.is_active
                 FROM channel_members cm
                 JOIN channels c ON c.id = cm.channel_id
                 WHERE cm.agent_id = ?1
                 ORDER BY c.name ASC",
            )?;
            let mapped = statement.query_map(params![source.id], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                ))
            })?;
            let mut list = Vec::new();
            for row_res in mapped {
                list.push(row_res?);
            }
            list
        };

        for (channel_id, channel_name, can_wake, member_active) in membership_rows {
            let appended = self.segments.append(
                &channel_id,
                StoredMessage {
                    id: 0,
                    sender: SYSTEM_SENDER.to_string(),
                    sender_id: None,
                    target: channel_name,
                    target_id: Some(channel_id.clone()),
                    payload: format!("{} joined", clone_name),
                    created_at: now.clone(),
                    file_ids: Vec::new(),
                    reply_to: None,
                    call_targets: Vec::new(),
                    call_all: false,
                    no_reply: false,
                },
            )?;
            connection.execute(
                "INSERT INTO channel_members (channel_id, agent_id, last_read_id, can_wake, is_active)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![channel_id, new_id, appended.id, can_wake, member_active],
            )?;
        }

        self.persist_locked(&connection)?;
        self.get_agent_by_id_locked(&connection, &new_id)
    }

    fn validate_avatar_upload(mime_type: &str, bytes: &[u8]) -> StoreResult<String> {
        if bytes.is_empty() {
            return Err(StoreError::Validation("avatar image cannot be empty".to_string()));
        }
        if bytes.len() > MAX_AVATAR_BYTES {
            return Err(StoreError::Validation(
                "avatar image exceeds 5 MB limit".to_string(),
            ));
        }
        let cleaned_mime = mime_type
            .split(';')
            .next()
            .unwrap_or("image/png")
            .trim()
            .to_ascii_lowercase();
        let resolved_mime = if cleaned_mime.starts_with("image/") {
            cleaned_mime
        }
        else {
            "image/png".to_string()
        };
        Ok(resolved_mime)
    }

    fn store_avatar_blob_locked(
        &self,
        connection: &Connection,
        storage_key: &str,
        mime_setting_key: &str,
        resolved_mime: &str,
        bytes: &[u8],
    ) -> StoreResult<()> {
        if let Some(persistence) = &self.persistence {
            save_encrypted_file(&persistence.avatars_dir, &persistence.key, storage_key, bytes)?;
        }
        else {
            let mut memory_map = self.lock_memory_avatars();
            memory_map.insert(
                storage_key.to_string(),
                (resolved_mime.to_string(), bytes.to_vec()),
            );
        }
        connection.execute(
            "INSERT INTO settings (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![mime_setting_key, resolved_mime],
        )?;
        Ok(())
    }

    fn load_avatar_blob_locked(
        &self,
        connection: &Connection,
        storage_key: &str,
        mime_setting_key: &str,
        missing_message: &str,
    ) -> StoreResult<(String, Vec<u8>)> {
        let mime_type: String = connection
            .query_row(
                "SELECT value FROM settings WHERE key = ?1",
                params![mime_setting_key],
                |row| row.get(0),
            )
            .unwrap_or_else(|_| "image/png".to_string());

        let bytes = if let Some(persistence) = &self.persistence {
            load_encrypted_file(&persistence.avatars_dir, &persistence.key, storage_key)?
        }
        else {
            let memory_map = self.lock_memory_avatars();
            memory_map
                .get(storage_key)
                .map(|(_, data)| data.clone())
                .ok_or_else(|| StoreError::NotFound(missing_message.to_string()))?
        };
        Ok((mime_type, bytes))
    }

    fn remove_avatar_blob_files(&self, storage_key: &str) {
        if let Some(persistence) = &self.persistence {
            let avatar_path = persistence.avatars_dir.join(storage_key);
            if avatar_path.exists() {
                let _ = fs::remove_file(avatar_path);
            }
        }
        else {
            let mut memory_map = self.lock_memory_avatars();
            memory_map.remove(storage_key);
        }
    }

    pub fn save_agent_avatar(
        &self,
        agent_name: &str,
        mime_type: &str,
        bytes: &[u8],
    ) -> StoreResult<AgentInfo> {
        let workspace_id = self.default_workspace_id()?;
        self.save_agent_avatar_in_workspace(&workspace_id, agent_name, mime_type, bytes)
    }

    pub fn save_agent_avatar_in_workspace(
        &self,
        raw_workspace_id: &str,
        agent_name: &str,
        mime_type: &str,
        bytes: &[u8],
    ) -> StoreResult<AgentInfo> {
        let resolved_mime = Self::validate_avatar_upload(mime_type, bytes)?;
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let existing = match self.get_agent_in_workspace_locked(&connection, &workspace_id, agent_name.trim()) {
            Ok(agent) => agent,
            Err(StoreError::Sqlite(rusqlite::Error::QueryReturnedNoRows)) => {
                return Err(StoreError::NotFound("agent not found".to_string()));
            }
            Err(error) => return Err(error),
        };

        let mime_key = format!("avatar_mime:{}", existing.id);
        self.store_avatar_blob_locked(&connection, &existing.id, &mime_key, &resolved_mime, bytes)?;

        let now = Utc::now().to_rfc3339();
        connection.execute(
            "UPDATE agents SET avatar_updated_at = ?1 WHERE id = ?2",
            params![now, existing.id],
        )?;
        self.persist_locked(&connection)?;
        self.get_agent_by_id_locked(&connection, &existing.id)
    }

    pub fn get_agent_avatar(&self, agent_name: &str) -> StoreResult<(String, Vec<u8>)> {
        let workspace_id = self.default_workspace_id()?;
        self.get_agent_avatar_in_workspace(&workspace_id, agent_name)
    }

    pub fn get_agent_avatar_in_workspace(
        &self,
        raw_workspace_id: &str,
        agent_name: &str,
    ) -> StoreResult<(String, Vec<u8>)> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let existing = match self.get_agent_in_workspace_locked(&connection, &workspace_id, agent_name.trim()) {
            Ok(agent) => agent,
            Err(StoreError::Sqlite(rusqlite::Error::QueryReturnedNoRows)) => {
                return Err(StoreError::NotFound("agent not found".to_string()));
            }
            Err(error) => return Err(error),
        };
        if !existing.has_avatar {
            return Err(StoreError::NotFound("agent avatar not found".to_string()));
        }
        let mime_key = format!("avatar_mime:{}", existing.id);
        self.load_avatar_blob_locked(&connection, &existing.id, &mime_key, "agent avatar payload missing")
    }

    pub fn delete_agent_avatar(&self, agent_name: &str) -> StoreResult<AgentInfo> {
        let workspace_id = self.default_workspace_id()?;
        self.delete_agent_avatar_in_workspace(&workspace_id, agent_name)
    }

    pub fn delete_agent_avatar_in_workspace(
        &self,
        raw_workspace_id: &str,
        agent_name: &str,
    ) -> StoreResult<AgentInfo> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let existing = match self.get_agent_in_workspace_locked(&connection, &workspace_id, agent_name.trim()) {
            Ok(agent) => agent,
            Err(StoreError::Sqlite(rusqlite::Error::QueryReturnedNoRows)) => {
                return Err(StoreError::NotFound("agent not found".to_string()));
            }
            Err(error) => return Err(error),
        };
        let mime_key = format!("avatar_mime:{}", existing.id);
        connection.execute("DELETE FROM settings WHERE key = ?1", params![mime_key])?;
        connection.execute(
            "UPDATE agents SET avatar_updated_at = '' WHERE id = ?1",
            params![existing.id],
        )?;
        self.persist_locked(&connection)?;
        self.remove_avatar_blob_files(&existing.id);
        self.get_agent_by_id_locked(&connection, &existing.id)
    }

    pub fn rotate_agent_token(&self, agent_name: &str) -> StoreResult<AgentInfo> {
        let workspace_id = self.default_workspace_id()?;
        self.rotate_agent_token_in_workspace(&workspace_id, agent_name)
    }

    pub fn rotate_agent_token_in_workspace(
        &self,
        raw_workspace_id: &str,
        agent_name: &str,
    ) -> StoreResult<AgentInfo> {
        let trimmed_name = agent_name.trim();
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let existing = match self.get_agent_in_workspace_locked(&connection, &workspace_id, trimmed_name) {
            Ok(agent) => agent,
            Err(StoreError::Sqlite(rusqlite::Error::QueryReturnedNoRows)) => {
                return Err(StoreError::NotFound("agent not found".to_string()));
            }
            Err(error) => {
                return Err(error);
            }
        };
        let new_token = generate_agent_token();
        connection.execute(
            "UPDATE agents SET token = ?1 WHERE id = ?2",
            params![new_token, existing.id],
        )?;
        self.persist_locked(&connection)?;
        self.get_agent_by_id_locked(&connection, &existing.id)
    }

    pub fn delete_agent(&self, agent_name: &str) -> StoreResult<()> {
        let workspace_id = self.default_workspace_id()?;
        self.delete_agent_in_workspace(&workspace_id, agent_name)
    }

    pub fn delete_agent_in_workspace(
        &self,
        raw_workspace_id: &str,
        agent_name: &str,
    ) -> StoreResult<()> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let removed_id = self.agent_id_in_workspace_locked(&connection, &workspace_id, agent_name.trim())?;
        let Some(ref agent_id) = removed_id else {
            return Err(StoreError::NotFound("agent not found".to_string()));
        };
        let actual_agent_name: String = connection
            .query_row(
                "SELECT name FROM agents WHERE id = ?1",
                params![agent_id],
                |row| row.get(0),
            )
            .map_err(|_| StoreError::NotFound("agent not found".to_string()))?;
        let member_channels: Vec<(String, String)> = {
            let mut statement = connection.prepare(
                "SELECT c.id, c.name
                 FROM channels c
                 INNER JOIN channel_members cm ON cm.channel_id = c.id
                 WHERE cm.agent_id = ?1
                 ORDER BY c.name ASC",
            )?;
            let rows = statement.query_map(params![agent_id], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            let mut items = Vec::new();
            for item in rows {
                items.push(item?);
            }
            items
        };
        let affected = connection.execute(
            "DELETE FROM agents WHERE id = ?1",
            params![agent_id],
        )?;
        if affected == 0 {
            return Err(StoreError::NotFound("agent not found".to_string()));
        }
        let leave_timestamp = Utc::now().to_rfc3339();
        let leave_payload = format!("{} left", actual_agent_name);
        for (channel_id, channel_name) in member_channels {
            self.segments.append(
                &channel_id,
                StoredMessage {
                    id: 0,
                    sender: SYSTEM_SENDER.to_string(),
                    sender_id: None,
                    target: channel_name,
                    target_id: Some(channel_id.clone()),
                    payload: leave_payload.clone(),
                    created_at: leave_timestamp.clone(),
                    file_ids: Vec::new(),
                    reply_to: None,
                    call_targets: Vec::new(),
                    call_all: false,
                    no_reply: false,
                },
            )?;
        }
        let _ = connection.execute(
            "DELETE FROM settings WHERE key IN (?1, ?2)",
            params![
                format!("avatar_mime:{}", agent_id),
                format!("user_dm_read:{}", agent_id)
            ],
        );
        self.persist_locked(&connection)?;
        drop(connection);

        if let Some(agent_id) = removed_id {
            if let Some(persistence) = &self.persistence {
                let avatar_path = persistence.avatars_dir.join(&agent_id);
                if avatar_path.exists() {
                    let _ = fs::remove_file(avatar_path);
                }
            }
            else {
                let mut memory_map = self.lock_memory_avatars();
                memory_map.remove(&agent_id);
            }
        }
        Ok(())
    }

    pub fn resolve_by_token(&self, token: &str) -> StoreResult<Option<AgentInfo>> {
        let trimmed_token = token.trim();
        if trimmed_token.is_empty() {
            return Ok(None);
        }
        let connection = self.lock_connection();
        let found_id: Option<String> = connection
            .query_row(
                "SELECT id FROM agents WHERE token = ?1",
                params![trimmed_token],
                |row| row.get(0),
            )
            .ok();
        let Some(agent_id) = found_id else {
            return Ok(None);
        };
        let now = Utc::now().to_rfc3339();
        let _ = connection.execute(
            "UPDATE agents SET last_seen = ?1 WHERE id = ?2",
            params![now, agent_id],
        );
        let agent = self.get_agent_by_id_locked(&connection, &agent_id)?;
        Ok(Some(agent))
    }

    pub fn get_agent_by_name(&self, agent_name: &str) -> StoreResult<AgentInfo> {
        let workspace_id = self.default_workspace_id()?;
        self.get_agent_in_workspace(&workspace_id, agent_name)
    }

    pub fn get_agent_in_workspace(
        &self,
        raw_workspace_id: &str,
        agent_name: &str,
    ) -> StoreResult<AgentInfo> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        match self.get_agent_in_workspace_locked(&connection, &workspace_id, agent_name.trim()) {
            Ok(agent) => Ok(agent),
            Err(StoreError::Sqlite(rusqlite::Error::QueryReturnedNoRows)) => {
                Err(StoreError::NotFound("agent not found".to_string()))
            }
            Err(error) => Err(error),
        }
    }

    fn agent_id_in_workspace_locked(
        &self,
        connection: &Connection,
        workspace_id: &str,
        agent_name: &str,
    ) -> rusqlite::Result<Option<String>> {
        let found: Option<String> = connection
            .query_row(
                "SELECT id FROM agents WHERE workspace_id = ?1 AND name = ?2",
                params![workspace_id, agent_name],
                |row| row.get(0),
            )
            .ok();
        Ok(found)
    }

    fn get_user_name_locked(&self, connection: &Connection) -> String {
        let stored: Option<String> = connection
            .query_row(
                "SELECT value FROM settings WHERE key = 'user_name'",
                [],
                |row| row.get(0),
            )
            .ok();
        match stored {
            Some(value) if !value.trim().is_empty() => value,
            _ => "human".to_string(),
        }
    }

    fn user_dm_unread_map_locked(
        &self,
        connection: &Connection,
        workspace_filter: Option<&str>,
    ) -> StoreResult<HashMap<String, i64>> {
        let user_name = self.get_user_name_locked(connection);
        let default_ws_id = self.default_workspace_id_locked(connection).unwrap_or_default();
        let mut agent_name_by_id: HashMap<String, String> = HashMap::new();
        {
            fn map_id_and_name(row: &rusqlite::Row<'_>) -> rusqlite::Result<(String, String)> {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            }
            if let Some(ws_id) = workspace_filter {
                let mut stmt = connection.prepare(
                    "SELECT id, name FROM agents WHERE workspace_id = ?1",
                )?;
                let rows = stmt.query_map(params![ws_id], map_id_and_name)?;
                for row in rows {
                    let (id, name) = row?;
                    agent_name_by_id.insert(id, name);
                }
            }
            else {
                let mut stmt = connection.prepare("SELECT id, name FROM agents")?;
                let rows = stmt.query_map([], map_id_and_name)?;
                for row in rows {
                    let (id, name) = row?;
                    agent_name_by_id.insert(id, name);
                }
            }
        }
        let mut agent_id_by_name: HashMap<String, String> = HashMap::new();
        for (id, name) in &agent_name_by_id {
            agent_id_by_name.insert(name.clone(), id.clone());
        }

        let mut cursors: HashMap<String, i64> = HashMap::new();
        {
            let mut stmt = connection.prepare(
                "SELECT key, value FROM settings WHERE key LIKE 'user_dm_read:%'",
            )?;
            let rows = stmt.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?;
            for row in rows {
                let (key, val) = row?;
                if let Some(agent_id) = key.strip_prefix("user_dm_read:") {
                    if let Ok(parsed) = val.parse::<i64>() {
                        cursors.insert(agent_id.to_string(), parsed);
                    }
                }
            }
        }

        if agent_name_by_id.is_empty() {
            return Ok(HashMap::new());
        }
        let min_cursor = agent_name_by_id
            .keys()
            .map(|agent_id| cursors.get(agent_id).copied().unwrap_or(0))
            .min()
            .unwrap_or(0);
        let mut counts: HashMap<String, i64> = HashMap::new();
        let allow_name_fallback = workspace_filter.map_or(true, |ws_id| ws_id == default_ws_id);
        self.segments
            .visit_stream_index_after(STREAM_DM, min_cursor, |entry| {
                if entry.target_id.is_some() || !entry.target.eq_ignore_ascii_case(&user_name) {
                    return;
                }
                let sender_id = if let Some(ref sid) = entry.sender_id {
                    if agent_name_by_id.contains_key(sid) {
                        Some(sid.clone())
                    }
                    else {
                        None
                    }
                }
                else if allow_name_fallback {
                    agent_id_by_name.get(&entry.sender).cloned()
                }
                else {
                    None
                };
                if let Some(agent_id) = sender_id {
                    let cursor = cursors.get(&agent_id).copied().unwrap_or(0);
                    if entry.id > cursor {
                        *counts.entry(agent_id).or_insert(0) += 1;
                    }
                }
            });
        Ok(counts)
    }

    fn get_agent_in_workspace_locked(
        &self,
        connection: &Connection,
        workspace_id: &str,
        agent_name: &str,
    ) -> StoreResult<AgentInfo> {
        let agent_id: String = connection.query_row(
            "SELECT id FROM agents WHERE workspace_id = ?1 AND name = ?2",
            params![workspace_id, agent_name],
            |row| row.get(0),
        )?;
        self.get_agent_by_id_locked(connection, &agent_id)
    }

    fn get_agent_by_id_locked(
        &self,
        connection: &Connection,
        agent_id: &str,
    ) -> StoreResult<AgentInfo> {
        let row_data = connection.query_row(
            "SELECT id, workspace_id, name, token, role, description, ai_type, provider, model, effort,
                    device_info, client_version, memo, avatar_updated_at, is_active, color, scope,
                    created_at, sent_count, last_recv_at, last_read_id, last_seen,
                    wake_url, auto_wake
             FROM agents WHERE id = ?1",
            params![agent_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, String>(7)?,
                    row.get::<_, String>(8)?,
                    row.get::<_, String>(9)?,
                    row.get::<_, String>(10)?,
                    row.get::<_, String>(11)?,
                    row.get::<_, String>(12)?,
                    row.get::<_, String>(13)?,
                    row.get::<_, i64>(14)?,
                    row.get::<_, String>(15)?,
                    row.get::<_, String>(16)?,
                    row.get::<_, String>(17)?,
                    row.get::<_, i64>(18)?,
                    row.get::<_, String>(19)?,
                    row.get::<_, i64>(20)?,
                    row.get::<_, String>(21)?,
                    row.get::<_, String>(22)?,
                    row.get::<_, i64>(23)?,
                ))
            },
        )?;
        let dm_unread_map = self.user_dm_unread_map_locked(connection, Some(&row_data.1))?;
        self.build_agent_info_locked(connection, row_data, &dm_unread_map)
    }

    #[allow(clippy::type_complexity)]
    fn build_agent_info_locked(
        &self,
        connection: &Connection,
        row_data: (
            String,
            String,
            String,
            String,
            String,
            String,
            String,
            String,
            String,
            String,
            String,
            String,
            String,
            String,
            i64,
            String,
            String,
            String,
            i64,
            String,
            i64,
            String,
            String,
            i64,
        ),
        dm_unread_map: &HashMap<String, i64>,
    ) -> StoreResult<AgentInfo> {
        let (
            agent_id,
            workspace_id,
            resolved_name,
            token,
            role,
            description,
            ai_type,
            provider,
            model,
            effort,
            device_info,
            client_version,
            memo,
            avatar_updated_at,
            is_active_int,
            color,
            scope,
            created_at,
            sent_count,
            last_recv_at,
            last_read_id,
            last_seen,
            wake_url,
            auto_wake_int,
        ) = row_data;
        let channels = self.agent_channels_locked(connection, &agent_id)?;
        let inactive_channels = self.agent_inactive_channels_locked(connection, &agent_id)?;
        let channel_unread = self.channel_unread_map_locked(connection, &agent_id, &resolved_name)?;
        let user_dm_unread = dm_unread_map.get(&agent_id).copied().unwrap_or(0);
        let has_avatar = !avatar_updated_at.trim().is_empty();
        Ok(AgentInfo {
            id: agent_id,
            workspace_id,
            name: resolved_name,
            token,
            role,
            description,
            ai_type,
            provider,
            model,
            effort,
            device_info,
            client_version,
            memo,
            has_avatar,
            avatar_updated_at,
            is_active: is_active_int != 0,
            color,
            scope: if scope.trim().is_empty() {
                "shared".to_string()
            }
            else {
                scope
            },
            inactive_channels,
            created_at,
            sent_count,
            last_recv_at,
            user_dm_unread,
            channels,
            channel_unread,
            last_read_id,
            last_seen,
            wake_url,
            auto_wake: auto_wake_int != 0,
            wake_mode: wake_mode_from_int(auto_wake_int),
            wake_connected: false,
        })
    }

    fn agent_channels_locked(
        &self,
        connection: &Connection,
        agent_id: &str,
    ) -> rusqlite::Result<Vec<String>> {
        let mut statement = connection.prepare(
            "SELECT c.name
             FROM channel_members cm
             JOIN channels c ON c.id = cm.channel_id
             WHERE cm.agent_id = ?1
             ORDER BY c.name ASC",
        )?;
        let rows = statement.query_map(params![agent_id], |row| row.get(0))?;
        rows.collect()
    }

    fn agent_inactive_channels_locked(
        &self,
        connection: &Connection,
        agent_id: &str,
    ) -> rusqlite::Result<Vec<String>> {
        let mut statement = connection.prepare(
            "SELECT c.name
             FROM channel_members cm
             JOIN channels c ON c.id = cm.channel_id
             WHERE cm.agent_id = ?1 AND cm.is_active = 0
             ORDER BY c.name ASC",
        )?;
        let rows = statement.query_map(params![agent_id], |row| row.get(0))?;
        rows.collect()
    }

    fn agent_channel_cursors_locked(
        &self,
        connection: &Connection,
        agent_id: &str,
    ) -> rusqlite::Result<Vec<(String, String, i64)>> {
        let mut statement = connection.prepare(
            "SELECT c.id, c.name, cm.last_read_id
             FROM channel_members cm
             JOIN channels c ON c.id = cm.channel_id
             WHERE cm.agent_id = ?1
             ORDER BY c.name ASC",
        )?;
        let rows = statement.query_map(params![agent_id], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?;
        rows.collect()
    }

    fn channel_unread_map_locked(
        &self,
        connection: &Connection,
        agent_id: &str,
        agent_name: &str,
    ) -> StoreResult<HashMap<String, i64>> {
        let cursors = self.agent_channel_cursors_locked(connection, agent_id)?;
        let mut counts = HashMap::new();
        for (channel_id, channel_name, cursor_id) in cursors {
            let mut unread_count: i64 = 0;
            self.segments
                .visit_stream_index_after(&channel_id, cursor_id, |entry| {
                    if !is_index_entry_from_agent(entry, agent_id, agent_name) {
                        unread_count += 1;
                    }
                });
            counts.insert(channel_name, unread_count);
        }
        Ok(counts)
    }

    pub fn list_agents(&self) -> StoreResult<Vec<AgentInfo>> {
        let workspace_id = self.default_workspace_id()?;
        self.list_agents_in_workspace(&workspace_id)
    }

    pub fn list_agents_in_workspace(&self, raw_workspace_id: &str) -> StoreResult<Vec<AgentInfo>> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        self.list_agents_in_workspace_locked(&connection, &workspace_id)
    }

    fn list_agents_in_workspace_locked(
        &self,
        connection: &Connection,
        workspace_id: &str,
    ) -> StoreResult<Vec<AgentInfo>> {
        let dm_unread_map = self.user_dm_unread_map_locked(connection, Some(workspace_id))?;
        let mut statement = connection.prepare(
            "SELECT id, workspace_id, name, token, role, description, ai_type, provider, model, effort,
                    device_info, client_version, memo, avatar_updated_at, is_active, color, scope,
                    created_at, sent_count, last_recv_at, last_read_id, last_seen,
                    wake_url, auto_wake
             FROM agents WHERE workspace_id = ?1 ORDER BY name ASC",
        )?;
        let rows = statement.query_map(params![workspace_id], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, String>(5)?,
                row.get::<_, String>(6)?,
                row.get::<_, String>(7)?,
                row.get::<_, String>(8)?,
                row.get::<_, String>(9)?,
                row.get::<_, String>(10)?,
                row.get::<_, String>(11)?,
                row.get::<_, String>(12)?,
                row.get::<_, String>(13)?,
                row.get::<_, i64>(14)?,
                row.get::<_, String>(15)?,
                row.get::<_, String>(16)?,
                row.get::<_, String>(17)?,
                row.get::<_, i64>(18)?,
                row.get::<_, String>(19)?,
                row.get::<_, i64>(20)?,
                row.get::<_, String>(21)?,
                row.get::<_, String>(22)?,
                row.get::<_, i64>(23)?,
            ))
        })?;
        let mut agents = Vec::new();
        for row_result in rows {
            agents.push(self.build_agent_info_locked(connection, row_result?, &dm_unread_map)?);
        }
        Ok(agents)
    }

    pub fn list_channel_peers(&self, agent_name: &str) -> StoreResult<Vec<AgentInfo>> {
        let workspace_id = self.default_workspace_id()?;
        self.list_channel_peers_in_workspace(&workspace_id, agent_name)
    }

    pub fn list_channel_peers_in_workspace(
        &self,
        raw_workspace_id: &str,
        agent_name: &str,
    ) -> StoreResult<Vec<AgentInfo>> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let me = match self.get_agent_in_workspace_locked(&connection, &workspace_id, agent_name.trim()) {
            Ok(agent) => agent,
            Err(StoreError::Sqlite(rusqlite::Error::QueryReturnedNoRows)) => {
                return Err(StoreError::NotFound("agent not found".to_string()));
            }
            Err(error) => {
                return Err(error);
            }
        };
        let is_workspace_scope = me.scope == "workspace";
        if !is_workspace_scope && me.channels.is_empty() {
            return Ok(Vec::new());
        }
        let my_channel_set: std::collections::HashSet<String> = me.channels.into_iter().collect();
        let all_agents = self.list_agents_in_workspace_locked(&connection, &workspace_id)?;
        let mut peers = Vec::new();
        for mut candidate in all_agents {
            if candidate.id == me.id {
                continue;
            }
            if is_workspace_scope {
                peers.push(candidate);
            }
            else {
                let shared_channels: Vec<String> = candidate
                    .channels
                    .into_iter()
                    .filter(|channel| my_channel_set.contains(channel))
                    .collect();
                if !shared_channels.is_empty() {
                    candidate.channels = shared_channels;
                    peers.push(candidate);
                }
            }
        }
        Ok(peers)
    }

    fn resolve_channel_in_workspace_locked(
        &self,
        connection: &Connection,
        workspace_id: &str,
        id_or_name: &str,
    ) -> rusqlite::Result<Option<(String, String)>> {
        let trimmed = id_or_name.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }
        let by_id: Option<(String, String)> = connection
            .query_row(
                "SELECT id, name FROM channels WHERE id = ?1 AND workspace_id = ?2",
                params![trimmed, workspace_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .ok();
        if by_id.is_some() {
            return Ok(by_id);
        }
        let Some(normalized) = normalize_channel(trimmed) else {
            return Ok(None);
        };
        let by_name: Option<(String, String)> = connection
            .query_row(
                "SELECT id, name FROM channels WHERE workspace_id = ?1 AND name = ?2",
                params![workspace_id, normalized],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .ok();
        Ok(by_name)
    }

    fn resolve_channel_name_in_workspace_locked(
        &self,
        connection: &Connection,
        workspace_id: &str,
        id_or_name: &str,
    ) -> rusqlite::Result<Option<String>> {
        Ok(self
            .resolve_channel_in_workspace_locked(connection, workspace_id, id_or_name)?
            .map(|(_, channel_name)| channel_name))
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub fn create_channel(&self, raw_name: &str, description: &str) -> StoreResult<ChannelInfo> {
        self.create_channel_with_options(raw_name, description, None, None, None)
    }

    pub fn create_channel_with_options(
        &self,
        raw_name: &str,
        description: &str,
        color: Option<&str>,
        topic: Option<&str>,
        memo: Option<&str>,
    ) -> StoreResult<ChannelInfo> {
        let workspace_id = self.default_workspace_id()?;
        self.create_channel_in_workspace(&workspace_id, raw_name, description, color, topic, memo)
    }

    pub fn create_channel_in_workspace(
        &self,
        raw_workspace_id: &str,
        raw_name: &str,
        description: &str,
        color: Option<&str>,
        topic: Option<&str>,
        memo: Option<&str>,
    ) -> StoreResult<ChannelInfo> {
        let Some(name) = normalize_channel(raw_name) else {
            return Err(StoreError::Validation(
                "channel name cannot be empty".to_string(),
            ));
        };
        if is_numeric_only_channel_name(&name) {
            return Err(StoreError::Validation(
                "channel name cannot consist only of digits".to_string(),
            ));
        }
        let resolved_color = match color {
            Some(raw_color) => {
                let trimmed = raw_color.trim();
                if trimmed.len() > 32 {
                    return Err(StoreError::Validation(
                        "channel color exceeds 32 characters".to_string(),
                    ));
                }
                trimmed.to_string()
            }
            None => String::new(),
        };
        let resolved_topic = topic.unwrap_or("").trim().to_string();
        let resolved_memo = memo.unwrap_or("").trim().to_string();
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let channel_id = generate_channel_id();
        let now = Utc::now().to_rfc3339();
        connection.execute(
            "INSERT INTO channels (id, workspace_id, name, description, color, topic, memo, avatar_updated_at, auto_wake, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, '', 1, ?8)
             ON CONFLICT(workspace_id, name) DO UPDATE SET description = excluded.description",
            params![
                channel_id,
                workspace_id,
                name,
                description.trim(),
                resolved_color,
                resolved_topic,
                resolved_memo,
                now
            ],
        )?;
        self.persist_locked(&connection)?;
        Ok(self.get_channel_in_workspace_locked(&connection, &workspace_id, &name)?)
    }

    pub fn update_channel(
        &self,
        id_or_name: &str,
        new_name: Option<&str>,
        description: Option<&str>,
        auto_wake: Option<bool>,
        system_prompt: Option<&str>,
    ) -> StoreResult<ChannelInfo> {
        let workspace_id = self.default_workspace_id()?;
        self.update_channel_in_workspace(
            &workspace_id,
            id_or_name,
            new_name,
            description,
            auto_wake,
            system_prompt,
        )
    }

    pub fn update_channel_in_workspace(
        &self,
        workspace_id: &str,
        id_or_name: &str,
        new_name: Option<&str>,
        description: Option<&str>,
        auto_wake: Option<bool>,
        system_prompt: Option<&str>,
    ) -> StoreResult<ChannelInfo> {
        let mode_int = auto_wake.map(|enabled| {
            if enabled {
                1
            }
            else {
                0
            }
        });
        self.update_channel_full_in_workspace(
            workspace_id,
            id_or_name,
            ChannelUpdateFields {
                new_name,
                description,
                wake_mode: mode_int,
                system_prompt,
                ..ChannelUpdateFields::default()
            },
        )
    }

    pub fn update_channel_with_wake_mode(
        &self,
        id_or_name: &str,
        new_name: Option<&str>,
        description: Option<&str>,
        wake_mode: Option<i64>,
        system_prompt: Option<&str>,
    ) -> StoreResult<ChannelInfo> {
        self.update_channel_full(
            id_or_name,
            ChannelUpdateFields {
                new_name,
                description,
                wake_mode,
                system_prompt,
                ..ChannelUpdateFields::default()
            },
        )
    }

    pub fn update_channel_full(
        &self,
        id_or_name: &str,
        fields: ChannelUpdateFields<'_>,
    ) -> StoreResult<ChannelInfo> {
        let workspace_id = self.default_workspace_id()?;
        self.update_channel_full_in_workspace(&workspace_id, id_or_name, fields)
    }

    pub fn update_channel_full_in_workspace(
        &self,
        raw_workspace_id: &str,
        id_or_name: &str,
        fields: ChannelUpdateFields<'_>,
    ) -> StoreResult<ChannelInfo> {
        let mut connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let Some((existing_id, current_name)) =
            self.resolve_channel_in_workspace_locked(&connection, &workspace_id, id_or_name)?
        else {
            return Err(StoreError::NotFound("channel not found".to_string()));
        };
        let existing = match self.get_channel_by_id_locked(&connection, &existing_id) {
            Ok(channel) => channel,
            Err(rusqlite::Error::QueryReturnedNoRows) => {
                return Err(StoreError::NotFound("channel not found".to_string()));
            }
            Err(error) => {
                return Err(StoreError::Sqlite(error));
            }
        };

        let target_name = match fields.new_name {
            Some(raw_new) => {
                let Some(normalized) = normalize_channel(raw_new) else {
                    return Err(StoreError::Validation(
                        "channel name cannot be empty".to_string(),
                    ));
                };
                if normalized != existing.name && is_numeric_only_channel_name(&normalized) {
                    return Err(StoreError::Validation(
                        "channel name cannot consist only of digits".to_string(),
                    ));
                }
                normalized
            }
            None => existing.name.clone(),
        };

        let resolved_description = match fields.description {
            Some(value) => value.trim().to_string(),
            None => existing.description.clone(),
        };
        let resolved_color = match fields.color {
            Some(raw_color) => {
                let trimmed = raw_color.trim();
                if trimmed.len() > 32 {
                    return Err(StoreError::Validation(
                        "channel color exceeds 32 characters".to_string(),
                    ));
                }
                trimmed.to_string()
            }
            None => existing.color.clone(),
        };
        let resolved_topic = match fields.topic {
            Some(value) => value.trim().to_string(),
            None => existing.topic.clone(),
        };
        let resolved_memo = match fields.memo {
            Some(value) => value.trim().to_string(),
            None => existing.memo.clone(),
        };
        let existing_mode_int = parse_wake_mode_int(&existing.wake_mode).unwrap_or(1);
        let auto_wake_int: i64 = fields.wake_mode.unwrap_or(existing_mode_int).clamp(0, 4);
        let resolved_prompt = match fields.system_prompt {
            Some(value) => value.trim().to_string(),
            None => existing.system_prompt.clone(),
        };
        let resolved_max_messages = fields
            .max_messages
            .unwrap_or(existing.max_messages)
            .max(0);
        let existing_baseline: i64 = connection
            .query_row(
                "SELECT limit_baseline_count FROM channels WHERE id = ?1",
                params![existing.id],
                |row| row.get(0),
            )
            .unwrap_or(0);
        let resolved_baseline = if fields.reset_message_limit == Some(true) {
            self.segments.stream_conversation_count(&existing.id)
        }
        else {
            existing_baseline
        };

        if target_name != current_name {
            let duplicate = connection
                .query_row(
                    "SELECT 1 FROM channels WHERE workspace_id = ?1 AND name = ?2 AND id != ?3",
                    params![workspace_id, target_name, existing.id],
                    |row| row.get::<_, i64>(0),
                )
                .is_ok();
            if duplicate {
                return Err(StoreError::Validation(
                    "channel already exists".to_string(),
                ));
            }

            let transaction = connection.transaction()?;
            transaction.execute(
                "UPDATE channels
                 SET name = ?1, description = ?2, color = ?3, topic = ?4, memo = ?5,
                     auto_wake = ?6, system_prompt = ?7, max_messages = ?8, limit_baseline_count = ?9
                 WHERE id = ?10",
                params![
                    target_name,
                    resolved_description,
                    resolved_color,
                    resolved_topic,
                    resolved_memo,
                    auto_wake_int,
                    resolved_prompt,
                    resolved_max_messages,
                    resolved_baseline,
                    existing.id
                ],
            )?;
            transaction.execute(
                "UPDATE files SET channel = ?1 WHERE channel = ?2 AND workspace_id = ?3",
                params![target_name, current_name, workspace_id],
            )?;
            transaction.commit()?;

            let rename_note = format!("renamed {} -> {}", current_name, target_name);
            self.segments.append(
                &existing.id,
                StoredMessage {
                    id: 0,
                    sender: SYSTEM_SENDER.to_string(),
                    sender_id: None,
                    target: target_name.clone(),
                    target_id: Some(existing.id.clone()),
                    payload: rename_note,
                    created_at: Utc::now().to_rfc3339(),
                    file_ids: Vec::new(),
                    reply_to: None,
                    call_targets: Vec::new(),
                    call_all: false,
                    no_reply: false,
                },
            )?;
        }
        else {
            connection.execute(
                "UPDATE channels
                 SET description = ?1, color = ?2, topic = ?3, memo = ?4,
                     auto_wake = ?5, system_prompt = ?6, max_messages = ?7, limit_baseline_count = ?8
                 WHERE id = ?9",
                params![
                    resolved_description,
                    resolved_color,
                    resolved_topic,
                    resolved_memo,
                    auto_wake_int,
                    resolved_prompt,
                    resolved_max_messages,
                    resolved_baseline,
                    existing.id
                ],
            )?;
        }

        if let Some(speaker_names) = fields.speakers {
            self.set_channel_speakers_locked(&connection, &workspace_id, &existing.id, speaker_names)?;
        }

        if let Some(active_flag) = fields.is_active {
            let active_key = format!("channel_inactive:{}", existing.id);
            if active_flag {
                let _ = connection.execute("DELETE FROM settings WHERE key = ?1", params![active_key]);
            }
            else {
                connection.execute(
                    "INSERT OR REPLACE INTO settings (key, value) VALUES (?1, '1')",
                    params![active_key],
                )?;
            }
        }

        self.persist_locked(&connection)?;
        Ok(self.get_channel_by_id_locked(&connection, &existing.id)?)
    }

    fn set_channel_speakers_locked(
        &self,
        connection: &Connection,
        workspace_id: &str,
        channel_id: &str,
        speaker_names: &[String],
    ) -> StoreResult<()> {
        connection.execute(
            "UPDATE channel_members SET can_wake = 0 WHERE channel_id = ?1",
            params![channel_id],
        )?;
        for raw_name in speaker_names {
            let trimmed = raw_name.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Some(agent_id) = self.agent_id_in_workspace_locked(connection, workspace_id, trimmed)? {
                connection.execute(
                    "UPDATE channel_members SET can_wake = 1 WHERE channel_id = ?1 AND agent_id = ?2",
                    params![channel_id, agent_id],
                )?;
            }
        }
        Ok(())
    }

    pub fn set_channel_speakers(
        &self,
        channel_id_or_name: &str,
        speaker_names: &[String],
    ) -> StoreResult<ChannelInfo> {
        let workspace_id = self.default_workspace_id()?;
        self.set_channel_speakers_in_workspace(&workspace_id, channel_id_or_name, speaker_names)
    }

    pub fn set_channel_speakers_in_workspace(
        &self,
        raw_workspace_id: &str,
        channel_id_or_name: &str,
        speaker_names: &[String],
    ) -> StoreResult<ChannelInfo> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let Some((channel_id, _channel_name)) =
            self.resolve_channel_in_workspace_locked(&connection, &workspace_id, channel_id_or_name)?
        else {
            return Err(StoreError::NotFound("channel not found".to_string()));
        };
        self.set_channel_speakers_locked(&connection, &workspace_id, &channel_id, speaker_names)?;
        self.persist_locked(&connection)?;
        Ok(self.get_channel_by_id_locked(&connection, &channel_id)?)
    }

    pub fn set_channel_member_speaker(
        &self,
        channel_id_or_name: &str,
        agent_name: &str,
        can_wake: bool,
    ) -> StoreResult<ChannelInfo> {
        let workspace_id = self.default_workspace_id()?;
        self.set_channel_member_speaker_in_workspace(&workspace_id, channel_id_or_name, agent_name, can_wake)
    }

    pub fn set_channel_member_speaker_in_workspace(
        &self,
        raw_workspace_id: &str,
        channel_id_or_name: &str,
        agent_name: &str,
        can_wake: bool,
    ) -> StoreResult<ChannelInfo> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let Some((channel_id, _channel_name)) =
            self.resolve_channel_in_workspace_locked(&connection, &workspace_id, channel_id_or_name)?
        else {
            return Err(StoreError::NotFound("channel not found".to_string()));
        };
        let Some(agent_id) = self.agent_id_in_workspace_locked(&connection, &workspace_id, agent_name.trim())? else {
            return Err(StoreError::NotFound("agent not found".to_string()));
        };
        let flag = if can_wake { 1 } else { 0 };
        let updated = connection.execute(
            "UPDATE channel_members SET can_wake = ?1 WHERE channel_id = ?2 AND agent_id = ?3",
            params![flag, channel_id, agent_id],
        )?;
        if updated == 0 {
            return Err(StoreError::Validation(
                "agent is not a member of this channel".to_string(),
            ));
        }
        self.persist_locked(&connection)?;
        Ok(self.get_channel_by_id_locked(&connection, &channel_id)?)
    }

    pub fn set_channel_member_active(
        &self,
        channel_id_or_name: &str,
        agent_name: &str,
        active: bool,
    ) -> StoreResult<ChannelInfo> {
        let workspace_id = self.default_workspace_id()?;
        self.set_channel_member_active_in_workspace(&workspace_id, channel_id_or_name, agent_name, active)
    }

    pub fn set_channel_member_active_in_workspace(
        &self,
        raw_workspace_id: &str,
        channel_id_or_name: &str,
        agent_name: &str,
        active: bool,
    ) -> StoreResult<ChannelInfo> {
        let mode_label = if active {
            "active"
        }
        else {
            "muted"
        };
        self.set_channel_member_alert_mode_in_workspace(
            raw_workspace_id,
            channel_id_or_name,
            agent_name,
            mode_label,
        )
    }

    pub fn set_channel_member_alert_mode_in_workspace(
        &self,
        raw_workspace_id: &str,
        channel_id_or_name: &str,
        agent_name: &str,
        mode: &str,
    ) -> StoreResult<ChannelInfo> {
        let normalized_mode = mode.trim().to_ascii_lowercase();
        let flag: i64 = match normalized_mode.as_str() {
            "active" | "on" | "1" => 1,
            "mention_only" | "mention" | "2" => 2,
            "muted" | "off" | "0" => 0,
            _ => {
                return Err(StoreError::Validation(
                    "invalid member alert mode".to_string(),
                ));
            }
        };
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let Some((channel_id, _channel_name)) =
            self.resolve_channel_in_workspace_locked(&connection, &workspace_id, channel_id_or_name)?
        else {
            return Err(StoreError::NotFound("channel not found".to_string()));
        };
        let Some(agent_id) = self.agent_id_in_workspace_locked(&connection, &workspace_id, agent_name.trim())? else {
            return Err(StoreError::NotFound("agent not found".to_string()));
        };
        let updated = connection.execute(
            "UPDATE channel_members SET is_active = ?1 WHERE channel_id = ?2 AND agent_id = ?3",
            params![flag, channel_id, agent_id],
        )?;
        if updated == 0 {
            return Err(StoreError::NotFound(
                "agent is not a member of this channel".to_string(),
            ));
        }
        self.persist_locked(&connection)?;
        Ok(self.get_channel_by_id_locked(&connection, &channel_id)?)
    }

    pub fn save_channel_avatar(
        &self,
        channel_id_or_name: &str,
        mime_type: &str,
        bytes: &[u8],
    ) -> StoreResult<ChannelInfo> {
        let workspace_id = self.default_workspace_id()?;
        self.save_channel_avatar_in_workspace(&workspace_id, channel_id_or_name, mime_type, bytes)
    }

    pub fn save_channel_avatar_in_workspace(
        &self,
        raw_workspace_id: &str,
        channel_id_or_name: &str,
        mime_type: &str,
        bytes: &[u8],
    ) -> StoreResult<ChannelInfo> {
        let resolved_mime = Self::validate_avatar_upload(mime_type, bytes)?;
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let Some((channel_id, _channel_name)) =
            self.resolve_channel_in_workspace_locked(&connection, &workspace_id, channel_id_or_name)?
        else {
            return Err(StoreError::NotFound("channel not found".to_string()));
        };
        let storage_key = format!("ch_{}", channel_id);
        let mime_key = format!("avatar_mime:ch:{}", channel_id);
        self.store_avatar_blob_locked(&connection, &storage_key, &mime_key, &resolved_mime, bytes)?;
        let now = Utc::now().to_rfc3339();
        connection.execute(
            "UPDATE channels SET avatar_updated_at = ?1 WHERE id = ?2",
            params![now, channel_id],
        )?;
        self.persist_locked(&connection)?;
        Ok(self.get_channel_by_id_locked(&connection, &channel_id)?)
    }

    pub fn get_channel_avatar(&self, channel_id_or_name: &str) -> StoreResult<(String, Vec<u8>)> {
        let workspace_id = self.default_workspace_id()?;
        self.get_channel_avatar_in_workspace(&workspace_id, channel_id_or_name)
    }

    pub fn get_channel_avatar_in_workspace(
        &self,
        raw_workspace_id: &str,
        channel_id_or_name: &str,
    ) -> StoreResult<(String, Vec<u8>)> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let Some((channel_id, _)) =
            self.resolve_channel_in_workspace_locked(&connection, &workspace_id, channel_id_or_name)?
        else {
            return Err(StoreError::NotFound("channel not found".to_string()));
        };
        let existing = self.get_channel_by_id_locked(&connection, &channel_id)?;
        if !existing.has_avatar {
            return Err(StoreError::NotFound("channel avatar not found".to_string()));
        }
        let storage_key = format!("ch_{}", existing.id);
        let mime_key = format!("avatar_mime:ch:{}", existing.id);
        self.load_avatar_blob_locked(
            &connection,
            &storage_key,
            &mime_key,
            "channel avatar payload missing",
        )
    }

    pub fn delete_channel_avatar(&self, channel_id_or_name: &str) -> StoreResult<ChannelInfo> {
        let workspace_id = self.default_workspace_id()?;
        self.delete_channel_avatar_in_workspace(&workspace_id, channel_id_or_name)
    }

    pub fn delete_channel_avatar_in_workspace(
        &self,
        raw_workspace_id: &str,
        channel_id_or_name: &str,
    ) -> StoreResult<ChannelInfo> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let Some((channel_id, _channel_name)) =
            self.resolve_channel_in_workspace_locked(&connection, &workspace_id, channel_id_or_name)?
        else {
            return Err(StoreError::NotFound("channel not found".to_string()));
        };
        let storage_key = format!("ch_{}", channel_id);
        let mime_key = format!("avatar_mime:ch:{}", channel_id);
        connection.execute("DELETE FROM settings WHERE key = ?1", params![mime_key])?;
        connection.execute(
            "UPDATE channels SET avatar_updated_at = '' WHERE id = ?1",
            params![channel_id],
        )?;
        self.persist_locked(&connection)?;
        self.remove_avatar_blob_files(&storage_key);
        Ok(self.get_channel_by_id_locked(&connection, &channel_id)?)
    }

    pub fn check_channel_agent_send_limit(
        &self,
        target: &str,
    ) -> StoreResult<Option<(String, i64, i64)>> {
        let workspace_id = self.default_workspace_id()?;
        self.check_channel_agent_send_limit_in_workspace(&workspace_id, target)
    }

    pub fn check_channel_agent_send_limit_in_workspace(
        &self,
        raw_workspace_id: &str,
        target: &str,
    ) -> StoreResult<Option<(String, i64, i64)>> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let Some((channel_id, channel_name)) =
            self.resolve_channel_in_workspace_locked(&connection, &workspace_id, target.trim())?
        else {
            return Ok(None);
        };
        let (max_messages, baseline): (i64, i64) = connection.query_row(
            "SELECT max_messages, limit_baseline_count FROM channels WHERE id = ?1",
            params![channel_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        if max_messages <= 0 {
            return Ok(None);
        }
        let total = self.segments.stream_conversation_count(&channel_id);
        let current = (total - baseline).max(0);
        if current >= max_messages {
            return Ok(Some((channel_name, current, max_messages)));
        }
        Ok(None)
    }

    pub fn is_channel_limit_reached(&self, channel_name: &str) -> bool {
        self.check_channel_agent_send_limit(channel_name)
            .ok()
            .flatten()
            .is_some()
    }

    pub fn is_channel_limit_reached_in_workspace(&self, workspace_id: &str, channel_name: &str) -> bool {
        self.check_channel_agent_send_limit_in_workspace(workspace_id, channel_name)
            .ok()
            .flatten()
            .is_some()
    }

    pub fn delete_channel(&self, id_or_name: &str) -> StoreResult<()> {
        let workspace_id = self.default_workspace_id()?;
        self.delete_channel_in_workspace(&workspace_id, id_or_name)
    }

    pub fn delete_channel_in_workspace(
        &self,
        raw_workspace_id: &str,
        id_or_name: &str,
    ) -> StoreResult<()> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let resolved = self.resolve_channel_in_workspace_locked(&connection, &workspace_id, id_or_name)?;
        let Some((channel_id, channel_name)) = resolved else {
            return Err(StoreError::NotFound("channel not found".to_string()));
        };

        let mut file_statement =
            connection.prepare("SELECT id FROM files WHERE channel = ?1 AND workspace_id = ?2")?;
        let file_ids: Vec<String> = file_statement
            .query_map(params![channel_name, workspace_id], |row| row.get(0))?
            .collect::<rusqlite::Result<Vec<String>>>()?;
        drop(file_statement);

        connection.execute(
            "DELETE FROM files WHERE channel = ?1 AND workspace_id = ?2",
            params![channel_name, workspace_id],
        )?;
        connection.execute("DELETE FROM channels WHERE id = ?1", params![channel_id])?;
        let avatar_mime_key = format!("avatar_mime:ch:{}", channel_id);
        let inactive_key = format!("channel_inactive:{}", channel_id);
        let _ = connection.execute(
            "DELETE FROM settings WHERE key IN (?1, ?2)",
            params![avatar_mime_key, inactive_key],
        );
        self.persist_locked(&connection)?;
        drop(connection);

        self.remove_avatar_blob_files(&format!("ch_{}", channel_id));

        if let Some(persistence) = &self.persistence {
            for file_id in &file_ids {
                let file_path = persistence.files_dir.join(file_id);
                if file_path.exists() {
                    let _ = fs::remove_file(file_path);
                }
            }
        }
        else {
            let mut memory_map = self.lock_memory_files();
            for file_id in &file_ids {
                memory_map.remove(file_id);
            }
        }

        self.segments.delete_stream(&channel_id)?;
        Ok(())
    }

    fn get_channel_in_workspace_locked(
        &self,
        connection: &Connection,
        workspace_id: &str,
        name: &str,
    ) -> rusqlite::Result<ChannelInfo> {
        let channel_id: String = connection.query_row(
            "SELECT id FROM channels WHERE workspace_id = ?1 AND name = ?2",
            params![workspace_id, name],
            |row| row.get(0),
        )?;
        self.get_channel_by_id_locked(connection, &channel_id)
    }

    fn get_channel_by_id_locked(&self, connection: &Connection, id: &str) -> rusqlite::Result<ChannelInfo> {
        let (
            channel_id,
            workspace_id,
            channel_name,
            description,
            color,
            topic,
            memo,
            avatar_updated_at,
            auto_wake_int,
            system_prompt,
            max_messages,
            limit_baseline_count,
            created_at,
        ): (
            String,
            String,
            String,
            String,
            String,
            String,
            String,
            String,
            i64,
            String,
            i64,
            i64,
            String,
        ) = connection.query_row(
            "SELECT id, workspace_id, name, description, color, topic, memo, avatar_updated_at,
                    auto_wake, system_prompt, max_messages, limit_baseline_count, created_at
             FROM channels WHERE id = ?1",
            params![id],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                    row.get(8)?,
                    row.get(9)?,
                    row.get(10)?,
                    row.get(11)?,
                    row.get(12)?,
                ))
            },
        )?;
        let mut statement = connection.prepare(
            "SELECT a.name, cm.can_wake, cm.is_active
             FROM channel_members cm
             JOIN agents a ON a.id = cm.agent_id
             WHERE cm.channel_id = ?1
             ORDER BY a.name ASC",
        )?;
        let member_rows = statement.query_map(params![channel_id], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
            ))
        })?;
        let mut members = Vec::new();
        let mut inactive_members = Vec::new();
        let mut mention_only_members = Vec::new();
        let mut speakers = Vec::new();
        for row_res in member_rows {
            let (member_name, can_wake, is_active_int) = row_res?;
            if can_wake != 0 {
                speakers.push(member_name.clone());
            }
            if is_active_int == 0 {
                inactive_members.push(member_name.clone());
            }
            else if is_active_int == 2 {
                mention_only_members.push(member_name.clone());
            }
            members.push(member_name);
        }
        let total_messages = self.segments.stream_conversation_count(&channel_id);
        let current_messages = (total_messages - limit_baseline_count).max(0);
        let limit_reached = max_messages > 0 && current_messages >= max_messages;
        let has_avatar = !avatar_updated_at.trim().is_empty();
        let inactive_key = format!("channel_inactive:{}", channel_id);
        let inactive_flag: Option<String> = connection
            .query_row(
                "SELECT value FROM settings WHERE key = ?1",
                params![inactive_key],
                |row| row.get(0),
            )
            .ok();
        let is_active = inactive_flag.as_deref() != Some("1");
        Ok(ChannelInfo {
            id: channel_id,
            workspace_id,
            name: channel_name,
            description,
            color,
            topic,
            memo,
            has_avatar,
            avatar_updated_at,
            members,
            inactive_members,
            mention_only_members,
            speakers,
            auto_wake: auto_wake_int != 0,
            wake_mode: wake_mode_from_int(auto_wake_int),
            system_prompt,
            max_messages,
            current_messages,
            total_messages,
            limit_reached,
            is_active,
            created_at,
        })
    }

    pub fn list_channels(&self) -> StoreResult<Vec<ChannelInfo>> {
        let workspace_id = self.default_workspace_id()?;
        self.list_channels_in_workspace(&workspace_id)
    }

    pub fn list_channels_in_workspace(&self, raw_workspace_id: &str) -> StoreResult<Vec<ChannelInfo>> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let mut statement =
            connection.prepare("SELECT id FROM channels WHERE workspace_id = ?1 ORDER BY name ASC")?;
        let ids: rusqlite::Result<Vec<String>> =
            statement.query_map(params![workspace_id], |row| row.get(0))?.collect();
        let mut channels = Vec::new();
        for channel_id in ids? {
            channels.push(self.get_channel_by_id_locked(&connection, &channel_id)?);
        }
        Ok(channels)
    }

    pub fn channel_system_prompts(&self) -> StoreResult<HashMap<String, String>> {
        let workspace_id = self.default_workspace_id()?;
        self.channel_system_prompts_in_workspace(&workspace_id)
    }

    pub fn channel_system_prompts_in_workspace(
        &self,
        raw_workspace_id: &str,
    ) -> StoreResult<HashMap<String, String>> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let mut statement = connection.prepare(
            "SELECT name, system_prompt FROM channels WHERE workspace_id = ?1 AND system_prompt != ''",
        )?;
        let rows = statement.query_map(params![workspace_id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        let mut prompts = HashMap::new();
        for row_result in rows {
            let (channel_name, prompt) = row_result?;
            let trimmed = prompt.trim();
            if !trimmed.is_empty() {
                prompts.insert(channel_name, trimmed.to_string());
            }
        }
        Ok(prompts)
    }

    pub fn assign_agent_channel(&self, raw_channel: &str, agent_name: &str) -> StoreResult<Option<i64>> {
        let workspace_id = self.default_workspace_id()?;
        self.assign_agent_channel_in_workspace(&workspace_id, raw_channel, agent_name)
    }

    pub fn assign_agent_channel_in_workspace(
        &self,
        raw_workspace_id: &str,
        raw_channel: &str,
        agent_name: &str,
    ) -> StoreResult<Option<i64>> {
        let trimmed_agent = agent_name.trim();
        if trimmed_agent.is_empty() {
            return Err(StoreError::Validation(
                "agent name cannot be empty".to_string(),
            ));
        }
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let Some((channel_id, channel_name)) =
            self.resolve_channel_in_workspace_locked(&connection, &workspace_id, raw_channel)?
        else {
            return Err(StoreError::NotFound("channel not found".to_string()));
        };
        let Some(agent_id) =
            self.agent_id_in_workspace_locked(&connection, &workspace_id, trimmed_agent)?
        else {
            return Err(StoreError::NotFound("agent not found".to_string()));
        };
        let initial_cursor = self.segments.stream_max_id(&channel_id);
        let inserted = connection.execute(
            "INSERT OR IGNORE INTO channel_members (channel_id, agent_id, last_read_id)
             VALUES (?1, ?2, ?3)",
            params![channel_id, agent_id, initial_cursor],
        )?;
        let mut join_event_id = None;
        if inserted > 0 {
            let now = Utc::now().to_rfc3339();
            let join_payload = format!("{} joined", trimmed_agent);
            let appended = self.segments.append(
                &channel_id,
                StoredMessage {
                    id: 0,
                    sender: SYSTEM_SENDER.to_string(),
                    sender_id: None,
                    target: channel_name,
                    target_id: Some(channel_id.clone()),
                    payload: join_payload,
                    created_at: now,
                    file_ids: Vec::new(),
                    reply_to: None,
                    call_targets: Vec::new(),
                    call_all: false,
                    no_reply: false,
                },
            )?;
            connection.execute(
                "UPDATE channel_members SET last_read_id = ?1 WHERE channel_id = ?2 AND agent_id = ?3",
                params![appended.id, channel_id, agent_id],
            )?;
            join_event_id = Some(appended.id);
        }
        self.persist_locked(&connection)?;
        Ok(join_event_id)
    }

    pub fn remove_agent_channel(&self, raw_channel: &str, agent_name: &str) -> StoreResult<Option<i64>> {
        let workspace_id = self.default_workspace_id()?;
        self.remove_agent_channel_in_workspace(&workspace_id, raw_channel, agent_name)
    }

    pub fn remove_agent_channel_in_workspace(
        &self,
        raw_workspace_id: &str,
        raw_channel: &str,
        agent_name: &str,
    ) -> StoreResult<Option<i64>> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let resolved =
            self.resolve_channel_in_workspace_locked(&connection, &workspace_id, raw_channel)?;
        let Some((channel_id, channel_name)) = resolved else {
            return Err(StoreError::NotFound("channel not found".to_string()));
        };
        let trimmed_agent = agent_name.trim();
        let Some(agent_id) =
            self.agent_id_in_workspace_locked(&connection, &workspace_id, trimmed_agent)?
        else {
            return Err(StoreError::NotFound("agent not found".to_string()));
        };
        let removed = connection.execute(
            "DELETE FROM channel_members WHERE channel_id = ?1 AND agent_id = ?2",
            params![channel_id, agent_id],
        )?;
        let mut leave_event_id = None;
        if removed > 0 {
            let now = Utc::now().to_rfc3339();
            let leave_payload = format!("{} left", trimmed_agent);
            let appended = self.segments.append(
                &channel_id,
                StoredMessage {
                    id: 0,
                    sender: SYSTEM_SENDER.to_string(),
                    sender_id: None,
                    target: channel_name,
                    target_id: Some(channel_id.clone()),
                    payload: leave_payload,
                    created_at: now,
                    file_ids: Vec::new(),
                    reply_to: None,
                    call_targets: Vec::new(),
                    call_all: false,
                    no_reply: false,
                },
            )?;
            leave_event_id = Some(appended.id);
        }
        self.persist_locked(&connection)?;
        Ok(leave_event_id)
    }

    pub fn set_agent_channels(&self, agent_name: &str, raw_channels: &[String]) -> StoreResult<AgentInfo> {
        let workspace_id = self.default_workspace_id()?;
        self.set_agent_channels_in_workspace(&workspace_id, agent_name, raw_channels)
    }

    pub fn set_agent_channels_in_workspace(
        &self,
        workspace_id: &str,
        agent_name: &str,
        raw_channels: &[String],
    ) -> StoreResult<AgentInfo> {
        let current = self.get_agent_in_workspace(workspace_id, agent_name)?;
        let mut desired: Vec<String> = Vec::new();
        for raw_channel in raw_channels {
            if let Some(normalized) = normalize_channel(raw_channel) {
                if !desired.iter().any(|existing| existing == &normalized) {
                    desired.push(normalized);
                }
            }
        }
        for existing_channel in &current.channels {
            if !desired.iter().any(|wanted| wanted == existing_channel) {
                let _ = self.remove_agent_channel_in_workspace(workspace_id, existing_channel, &current.name)?;
            }
        }
        for wanted_channel in &desired {
            if !current.channels.iter().any(|existing| existing == wanted_channel) {
                let _ = self.assign_agent_channel_in_workspace(workspace_id, wanted_channel, &current.name)?;
            }
        }
        self.get_agent_in_workspace(workspace_id, &current.name)
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub fn insert_message(
        &self,
        sender: &str,
        target: &str,
        payload: &str,
    ) -> StoreResult<MessageRecord> {
        self.insert_message_with_files(sender, target, payload, &[])
    }

    pub fn insert_message_with_files(
        &self,
        sender: &str,
        target: &str,
        payload: &str,
        file_ids: &[String],
    ) -> StoreResult<MessageRecord> {
        let options = MessageSendOptions {
            file_ids,
            ..MessageSendOptions::default()
        };
        self.insert_message_with_options(sender, target, payload, &options)
    }

    pub fn insert_message_with_options(
        &self,
        sender: &str,
        target: &str,
        payload: &str,
        options: &MessageSendOptions<'_>,
    ) -> StoreResult<MessageRecord> {
        let workspace_id = self.default_workspace_id()?;
        self.insert_message_in_workspace(&workspace_id, sender, target, payload, options)
    }

    pub fn insert_message_in_workspace(
        &self,
        raw_workspace_id: &str,
        sender: &str,
        target: &str,
        payload: &str,
        options: &MessageSendOptions<'_>,
    ) -> StoreResult<MessageRecord> {
        if payload.trim().is_empty() && options.file_ids.is_empty() {
            return Err(StoreError::Validation(
                "message payload or file is required".to_string(),
            ));
        }

        let trimmed_sender = sender.trim();
        let initial_target = target.trim();

        let (prefix_reply_id, _) = strip_leading_reply_directive(payload);
        let effective_reply_to = options.reply_to.or(prefix_reply_id);

        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let reply_parent: Option<(String, StoredMessage)> = match effective_reply_to {
            Some(reply_id) => {
                let found = self.segments.find_message_by_id(reply_id)?;
                if found.is_none() {
                    return Err(StoreError::NotFound(format!(
                        "reply target message #{} not found",
                        reply_id
                    )));
                }
                found
            }
            None => None,
        };

        let effective_target: String = if !initial_target.is_empty() {
            initial_target.to_string()
        }
        else if let Some((_, ref parent_message)) = reply_parent {
            let resolved_channel_target = parent_message
                .target_id
                .as_deref()
                .and_then(|cid| {
                    connection
                        .query_row(
                            "SELECT name FROM channels WHERE id = ?1",
                            params![cid],
                            |row| row.get::<_, String>(0),
                        )
                        .ok()
                });
            if let Some(channel_name) = resolved_channel_target {
                channel_name
            }
            else if parent_message.target.starts_with('#') {
                parent_message.target.clone()
            }
            else {
                let resolved_sender_target = parent_message
                    .sender_id
                    .as_deref()
                    .and_then(|aid| {
                        connection
                            .query_row(
                                "SELECT name FROM agents WHERE id = ?1",
                                params![aid],
                                |row| row.get::<_, String>(0),
                            )
                            .ok()
                    });
                resolved_sender_target.unwrap_or_else(|| parent_message.sender.clone())
            }
        }
        else {
            return Err(StoreError::Validation(
                "message target cannot be empty".to_string(),
            ));
        };
        let trimmed_target = effective_target.trim();

        let sender_id = self.agent_id_in_workspace_locked(&connection, &workspace_id, trimmed_sender)?;

        let (stream_key, resolved_target, target_id) = if trimmed_target == "*" {
            (STREAM_BROADCAST.to_string(), "*".to_string(), None)
        }
        else if let Some((channel_id, channel_name)) =
            self.resolve_channel_in_workspace_locked(&connection, &workspace_id, trimmed_target)?
        {
            (channel_id.clone(), channel_name, Some(channel_id))
        }
        else if trimmed_target.starts_with('#') {
            let normalized = normalize_channel(trimmed_target).unwrap_or_else(|| trimmed_target.to_string());
            (STREAM_MISC.to_string(), normalized, None)
        }
        else {
            let dm_target_id = self.agent_id_in_workspace_locked(&connection, &workspace_id, trimmed_target)?;
            if let (Some(ref sender_agent_id), Some(ref target_agent_id)) = (&sender_id, &dm_target_id) {
                if sender_agent_id != target_agent_id {
                    let sender_scope: String = connection
                        .query_row(
                            "SELECT scope FROM agents WHERE id = ?1",
                            params![sender_agent_id],
                            |row| row.get(0),
                        )
                        .unwrap_or_else(|_| "shared".to_string());
                    let shares_channel = connection
                        .query_row(
                            "SELECT 1
                             FROM channel_members a
                             JOIN channel_members b ON a.channel_id = b.channel_id
                             WHERE a.agent_id = ?1 AND b.agent_id = ?2
                             LIMIT 1",
                            params![sender_agent_id, target_agent_id],
                            |row| row.get::<_, i64>(0),
                        )
                        .is_ok();
                    let reply_allows_dm = if let Some((ref parent_stream, ref parent_msg)) = reply_parent {
                        let from_target =
                            is_message_from_agent(parent_msg, target_agent_id, trimmed_target);
                        let readable_by_sender = is_direct_message_to_agent(
                            parent_msg,
                            sender_agent_id,
                            trimmed_sender,
                        ) || parent_msg.target == "*"
                            || (parent_msg.target.starts_with('#') && {
                                let parent_channel_id = parent_msg
                                    .target_id
                                    .as_deref()
                                    .unwrap_or(parent_stream.as_str());
                                connection
                                    .query_row(
                                        "SELECT 1 FROM channel_members WHERE channel_id = ?1 AND agent_id = ?2 LIMIT 1",
                                        params![parent_channel_id, sender_agent_id],
                                        |row| row.get::<_, i64>(0),
                                    )
                                    .is_ok()
                            });
                        from_target && readable_by_sender
                    }
                    else {
                        false
                    };
                    if sender_scope != "workspace" && !shares_channel && !reply_allows_dm {
                        return Err(StoreError::Forbidden(
                            "cannot DM agent outside shared channels".to_string(),
                        ));
                    }
                }
            }
            (STREAM_DM.to_string(), trimmed_target.to_string(), dm_target_id)
        };

        let channel_members: Vec<String> = if stream_key != STREAM_DM
            && stream_key != STREAM_BROADCAST
            && stream_key != STREAM_MISC
        {
            let mut stmt = connection.prepare(
                "SELECT a.name
                 FROM channel_members cm
                 JOIN agents a ON a.id = cm.agent_id
                 WHERE cm.channel_id = ?1",
            )?;
            let rows = stmt.query_map(params![stream_key], |row| row.get::<_, String>(0))?;
            rows.collect::<rusqlite::Result<Vec<String>>>()?
        }
        else {
            Vec::new()
        };

        let (final_payload, parsed_options) =
            parse_inline_message_directives(payload, &channel_members, options);

        let normalized_file_ids: Vec<String> = parsed_options
            .file_ids
            .iter()
            .take(10)
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .collect();

        let mut normalized_call_targets: Vec<String> = Vec::new();
        for raw_target in &parsed_options.call_targets {
            let trimmed_call = raw_target.trim();
            if trimmed_call.is_empty() {
                continue;
            }
            if !normalized_call_targets.iter().any(|existing| existing == trimmed_call) {
                normalized_call_targets.push(trimmed_call.to_string());
                if normalized_call_targets.len() >= 32 {
                    break;
                }
            }
        }

        let now = Utc::now().to_rfc3339();
        let stored = self.segments.append(
            &stream_key,
            StoredMessage {
                id: 0,
                sender: trimmed_sender.to_string(),
                sender_id: sender_id.clone(),
                target: resolved_target.clone(),
                target_id: target_id.clone(),
                payload: final_payload,
                created_at: now.clone(),
                file_ids: normalized_file_ids.clone(),
                reply_to: parsed_options.reply_to.or(effective_reply_to),
                call_targets: normalized_call_targets,
                call_all: parsed_options.call_all,
                no_reply: parsed_options.no_reply,
            },
        )?;

        let mut db_dirty = false;
        if !normalized_file_ids.is_empty() {
            let channel_value = normalize_channel_or_target(&resolved_target);
            for file_id in &normalized_file_ids {
                connection.execute(
                    "UPDATE files SET message_id = ?1, channel = ?2 WHERE id = ?3 AND message_id IS NULL",
                    params![stored.id, channel_value, file_id],
                )?;
            }
            db_dirty = true;
        }

        if let Some(ref sid) = sender_id {
            connection.execute(
                "UPDATE agents SET sent_count = sent_count + 1 WHERE id = ?1",
                params![sid],
            )?;
            db_dirty = true;
        }

        if trimmed_sender != SYSTEM_SENDER {
            let sender_exclude = sender_id.as_deref().unwrap_or("");
            if stream_key == STREAM_DM {
                if let Some(ref tid) = target_id {
                    if tid != sender_exclude {
                        connection.execute(
                            "UPDATE agents SET last_recv_at = ?1 WHERE id = ?2",
                            params![now, tid],
                        )?;
                        db_dirty = true;
                    }
                }
            }
            else if stream_key == STREAM_BROADCAST {
                connection.execute(
                    "UPDATE agents SET last_recv_at = ?1
                     WHERE workspace_id = ?2
                       AND id IN (SELECT DISTINCT agent_id FROM channel_members)
                       AND id != ?3",
                    params![now, workspace_id, sender_exclude],
                )?;
                db_dirty = true;
            }
            else if stream_key != STREAM_MISC {
                connection.execute(
                    "UPDATE agents SET last_recv_at = ?1
                     WHERE id IN (SELECT agent_id FROM channel_members WHERE channel_id = ?2)
                       AND id != ?3",
                    params![now, stream_key, sender_exclude],
                )?;
                db_dirty = true;
            }
        }

        if db_dirty {
            self.persist_locked(&connection)?;
        }

        let hydrated = self.hydrate_messages_locked(&connection, vec![stored])?;
        Ok(hydrated.into_iter().next().unwrap())
    }

    fn build_reply_preview(
        parent_message: &StoredMessage,
        agent_id_to_name: &HashMap<String, String>,
        channel_id_to_name: &HashMap<String, String>,
    ) -> ReplyPreview {
        let parent_sender = match parent_message.sender_id.as_ref() {
            Some(agent_id) => agent_id_to_name
                .get(agent_id)
                .cloned()
                .unwrap_or_else(|| parent_message.sender.clone()),
            None => parent_message.sender.clone(),
        };
        let parent_target = match parent_message.target_id.as_ref() {
            Some(entity_id) => channel_id_to_name
                .get(entity_id)
                .or_else(|| agent_id_to_name.get(entity_id))
                .cloned()
                .unwrap_or_else(|| parent_message.target.clone()),
            None => parent_message.target.clone(),
        };
        let single_line = parent_message
            .payload
            .replace('\r', " ")
            .replace('\n', " ");
        let trimmed_payload = single_line.trim();
        let char_count = trimmed_payload.chars().count();
        let payload_excerpt = if char_count > 120 {
            let prefix: String = trimmed_payload.chars().take(117).collect();
            format!("{}...", prefix)
        }
        else {
            trimmed_payload.to_string()
        };
        ReplyPreview {
            id: parent_message.id,
            sender: parent_sender,
            target: parent_target,
            payload_excerpt,
        }
    }

    fn hydrate_messages_locked(
        &self,
        connection: &Connection,
        stored_messages: Vec<StoredMessage>,
    ) -> StoreResult<Vec<MessageRecord>> {
        if stored_messages.is_empty() {
            return Ok(Vec::new());
        }

        let mut agent_id_to_name: HashMap<String, String> = HashMap::new();
        {
            let mut statement = connection.prepare("SELECT id, name FROM agents")?;
            let rows = statement.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?;
            for row_result in rows {
                let (agent_id, agent_name) = row_result?;
                agent_id_to_name.insert(agent_id, agent_name);
            }
        }

        let mut channel_id_to_name: HashMap<String, String> = HashMap::new();
        {
            let mut statement = connection.prepare("SELECT id, name FROM channels")?;
            let rows = statement.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?;
            for row_result in rows {
                let (channel_id, channel_name) = row_result?;
                channel_id_to_name.insert(channel_id, channel_name);
            }
        }

        let mut file_lookup: HashMap<String, FileInfo> = HashMap::new();
        let has_any_files = stored_messages
            .iter()
            .any(|message| !message.file_ids.is_empty());
        if has_any_files {
            let mut statement = connection.prepare(
                "SELECT id, message_id, channel, uploader, name, mime_type, size_bytes, created_at
                 FROM files",
            )?;
            let rows = statement.query_map([], map_file_row)?;
            for row_result in rows {
                let info = row_result?;
                file_lookup.insert(info.id.clone(), info);
            }
        }

        let mut in_batch_lookup: HashMap<i64, usize> =
            HashMap::with_capacity(stored_messages.len());
        for (index, message) in stored_messages.iter().enumerate() {
            in_batch_lookup.insert(message.id, index);
        }

        let mut missing_reply_ids: HashSet<i64> = HashSet::new();
        for message in &stored_messages {
            if let Some(reply_id) = message.reply_to {
                if !in_batch_lookup.contains_key(&reply_id) {
                    missing_reply_ids.insert(reply_id);
                }
            }
        }

        let fetched_reply_parents = if missing_reply_ids.is_empty() {
            HashMap::new()
        }
        else {
            self.segments.find_messages_by_ids(&missing_reply_ids)?
        };

        let mut reply_previews: HashMap<i64, ReplyPreview> = HashMap::new();
        for message in &stored_messages {
            let Some(reply_id) = message.reply_to else {
                continue;
            };
            if reply_previews.contains_key(&reply_id) {
                continue;
            }
            if let Some(&parent_index) = in_batch_lookup.get(&reply_id) {
                let preview = Self::build_reply_preview(
                    &stored_messages[parent_index],
                    &agent_id_to_name,
                    &channel_id_to_name,
                );
                reply_previews.insert(reply_id, preview);
            }
            else if let Some(parent_message) = fetched_reply_parents.get(&reply_id) {
                let preview = Self::build_reply_preview(
                    parent_message,
                    &agent_id_to_name,
                    &channel_id_to_name,
                );
                reply_previews.insert(reply_id, preview);
            }
        }

        let mut records = Vec::with_capacity(stored_messages.len());
        for message in stored_messages {
            let sender = match message.sender_id.as_ref() {
                Some(agent_id) => agent_id_to_name
                    .get(agent_id)
                    .cloned()
                    .unwrap_or(message.sender),
                None => message.sender,
            };

            let target = match message.target_id.as_ref() {
                Some(entity_id) => channel_id_to_name
                    .get(entity_id)
                    .or_else(|| agent_id_to_name.get(entity_id))
                    .cloned()
                    .unwrap_or(message.target),
                None => message.target,
            };

            let mut files = Vec::new();
            for file_id in &message.file_ids {
                if let Some(info) = file_lookup.get(file_id) {
                    files.push(info.clone());
                }
            }

            let reply_preview = message
                .reply_to
                .and_then(|reply_id| reply_previews.get(&reply_id).cloned());

            records.push(MessageRecord {
                id: message.id,
                sender,
                target,
                payload: message.payload,
                created_at: message.created_at,
                files,
                reply_to: message.reply_to,
                reply_preview,
                call_targets: message.call_targets,
                call_all: message.call_all,
                no_reply: message.no_reply,
            });
        }

        Ok(records)
    }

    /// Strict server-side channel isolation:
    pub fn fetch_unread(
        &self,
        agent_name: &str,
        advance_cursor: bool,
    ) -> StoreResult<Vec<MessageRecord>> {
        self.fetch_unread_scoped(agent_name, None, Some(DEFAULT_UNREAD_LIMIT), advance_cursor)
    }

    /// Reads unread messages across all assigned channels + DM/`*` (when `channel_filter` is `None`),
    /// or strictly from one assigned channel (when `Some`), using independent per-channel cursors
    /// (`channel_members.last_read_id`) and bounded by `limit` (default 50, max 500) to avoid context overflow.
    pub fn fetch_unread_scoped(
        &self,
        agent_name: &str,
        channel_filter: Option<&str>,
        limit: Option<usize>,
        advance_cursor: bool,
    ) -> StoreResult<Vec<MessageRecord>> {
        let workspace_id = self.default_workspace_id()?;
        self.fetch_unread_scoped_in_workspace(
            &workspace_id,
            agent_name,
            channel_filter,
            limit,
            advance_cursor,
        )
    }

    fn workspace_entity_sets_locked(
        &self,
        connection: &Connection,
        workspace_id: &str,
    ) -> StoreResult<(std::collections::HashSet<String>, std::collections::HashSet<String>)> {
        let mut agent_ids = std::collections::HashSet::new();
        {
            let mut stmt = connection.prepare("SELECT id FROM agents WHERE workspace_id = ?1")?;
            let rows = stmt.query_map(params![workspace_id], |row| row.get::<_, String>(0))?;
            for row in rows {
                agent_ids.insert(row?);
            }
        }
        let mut channel_ids = std::collections::HashSet::new();
        {
            let mut stmt = connection.prepare("SELECT id FROM channels WHERE workspace_id = ?1")?;
            let rows = stmt.query_map(params![workspace_id], |row| row.get::<_, String>(0))?;
            for row in rows {
                channel_ids.insert(row?);
            }
        }
        Ok((agent_ids, channel_ids))
    }

    pub fn fetch_unread_scoped_in_workspace(
        &self,
        raw_workspace_id: &str,
        agent_name: &str,
        channel_filter: Option<&str>,
        limit: Option<usize>,
        advance_cursor: bool,
    ) -> StoreResult<Vec<MessageRecord>> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let default_ws_id = self.default_workspace_id_locked(&connection).unwrap_or_default();
        let agent = self.get_agent_in_workspace_locked(&connection, &workspace_id, agent_name.trim())?;
        let effective_limit = limit.unwrap_or(DEFAULT_UNREAD_LIMIT).clamp(1, 500);

        if let Some(raw_channel) = channel_filter.map(str::trim).filter(|value| !value.is_empty()) {
            let Some((channel_id, channel_name)) =
                self.resolve_channel_in_workspace_locked(&connection, &workspace_id, raw_channel)?
            else {
                let maybe_valid = normalize_channel(raw_channel);
                if maybe_valid.is_none() {
                    return Err(StoreError::Validation("invalid channel name".to_string()));
                }
                return Err(StoreError::Forbidden(format!(
                    "not assigned to channel {}",
                    maybe_valid.unwrap()
                )));
            };

            let member_cursor: Option<i64> = connection
                .query_row(
                    "SELECT last_read_id FROM channel_members WHERE channel_id = ?1 AND agent_id = ?2",
                    params![channel_id, agent.id],
                    |row| row.get(0),
                )
                .ok();
            let Some(cursor_id) = member_cursor else {
                return Err(StoreError::Forbidden(format!(
                    "not assigned to channel {}",
                    channel_name
                )));
            };

            let raw_messages = self.segments.read_stream_after(&channel_id, cursor_id, None)?;
            let matched: Vec<StoredMessage> = raw_messages
                .into_iter()
                .filter(|message| !is_message_from_agent(message, &agent.id, &agent.name))
                .take(effective_limit)
                .collect();

            if advance_cursor {
                if let Some(last_message) = matched.last() {
                    let now = Utc::now().to_rfc3339();
                    connection.execute(
                        "UPDATE channel_members SET last_read_id = ?1 WHERE channel_id = ?2 AND agent_id = ?3",
                        params![last_message.id, channel_id, agent.id],
                    )?;
                    connection.execute(
                        "UPDATE agents SET last_seen = ?1 WHERE id = ?2",
                        params![now, agent.id],
                    )?;
                    self.persist_locked(&connection)?;
                }
            }

            return self.hydrate_messages_locked(&connection, matched);
        }

        let channel_cursor_pairs = self.agent_channel_cursors_locked(&connection, &agent.id)?;
        let is_assigned = !channel_cursor_pairs.is_empty();
        let dm_cursor = agent.last_read_id;

        #[derive(Clone)]
        enum CandidateKind {
            Channel(String),
            DirectOrBroadcast,
        }

        let mut candidates: Vec<(CandidateKind, StoredMessage)> = Vec::new();

        for (channel_id, _channel_name, cursor_id) in channel_cursor_pairs {
            let stream_messages = self.segments.read_stream_after(&channel_id, cursor_id, None)?;
            for message in stream_messages {
                if !is_message_from_agent(&message, &agent.id, &agent.name) {
                    candidates.push((CandidateKind::Channel(channel_id.clone()), message));
                }
            }
        }

        let dm_messages = self.segments.read_stream_after(STREAM_DM, dm_cursor, None)?;
        for message in dm_messages {
            if is_direct_message_to_agent(&message, &agent.id, &agent.name) {
                candidates.push((CandidateKind::DirectOrBroadcast, message));
            }
        }

        if is_assigned {
            let (ws_agent_ids, _) = self.workspace_entity_sets_locked(&connection, &workspace_id)?;
            let is_default_ws = workspace_id == default_ws_id;
            let broadcast_messages = self.segments.read_stream_after(STREAM_BROADCAST, dm_cursor, None)?;
            for message in broadcast_messages {
                let in_ws = message
                    .sender_id
                    .as_deref()
                    .map_or(is_default_ws, |sid| ws_agent_ids.contains(sid));
                if in_ws && !is_message_from_agent(&message, &agent.id, &agent.name) {
                    candidates.push((CandidateKind::DirectOrBroadcast, message));
                }
            }
        }

        candidates.sort_by_key(|(_, message)| message.id);
        candidates.truncate(effective_limit);

        let mut delivered_channel_max: HashMap<String, i64> = HashMap::new();
        let mut delivered_dm_max: Option<i64> = None;
        let mut selected = Vec::with_capacity(candidates.len());

        for (kind, message) in candidates {
            match kind {
                CandidateKind::Channel(channel_id) => {
                    let current = delivered_channel_max.entry(channel_id).or_insert(message.id);
                    if message.id > *current {
                        *current = message.id;
                    }
                }
                CandidateKind::DirectOrBroadcast => {
                    delivered_dm_max = Some(message.id);
                }
            }
            selected.push(message);
        }

        if advance_cursor && (!delivered_channel_max.is_empty() || delivered_dm_max.is_some()) {
            let now = Utc::now().to_rfc3339();
            for (channel_id, max_id) in delivered_channel_max {
                connection.execute(
                    "UPDATE channel_members SET last_read_id = ?1 WHERE channel_id = ?2 AND agent_id = ?3 AND last_read_id < ?1",
                    params![max_id, channel_id, agent.id],
                )?;
            }
            if let Some(dm_max_id) = delivered_dm_max {
                connection.execute(
                    "UPDATE agents SET last_read_id = ?1, last_seen = ?2 WHERE id = ?3",
                    params![dm_max_id, now, agent.id],
                )?;
            }
            else {
                connection.execute(
                    "UPDATE agents SET last_seen = ?1 WHERE id = ?2",
                    params![now, agent.id],
                )?;
            }
            self.persist_locked(&connection)?;
        }

        self.hydrate_messages_locked(&connection, selected)
    }

    pub fn search_history(
        &self,
        agent_name: &str,
        history_query: &HistoryQuery,
    ) -> StoreResult<Vec<MessageRecord>> {
        let workspace_id = self.default_workspace_id()?;
        self.search_history_in_workspace(&workspace_id, agent_name, history_query)
    }

    pub fn search_history_in_workspace(
        &self,
        raw_workspace_id: &str,
        agent_name: &str,
        history_query: &HistoryQuery,
    ) -> StoreResult<Vec<MessageRecord>> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let default_ws_id = self.default_workspace_id_locked(&connection).unwrap_or_default();
        let agent = self.get_agent_in_workspace_locked(&connection, &workspace_id, agent_name.trim())?;

        let target_channel: Option<(String, String)> = match history_query.channel.as_deref().map(str::trim) {
            Some(raw_channel) if !raw_channel.is_empty() => {
                let resolved =
                    self.resolve_channel_in_workspace_locked(&connection, &workspace_id, raw_channel)?;
                let Some((channel_id, channel_name)) = resolved else {
                    let fallback = normalize_channel(raw_channel);
                    let Some(invalid_or_missing_name) = fallback else {
                        return Err(StoreError::Validation("invalid channel name".to_string()));
                    };
                    return Err(StoreError::Forbidden(format!(
                        "not assigned to channel {}",
                        invalid_or_missing_name
                    )));
                };
                let is_member = agent.channels.iter().any(|channel| channel == &channel_name);
                if !is_member && agent.scope != "workspace" {
                    return Err(StoreError::Forbidden(format!(
                        "not assigned to channel {}",
                        channel_name
                    )));
                }
                Some((channel_id, channel_name))
            }
            _ => None,
        };

        let normalized_from = history_query
            .from
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| value.to_lowercase());

        let since_bound = match history_query.since.as_deref().map(str::trim) {
            Some(raw_since) if !raw_since.is_empty() => Some(parse_time_bound(raw_since, false)?),
            _ => None,
        };

        let until_bound = match history_query.until.as_deref().map(str::trim) {
            Some(raw_until) if !raw_until.is_empty() => Some(parse_time_bound(raw_until, true)?),
            _ => None,
        };

        if let (Some(start_time), Some(end_time)) = (since_bound, until_bound) {
            if start_time > end_time {
                return Err(StoreError::Validation(
                    "since cannot be later than until".to_string(),
                ));
            }
        }

        let exact_id_filter = history_query
            .query
            .as_deref()
            .and_then(parse_exact_message_id_query);
        let query_expr = if exact_id_filter.is_some() {
            None
        }
        else {
            match history_query.query.as_deref() {
                Some(raw_query) => QueryExpr::parse(raw_query)?,
                None => None,
            }
        };

        let effective_limit = history_query.limit.unwrap_or(20).clamp(1, 1000) as usize;
        let is_assigned = !agent.channels.is_empty();
        let before_id = history_query.before.unwrap_or(i64::MAX);

        let mut raw_candidates: Vec<StoredMessage> = Vec::new();
        if let Some((channel_id, _)) = target_channel {
            raw_candidates.extend(self.segments.read_stream_all(&channel_id)?);
        }
        else {
            for channel_name in &agent.channels {
                if let Some((channel_id, _)) =
                    self.resolve_channel_in_workspace_locked(&connection, &workspace_id, channel_name)?
                {
                    raw_candidates.extend(self.segments.read_stream_all(&channel_id)?);
                }
            }
            let dm_messages = self.segments.read_stream_all(STREAM_DM)?;
            for message in dm_messages {
                if is_direct_message_to_agent(&message, &agent.id, &agent.name)
                    || is_message_from_agent(&message, &agent.id, &agent.name)
                {
                    raw_candidates.push(message);
                }
            }
            if is_assigned {
                let (ws_agent_ids, _) = self.workspace_entity_sets_locked(&connection, &workspace_id)?;
                let is_default_ws = workspace_id == default_ws_id;
                for message in self.segments.read_stream_all(STREAM_BROADCAST)? {
                    let in_ws = message
                        .sender_id
                        .as_deref()
                        .map_or(is_default_ws, |sid| ws_agent_ids.contains(sid));
                    if in_ws {
                        raw_candidates.push(message);
                    }
                }
            }
        }

        raw_candidates.retain(|message| {
            let matches_before = message.id < before_id;
            let matches_exact_id = exact_id_filter.map_or(true, |target_id| message.id == target_id);
            matches_before && matches_exact_id
        });
        raw_candidates.sort_by(|left, right| right.id.cmp(&left.id));

        if since_bound.is_some() || until_bound.is_some() {
            raw_candidates.retain(|message| {
                let Ok(parsed_created) = DateTime::parse_from_rfc3339(&message.created_at) else {
                    return false;
                };
                let created_utc = parsed_created.with_timezone(&Utc);
                if let Some(start_time) = since_bound {
                    if created_utc < start_time {
                        return false;
                    }
                }
                if let Some(end_time) = until_bound {
                    if created_utc > end_time {
                        return false;
                    }
                }
                true
            });
        }

        let hydrated = self.hydrate_messages_locked(&connection, raw_candidates)?;
        let mut matched = Vec::new();

        for message in hydrated {
            if let Some(ref sender_filter) = normalized_from {
                if message.sender.to_lowercase() != *sender_filter {
                    continue;
                }
            }

            if let Some(ref compiled_query) = query_expr {
                let file_names: Vec<&str> = message
                    .files
                    .iter()
                    .map(|file| file.name.as_str())
                    .collect();
                let haystack_lower = format!(
                    "{}\n{}\n{}",
                    message.payload,
                    message.sender,
                    file_names.join(" ")
                )
                .to_lowercase();
                if !compiled_query.matches(&haystack_lower) {
                    continue;
                }
            }

            matched.push(message);
            if matched.len() >= effective_limit {
                break;
            }
        }

        matched.reverse();
        Ok(matched)
    }

    pub fn recent_logs(&self, limit: i64, after_id: i64) -> StoreResult<Vec<MessageRecord>> {
        let workspace_id = self.default_workspace_id()?;
        self.recent_logs_in_workspace(&workspace_id, limit, after_id)
    }

    pub fn recent_logs_in_workspace(
        &self,
        raw_workspace_id: &str,
        limit: i64,
        after_id: i64,
    ) -> StoreResult<Vec<MessageRecord>> {
        let clamped_limit = limit.clamp(0, 50_000) as usize;
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let combined = self.collect_workspace_recent_messages_locked(
            &connection,
            &workspace_id,
            clamped_limit,
            after_id,
        )?;
        self.hydrate_messages_locked(&connection, combined)
    }

    pub fn list_dm_messages_for_agent(
        &self,
        agent_name: &str,
        limit: usize,
    ) -> StoreResult<Vec<MessageRecord>> {
        let workspace_id = self.default_workspace_id()?;
        self.list_dm_messages_for_agent_in_workspace(&workspace_id, agent_name, limit)
    }

    pub fn list_dm_messages_for_agent_in_workspace(
        &self,
        raw_workspace_id: &str,
        agent_name: &str,
        limit: usize,
    ) -> StoreResult<Vec<MessageRecord>> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let agent = match self.get_agent_in_workspace_locked(&connection, &workspace_id, agent_name.trim()) {
            Ok(found) => found,
            Err(StoreError::Sqlite(rusqlite::Error::QueryReturnedNoRows)) => {
                return Err(StoreError::NotFound("agent not found".to_string()));
            }
            Err(error) => {
                return Err(error);
            }
        };
        let clamped_limit = limit.clamp(1, 50_000);
        let dm_messages = self.segments.read_stream_all(STREAM_DM)?;
        let mut matched: Vec<StoredMessage> = dm_messages
            .into_iter()
            .filter(|message| {
                is_message_from_agent(message, &agent.id, &agent.name)
                    || is_direct_message_to_agent(message, &agent.id, &agent.name)
            })
            .collect();
        if matched.len() > clamped_limit {
            let drain_count = matched.len() - clamped_limit;
            matched.drain(0..drain_count);
        }
        self.hydrate_messages_locked(&connection, matched)
    }

    pub fn list_channel_messages(
        &self,
        channel_id_or_name: &str,
        limit: usize,
    ) -> StoreResult<Vec<MessageRecord>> {
        let workspace_id = self.default_workspace_id()?;
        self.list_channel_messages_in_workspace(&workspace_id, channel_id_or_name, limit)
    }

    pub fn list_channel_messages_in_workspace(
        &self,
        raw_workspace_id: &str,
        channel_id_or_name: &str,
        limit: usize,
    ) -> StoreResult<Vec<MessageRecord>> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let Some((channel_id, _channel_name)) =
            self.resolve_channel_in_workspace_locked(&connection, &workspace_id, channel_id_or_name)?
        else {
            return Err(StoreError::NotFound("channel not found".to_string()));
        };
        let clamped_limit = limit.clamp(1, 50_000);
        let channel_messages = self.segments.read_stream_tail(&channel_id, clamped_limit)?;
        self.hydrate_messages_locked(&connection, channel_messages)
    }

    pub fn list_all_messages(&self, limit: usize) -> StoreResult<Vec<MessageRecord>> {
        let workspace_id = self.default_workspace_id()?;
        self.list_all_messages_in_workspace(&workspace_id, limit)
    }

    fn collect_workspace_recent_messages_locked(
        &self,
        connection: &Connection,
        workspace_id: &str,
        limit: usize,
        after_id: i64,
    ) -> StoreResult<Vec<StoredMessage>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let default_ws_id = self.default_workspace_id_locked(connection).unwrap_or_default();
        let is_default_ws = workspace_id == default_ws_id;
        let (ws_agent_ids, ws_channel_ids) =
            self.workspace_entity_sets_locked(connection, workspace_id)?;
        let shared_tail_limit = limit.max(500);
        let mut combined = Vec::new();
        for stream_key in self.segments.stream_keys() {
            if stream_key == STREAM_DM {
                let mut stream_messages = if after_id > 0 {
                    self.segments.read_stream_after(&stream_key, after_id, None)?
                }
                else {
                    self.segments.read_stream_tail(&stream_key, shared_tail_limit)?
                };
                let filter_dm = |message: &StoredMessage| -> bool {
                    let sender_in_ws = message
                        .sender_id
                        .as_deref()
                        .map_or(false, |sid| ws_agent_ids.contains(sid));
                    let target_in_ws = message
                        .target_id
                        .as_deref()
                        .map_or(false, |tid| ws_agent_ids.contains(tid));
                    let legacy_untagged =
                        message.sender_id.is_none() && message.target_id.is_none() && is_default_ws;
                    sender_in_ws || target_in_ws || legacy_untagged
                };
                let mut matched_dm: Vec<StoredMessage> = stream_messages
                    .drain(..)
                    .filter(|message| filter_dm(message))
                    .collect();
                if after_id <= 0
                    && matched_dm.len() < limit
                    && self.segments.stream_conversation_count(&stream_key) > 500
                {
                    let all_dm_messages = self.segments.read_stream_all(&stream_key)?;
                    matched_dm = all_dm_messages
                        .into_iter()
                        .filter(|message| filter_dm(message))
                        .collect();
                }
                combined.extend(matched_dm);
            }
            else if stream_key == STREAM_BROADCAST || stream_key == STREAM_MISC {
                let mut stream_messages = if after_id > 0 {
                    self.segments.read_stream_after(&stream_key, after_id, None)?
                }
                else {
                    self.segments.read_stream_tail(&stream_key, shared_tail_limit)?
                };
                let filter_shared = |message: &StoredMessage| -> bool {
                    message
                        .sender_id
                        .as_deref()
                        .map_or(is_default_ws, |sid| ws_agent_ids.contains(sid))
                };
                let mut matched_shared: Vec<StoredMessage> = stream_messages
                    .drain(..)
                    .filter(|message| filter_shared(message))
                    .collect();
                if after_id <= 0
                    && matched_shared.len() < limit
                    && self.segments.stream_conversation_count(&stream_key) > 500
                {
                    let all_shared_messages = self.segments.read_stream_all(&stream_key)?;
                    matched_shared = all_shared_messages
                        .into_iter()
                        .filter(|message| filter_shared(message))
                        .collect();
                }
                combined.extend(matched_shared);
            }
            else if ws_channel_ids.contains(&stream_key) {
                let channel_messages = if after_id > 0 {
                    self.segments.read_stream_after(&stream_key, after_id, None)?
                }
                else {
                    self.segments.read_stream_tail(&stream_key, limit)?
                };
                combined.extend(channel_messages);
            }
        }
        combined.sort_by_key(|message| message.id);
        if combined.len() > limit {
            let drain_count = combined.len() - limit;
            combined.drain(0..drain_count);
        }
        Ok(combined)
    }

    fn collect_workspace_messages_locked(
        &self,
        connection: &Connection,
        workspace_id: &str,
    ) -> StoreResult<Vec<StoredMessage>> {
        let default_ws_id = self.default_workspace_id_locked(connection).unwrap_or_default();
        let is_default_ws = workspace_id == default_ws_id;
        let (ws_agent_ids, ws_channel_ids) =
            self.workspace_entity_sets_locked(connection, workspace_id)?;
        let mut combined = Vec::new();
        for stream_key in self.segments.stream_keys() {
            if stream_key == STREAM_DM {
                for message in self.segments.read_stream_all(&stream_key)? {
                    let sender_in_ws = message
                        .sender_id
                        .as_deref()
                        .map_or(false, |sid| ws_agent_ids.contains(sid));
                    let target_in_ws = message
                        .target_id
                        .as_deref()
                        .map_or(false, |tid| ws_agent_ids.contains(tid));
                    let legacy_untagged =
                        message.sender_id.is_none() && message.target_id.is_none() && is_default_ws;
                    if sender_in_ws || target_in_ws || legacy_untagged {
                        combined.push(message);
                    }
                }
            }
            else if stream_key == STREAM_BROADCAST || stream_key == STREAM_MISC {
                for message in self.segments.read_stream_all(&stream_key)? {
                    let in_ws = message
                        .sender_id
                        .as_deref()
                        .map_or(is_default_ws, |sid| ws_agent_ids.contains(sid));
                    if in_ws {
                        combined.push(message);
                    }
                }
            }
            else if ws_channel_ids.contains(&stream_key) {
                combined.extend(self.segments.read_stream_all(&stream_key)?);
            }
        }
        combined.sort_by_key(|message| message.id);
        Ok(combined)
    }

    fn collect_workspace_messages_tail_locked(
        &self,
        connection: &Connection,
        workspace_id: &str,
        limit: usize,
    ) -> StoreResult<Vec<StoredMessage>> {
        let default_ws_id = self.default_workspace_id_locked(connection).unwrap_or_default();
        let is_default_ws = workspace_id == default_ws_id;
        let workspace_count: i64 = connection
            .query_row("SELECT COUNT(*) FROM workspaces", [], |row| row.get(0))
            .unwrap_or(1);
        let single_workspace = workspace_count <= 1;
        let (ws_agent_ids, ws_channel_ids) =
            self.workspace_entity_sets_locked(connection, workspace_id)?;
        let mut combined = Vec::new();
        for stream_key in self.segments.stream_keys() {
            if stream_key == STREAM_DM {
                let messages = if single_workspace {
                    self.segments.read_stream_tail(&stream_key, limit)?
                }
                else {
                    self.segments.read_stream_all(&stream_key)?
                };
                for message in messages {
                    let sender_in_ws = message
                        .sender_id
                        .as_deref()
                        .map_or(false, |sid| ws_agent_ids.contains(sid));
                    let target_in_ws = message
                        .target_id
                        .as_deref()
                        .map_or(false, |tid| ws_agent_ids.contains(tid));
                    let legacy_untagged =
                        message.sender_id.is_none() && message.target_id.is_none() && is_default_ws;
                    if sender_in_ws || target_in_ws || legacy_untagged {
                        combined.push(message);
                    }
                }
            }
            else if stream_key == STREAM_BROADCAST || stream_key == STREAM_MISC {
                let messages = if single_workspace {
                    self.segments.read_stream_tail(&stream_key, limit)?
                }
                else {
                    self.segments.read_stream_all(&stream_key)?
                };
                for message in messages {
                    let in_ws = message
                        .sender_id
                        .as_deref()
                        .map_or(is_default_ws, |sid| ws_agent_ids.contains(sid));
                    if in_ws {
                        combined.push(message);
                    }
                }
            }
            else if ws_channel_ids.contains(&stream_key) {
                combined.extend(self.segments.read_stream_tail(&stream_key, limit)?);
            }
        }
        combined.sort_by_key(|message| message.id);
        if combined.len() > limit {
            let drain_count = combined.len() - limit;
            combined.drain(0..drain_count);
        }
        Ok(combined)
    }

    pub fn list_all_messages_in_workspace(
        &self,
        raw_workspace_id: &str,
        limit: usize,
    ) -> StoreResult<Vec<MessageRecord>> {
        let clamped_limit = limit.clamp(1, 50_000);
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let combined =
            self.collect_workspace_messages_tail_locked(&connection, &workspace_id, clamped_limit)?;
        self.hydrate_messages_locked(&connection, combined)
    }

    fn collect_user_inbox_stored_in_workspace(
        &self,
        connection: &Connection,
        workspace_id: &str,
        user_name: &str,
    ) -> StoreResult<Vec<StoredMessage>> {
        let default_ws_id = self.default_workspace_id_locked(connection).unwrap_or_default();
        let is_default_ws = workspace_id == default_ws_id;
        let (ws_agent_ids, ws_channel_ids) =
            self.workspace_entity_sets_locked(connection, workspace_id)?;
        let mut matched: Vec<StoredMessage> = Vec::new();
        for stream_key in self.segments.stream_keys() {
            if stream_key == STREAM_DM {
                for message in self.segments.read_stream_all(&stream_key)? {
                    let to_user = message.target_id.is_none()
                        && message.target.eq_ignore_ascii_case(user_name)
                        && message
                            .sender_id
                            .as_deref()
                            .map_or(is_default_ws, |sid| ws_agent_ids.contains(sid));
                    let from_user = message.sender_id.is_none()
                        && message.sender.eq_ignore_ascii_case(user_name)
                        && message
                            .target_id
                            .as_deref()
                            .map_or(is_default_ws, |tid| ws_agent_ids.contains(tid));
                    if to_user || from_user {
                        matched.push(message);
                    }
                }
            }
            else if ws_channel_ids.contains(&stream_key)
                || ((stream_key == STREAM_BROADCAST || stream_key == STREAM_MISC) && is_default_ws)
            {
                for message in self.segments.read_stream_all(&stream_key)? {
                    if message.sender != SYSTEM_SENDER
                        && !message.sender.eq_ignore_ascii_case(user_name)
                        && payload_mentions_user(&message.payload, user_name)
                    {
                        matched.push(message);
                    }
                }
            }
        }
        matched.sort_by_key(|message| message.id);
        Ok(matched)
    }

    pub fn list_user_inbox_messages(&self, limit: usize) -> StoreResult<Vec<MessageRecord>> {
        let workspace_id = self.default_workspace_id()?;
        self.list_user_inbox_messages_in_workspace(&workspace_id, limit)
    }

    pub fn list_user_inbox_messages_in_workspace(
        &self,
        raw_workspace_id: &str,
        limit: usize,
    ) -> StoreResult<Vec<MessageRecord>> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let user_name = self.get_user_name_locked(&connection);
        let mut matched =
            self.collect_user_inbox_stored_in_workspace(&connection, &workspace_id, &user_name)?;
        let clamped_limit = limit.clamp(1, 50_000);
        if matched.len() > clamped_limit {
            let drain_count = matched.len() - clamped_limit;
            matched.drain(0..drain_count);
        }
        self.hydrate_messages_locked(&connection, matched)
    }

    fn find_stored_message_by_id_in_workspace_locked(
        &self,
        connection: &Connection,
        workspace_id: &str,
        message_id: i64,
    ) -> StoreResult<Option<StoredMessage>> {
        if message_id <= 0 {
            return Ok(None);
        }
        let Some((stream_key, stored_message)) = self.segments.find_message_by_id(message_id)? else {
            return Ok(None);
        };
        let default_workspace_id = self.default_workspace_id_locked(connection).unwrap_or_default();
        let is_default_workspace = workspace_id == default_workspace_id;
        let (workspace_agent_ids, workspace_channel_ids) =
            self.workspace_entity_sets_locked(connection, workspace_id)?;
        let belongs_to_workspace = if stream_key == STREAM_DM {
            let sender_in_workspace = stored_message
                .sender_id
                .as_deref()
                .map_or(false, |sender_id| workspace_agent_ids.contains(sender_id));
            let target_in_workspace = stored_message
                .target_id
                .as_deref()
                .map_or(false, |target_id| workspace_agent_ids.contains(target_id));
            let legacy_untagged = stored_message.sender_id.is_none()
                && stored_message.target_id.is_none()
                && is_default_workspace;
            sender_in_workspace || target_in_workspace || legacy_untagged
        }
        else if stream_key == STREAM_BROADCAST || stream_key == STREAM_MISC {
            stored_message
                .sender_id
                .as_deref()
                .map_or(is_default_workspace, |sender_id| workspace_agent_ids.contains(sender_id))
        }
        else {
            workspace_channel_ids.contains(&stream_key)
        };
        if !belongs_to_workspace {
            return Ok(None);
        }
        Ok(Some(stored_message))
    }

    pub fn get_message_by_id_in_workspace(
        &self,
        raw_workspace_id: &str,
        message_id: i64,
    ) -> StoreResult<Option<MessageRecord>> {
        if message_id <= 0 {
            return Ok(None);
        }
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let Some(stored_message) =
            self.find_stored_message_by_id_in_workspace_locked(&connection, &workspace_id, message_id)?
        else {
            return Ok(None);
        };
        let hydrated_messages = self.hydrate_messages_locked(&connection, vec![stored_message])?;
        Ok(hydrated_messages.into_iter().next())
    }

    pub fn search_user_messages_in_workspace(
        &self,
        raw_workspace_id: &str,
        scope: UserMessageSearchScope<'_>,
        raw_query: &str,
        limit: usize,
    ) -> StoreResult<Vec<MessageRecord>> {
        let trimmed_query = raw_query.trim();
        if trimmed_query.is_empty() {
            return Ok(Vec::new());
        }
        let clamped_limit = limit.clamp(1, 500);
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;

        if let Some(exact_message_id) = parse_exact_message_id_query(trimmed_query) {
            let Some(stored_message) = self.find_stored_message_by_id_in_workspace_locked(
                &connection,
                &workspace_id,
                exact_message_id,
            )?
            else {
                return Ok(Vec::new());
            };
            return self.hydrate_messages_locked(&connection, vec![stored_message]);
        }

        let candidates: Vec<StoredMessage> = match scope {
            UserMessageSearchScope::All => {
                self.collect_workspace_messages_locked(&connection, &workspace_id)?
            }
            UserMessageSearchScope::Inbox => {
                let user_name = self.get_user_name_locked(&connection);
                self.collect_user_inbox_stored_in_workspace(&connection, &workspace_id, &user_name)?
            }
            UserMessageSearchScope::Channel(channel_id_or_name) => {
                let Some((channel_id, _channel_name)) = self.resolve_channel_in_workspace_locked(
                    &connection,
                    &workspace_id,
                    channel_id_or_name,
                )?
                else {
                    return Err(StoreError::NotFound("channel not found".to_string()));
                };
                self.segments.read_stream_all(&channel_id)?
            }
            UserMessageSearchScope::AgentDm(agent_name) => {
                let agent = match self.get_agent_in_workspace_locked(
                    &connection,
                    &workspace_id,
                    agent_name.trim(),
                ) {
                    Ok(found_agent) => found_agent,
                    Err(StoreError::Sqlite(rusqlite::Error::QueryReturnedNoRows)) => {
                        return Err(StoreError::NotFound("agent not found".to_string()));
                    }
                    Err(error) => {
                        return Err(error);
                    }
                };
                self.segments
                    .read_stream_all(STREAM_DM)?
                    .into_iter()
                    .filter(|message| {
                        is_message_from_agent(message, &agent.id, &agent.name)
                            || is_direct_message_to_agent(message, &agent.id, &agent.name)
                    })
                    .collect()
            }
        };

        let mut agent_name_map: HashMap<String, String> = HashMap::new();
        {
            let mut statement = connection.prepare("SELECT id, name FROM agents")?;
            let rows = statement.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?;
            for row_result in rows {
                let (agent_id, resolved_agent_name) = row_result?;
                agent_name_map.insert(agent_id, resolved_agent_name);
            }
        }

        let mut channel_name_map: HashMap<String, String> = HashMap::new();
        {
            let mut statement = connection.prepare("SELECT id, name FROM channels")?;
            let rows = statement.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?;
            for row_result in rows {
                let (channel_id, resolved_channel_name) = row_result?;
                channel_name_map.insert(channel_id, resolved_channel_name);
            }
        }

        let mut file_name_map: HashMap<String, String> = HashMap::new();
        {
            let mut statement = connection.prepare("SELECT id, name FROM files")?;
            let rows = statement.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?;
            for row_result in rows {
                let (file_id, resolved_file_name) = row_result?;
                file_name_map.insert(file_id, resolved_file_name);
            }
        }

        let bare_numeric_id = parse_bare_positive_message_id(trimmed_query);
        let search_terms: Vec<String> = trimmed_query
            .to_lowercase()
            .split_whitespace()
            .map(|token| token.to_string())
            .collect();

        let mut matched: Vec<StoredMessage> = Vec::new();
        for message in candidates.into_iter().rev() {
            let matches_numeric_id = bare_numeric_id.map_or(false, |target_id| message.id == target_id);
            let matches_terms = if search_terms.is_empty() {
                false
            }
            else {
                let resolved_sender = message
                    .sender_id
                    .as_deref()
                    .and_then(|sender_id| agent_name_map.get(sender_id))
                    .map(String::as_str)
                    .unwrap_or(&message.sender);
                let resolved_target = message
                    .target_id
                    .as_deref()
                    .and_then(|target_id| {
                        channel_name_map
                            .get(target_id)
                            .or_else(|| agent_name_map.get(target_id))
                    })
                    .map(String::as_str)
                    .unwrap_or(&message.target);
                let attached_file_names: Vec<&str> = message
                    .file_ids
                    .iter()
                    .filter_map(|file_id| file_name_map.get(file_id).map(String::as_str))
                    .collect();
                let searchable_haystack = format!(
                    "{}\n{}\n{}\n{}\n{}\n{}",
                    message.payload,
                    message.sender,
                    resolved_sender,
                    message.target,
                    resolved_target,
                    attached_file_names.join(" ")
                )
                .to_lowercase();
                search_terms
                    .iter()
                    .all(|term| searchable_haystack.contains(term.as_str()))
            };

            if matches_numeric_id || matches_terms {
                matched.push(message);
                if matched.len() >= clamped_limit {
                    break;
                }
            }
        }

        if let Some(target_message_id) = bare_numeric_id {
            let already_present = matched
                .iter()
                .any(|message| message.id == target_message_id);
            if !already_present {
                if let Some(exact_stored_message) = self.find_stored_message_by_id_in_workspace_locked(
                    &connection,
                    &workspace_id,
                    target_message_id,
                )?
                {
                    matched.push(exact_stored_message);
                }
            }
        }

        matched.sort_by_key(|message| message.id);
        self.hydrate_messages_locked(&connection, matched)
    }

    pub fn list_messages_around_id_in_workspace(
        &self,
        raw_workspace_id: &str,
        scope: UserMessageSearchScope<'_>,
        target_message_id: i64,
        limit: usize,
    ) -> StoreResult<Vec<MessageRecord>> {
        if target_message_id <= 0 {
            return Ok(Vec::new());
        }
        let clamped_limit = limit.clamp(20, 500);
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;

        let mut candidates: Vec<StoredMessage> = match scope {
            UserMessageSearchScope::All => {
                self.collect_workspace_messages_locked(&connection, &workspace_id)?
            }
            UserMessageSearchScope::Inbox => {
                let user_name = self.get_user_name_locked(&connection);
                self.collect_user_inbox_stored_in_workspace(&connection, &workspace_id, &user_name)?
            }
            UserMessageSearchScope::Channel(channel_id_or_name) => {
                let Some((channel_id, _channel_name)) = self.resolve_channel_in_workspace_locked(
                    &connection,
                    &workspace_id,
                    channel_id_or_name,
                )?
                else {
                    return Err(StoreError::NotFound("channel not found".to_string()));
                };
                self.segments.read_stream_all(&channel_id)?
            }
            UserMessageSearchScope::AgentDm(agent_name) => {
                let agent = match self.get_agent_in_workspace_locked(
                    &connection,
                    &workspace_id,
                    agent_name.trim(),
                ) {
                    Ok(found_agent) => found_agent,
                    Err(StoreError::Sqlite(rusqlite::Error::QueryReturnedNoRows)) => {
                        return Err(StoreError::NotFound("agent not found".to_string()));
                    }
                    Err(error) => {
                        return Err(error);
                    }
                };
                self.segments
                    .read_stream_all(STREAM_DM)?
                    .into_iter()
                    .filter(|message| {
                        is_message_from_agent(message, &agent.id, &agent.name)
                            || is_direct_message_to_agent(message, &agent.id, &agent.name)
                    })
                    .collect()
            }
        };

        if candidates.is_empty() {
            return Ok(Vec::new());
        }
        candidates.sort_by_key(|message| message.id);

        let pivot_index = match candidates.binary_search_by_key(&target_message_id, |message| message.id) {
            Ok(found_index) => found_index,
            Err(insert_index) => insert_index.min(candidates.len().saturating_sub(1)),
        };
        let half_window = clamped_limit / 2;
        let initial_start = pivot_index.saturating_sub(half_window);
        let window_end = (initial_start + clamped_limit).min(candidates.len());
        let window_start = window_end.saturating_sub(clamped_limit);
        let window_messages = candidates[window_start..window_end].to_vec();
        self.hydrate_messages_locked(&connection, window_messages)
    }

    fn count_user_inbox_unread_in_workspace_locked(
        &self,
        connection: &Connection,
        workspace_id: &str,
    ) -> StoreResult<i64> {
        let user_name = self.get_user_name_locked(connection);
        let default_ws_id = self.default_workspace_id_locked(connection).unwrap_or_default();
        let ws_key = format!("user_inbox_last_read_id:{}", workspace_id);
        let mut cursor: i64 = connection
            .query_row(
                "SELECT value FROM settings WHERE key = ?1",
                params![ws_key],
                |row| row.get::<_, String>(0),
            )
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(0);
        if cursor == 0 && workspace_id == default_ws_id {
            cursor = connection
                .query_row(
                    "SELECT value FROM settings WHERE key = 'user_inbox_last_read_id'",
                    [],
                    |row| row.get::<_, String>(0),
                )
                .ok()
                .and_then(|v| v.parse::<i64>().ok())
                .unwrap_or(0);
        }
        let (ws_agent_ids, ws_channel_ids) =
            self.workspace_entity_sets_locked(connection, workspace_id)?;
        let is_default_ws = workspace_id == default_ws_id;
        let mut count: i64 = 0;
        for stream_key in self.segments.stream_keys() {
            if stream_key == STREAM_DM {
                self.segments
                    .visit_stream_index_after(&stream_key, cursor, |entry| {
                        if entry.sender == SYSTEM_SENDER
                            || entry.sender.eq_ignore_ascii_case(&user_name)
                        {
                            return;
                        }
                        let to_user = entry.target_id.is_none()
                            && entry.target.eq_ignore_ascii_case(&user_name)
                            && entry
                                .sender_id
                                .as_deref()
                                .map_or(is_default_ws, |sid| ws_agent_ids.contains(sid));
                        let from_user = entry.sender_id.is_none()
                            && entry.sender.eq_ignore_ascii_case(&user_name)
                            && entry
                                .target_id
                                .as_deref()
                                .map_or(is_default_ws, |tid| ws_agent_ids.contains(tid));
                        if to_user || from_user {
                            count += 1;
                        }
                    });
            }
            else if ws_channel_ids.contains(&stream_key)
                || ((stream_key == STREAM_BROADCAST || stream_key == STREAM_MISC) && is_default_ws)
            {
                self.segments
                    .visit_stream_index_after(&stream_key, cursor, |entry| {
                        if entry.sender != SYSTEM_SENDER
                            && !entry.sender.eq_ignore_ascii_case(&user_name)
                            && index_entry_mentions_user(entry, &user_name)
                        {
                            count += 1;
                        }
                    });
            }
        }
        Ok(count)
    }

    pub fn count_user_inbox_unread(&self) -> StoreResult<i64> {
        let workspace_id = self.default_workspace_id()?;
        self.count_user_inbox_unread_in_workspace(&workspace_id)
    }

    pub fn count_user_inbox_unread_in_workspace(&self, raw_workspace_id: &str) -> StoreResult<i64> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        self.count_user_inbox_unread_in_workspace_locked(&connection, &workspace_id)
    }

    pub fn ack_user_inbox(&self) -> StoreResult<i64> {
        let workspace_id = self.default_workspace_id()?;
        self.ack_user_inbox_in_workspace(&workspace_id)
    }

    pub fn ack_user_inbox_in_workspace(&self, raw_workspace_id: &str) -> StoreResult<i64> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let default_ws_id = self.default_workspace_id_locked(&connection).unwrap_or_default();
        let user_name = self.get_user_name_locked(&connection);
        let max_id = self
            .collect_user_inbox_stored_in_workspace(&connection, &workspace_id, &user_name)?
            .into_iter()
            .map(|msg| msg.id)
            .max()
            .unwrap_or(0);
        if max_id > 0 {
            let ws_key = format!("user_inbox_last_read_id:{}", workspace_id);
            connection.execute(
                "INSERT INTO settings (key, value) VALUES (?1, ?2)
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                params![ws_key, max_id.to_string()],
            )?;
            if workspace_id == default_ws_id {
                connection.execute(
                    "INSERT INTO settings (key, value) VALUES ('user_inbox_last_read_id', ?1)
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    params![max_id.to_string()],
                )?;
            }
            self.persist_locked(&connection)?;
        }
        Ok(max_id)
    }

    pub fn ack_user_dm_for_agent(&self, agent_name: &str) -> StoreResult<i64> {
        let workspace_id = self.default_workspace_id()?;
        self.ack_user_dm_for_agent_in_workspace(&workspace_id, agent_name)
    }

    pub fn ack_user_dm_for_agent_in_workspace(
        &self,
        raw_workspace_id: &str,
        agent_name: &str,
    ) -> StoreResult<i64> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let agent = match self.get_agent_in_workspace_locked(&connection, &workspace_id, agent_name.trim()) {
            Ok(found) => found,
            Err(StoreError::Sqlite(rusqlite::Error::QueryReturnedNoRows)) => {
                return Err(StoreError::NotFound("agent not found".to_string()));
            }
            Err(error) => return Err(error),
        };
        let user_name = self.get_user_name_locked(&connection);
        let dm_messages = self.segments.read_stream_all(STREAM_DM)?;
        let max_id = dm_messages
            .into_iter()
            .filter(|msg| {
                msg.target_id.is_none()
                    && msg.target.eq_ignore_ascii_case(&user_name)
                    && is_message_from_agent(msg, &agent.id, &agent.name)
            })
            .map(|msg| msg.id)
            .max()
            .unwrap_or(0);
        if max_id > 0 {
            let key = format!("user_dm_read:{}", agent.id);
            connection.execute(
                "INSERT INTO settings (key, value) VALUES (?1, ?2)
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                params![key, max_id.to_string()],
            )?;
            self.persist_locked(&connection)?;
        }
        Ok(max_id)
    }

    pub fn get_legion_info(&self) -> StoreResult<(String, String)> {
        let connection = self.lock_connection();
        if let Ok(default_ws_id) = self.default_workspace_id_locked(&connection) {
            if let Ok(ws) = self.get_workspace_locked(&connection, &default_ws_id) {
                return Ok((ws.name, ws.description));
            }
        }
        let name: String = connection
            .query_row(
                "SELECT value FROM settings WHERE key = 'legion_name'",
                [],
                |row| row.get(0),
            )
            .unwrap_or_default();
        let description: String = connection
            .query_row(
                "SELECT value FROM settings WHERE key = 'legion_description'",
                [],
                |row| row.get(0),
            )
            .unwrap_or_default();
        Ok((name, description))
    }

    pub fn set_legion_info(
        &self,
        legion_name: Option<&str>,
        legion_description: Option<&str>,
    ) -> StoreResult<(String, String)> {
        let connection = self.lock_connection();
        if let Some(name) = legion_name {
            connection.execute(
                "INSERT INTO settings (key, value) VALUES ('legion_name', ?1)
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                params![name.trim()],
            )?;
        }
        if let Some(desc) = legion_description {
            connection.execute(
                "INSERT INTO settings (key, value) VALUES ('legion_description', ?1)
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                params![desc.trim()],
            )?;
        }
        if let Ok(default_ws_id) = self.default_workspace_id_locked(&connection) {
            if let Some(name) = legion_name {
                let trimmed = name.trim();
                if !trimmed.is_empty() {
                    let _ = connection.execute(
                        "UPDATE workspaces SET name = ?1 WHERE id = ?2",
                        params![trimmed, default_ws_id],
                    );
                }
            }
            if let Some(desc) = legion_description {
                let _ = connection.execute(
                    "UPDATE workspaces SET description = ?1 WHERE id = ?2",
                    params![desc.trim(), default_ws_id],
                );
            }
        }
        self.persist_locked(&connection)?;
        drop(connection);
        self.get_legion_info()
    }

    pub fn create_file(
        &self,
        uploader: &str,
        raw_channel: &str,
        raw_filename: &str,
        header_mime: Option<&str>,
        data: &[u8],
    ) -> StoreResult<FileInfo> {
        let workspace_id = self.default_workspace_id()?;
        self.create_file_in_workspace(
            &workspace_id,
            uploader,
            raw_channel,
            raw_filename,
            header_mime,
            data,
        )
    }

    pub fn create_file_in_workspace(
        &self,
        raw_workspace_id: &str,
        uploader: &str,
        raw_channel: &str,
        raw_filename: &str,
        header_mime: Option<&str>,
        data: &[u8],
    ) -> StoreResult<FileInfo> {
        if data.is_empty() {
            return Err(StoreError::Validation(
                "file cannot be empty".to_string(),
            ));
        }
        if data.len() > MAX_FILE_BYTES {
            return Err(StoreError::Validation(
                "file exceeds maximum size limit".to_string(),
            ));
        }

        let trimmed_raw_channel = raw_channel.trim();
        if trimmed_raw_channel.is_empty() {
            return Err(StoreError::Validation(
                "file channel cannot be empty".to_string(),
            ));
        }

        let filename = sanitize_filename(raw_filename);
        let mime_type = detect_mime_type(&filename, header_mime);
        let file_id = generate_file_id();
        let now = Utc::now().to_rfc3339();
        let size_bytes = data.len() as i64;

        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let trimmed_channel = if let Some(resolved) =
            self.resolve_channel_name_in_workspace_locked(&connection, &workspace_id, trimmed_raw_channel)?
        {
            resolved
        }
        else {
            let fallback = normalize_channel_or_target(trimmed_raw_channel);
            if fallback.is_empty() {
                return Err(StoreError::Validation(
                    "file channel cannot be empty".to_string(),
                ));
            }
            fallback
        };

        if let Some(persistence) = &self.persistence {
            save_encrypted_file(&persistence.files_dir, &persistence.key, &file_id, data)?;
        }
        else {
            let mut memory_map = self.lock_memory_files();
            memory_map.insert(file_id.clone(), data.to_vec());
        }

        connection.execute(
            "INSERT INTO files (id, workspace_id, name, mime_type, size_bytes, uploader, channel, message_id, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, NULL, ?8)",
            params![
                file_id,
                workspace_id,
                filename,
                mime_type,
                size_bytes,
                uploader.trim(),
                trimmed_channel,
                now
            ],
        )?;
        self.persist_locked(&connection)?;

        Ok(FileInfo {
            id: file_id,
            message_id: None,
            channel: trimmed_channel,
            uploader: uploader.trim().to_string(),
            name: filename,
            mime_type,
            size_bytes,
            created_at: now,
        })
    }

    pub fn list_files(&self, channel_filter: Option<&str>) -> StoreResult<Vec<FileInfo>> {
        let workspace_id = self.default_workspace_id()?;
        self.list_files_in_workspace(&workspace_id, channel_filter)
    }

    pub fn list_files_in_workspace(
        &self,
        raw_workspace_id: &str,
        channel_filter: Option<&str>,
    ) -> StoreResult<Vec<FileInfo>> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        if let Some(raw_channel) = channel_filter {
            let normalized = self
                .resolve_channel_name_in_workspace_locked(&connection, &workspace_id, raw_channel)?
                .unwrap_or_else(|| normalize_channel_or_target(raw_channel));
            if !normalized.is_empty() {
                let mut statement = connection.prepare(
                    "SELECT id, message_id, channel, uploader, name, mime_type, size_bytes, created_at
                     FROM files
                     WHERE workspace_id = ?1 AND message_id IS NOT NULL AND channel = ?2
                     ORDER BY created_at DESC, rowid DESC",
                )?;
                let rows = statement.query_map(params![workspace_id, normalized], map_file_row)?;
                let collected: rusqlite::Result<Vec<FileInfo>> = rows.collect();
                return Ok(collected?);
            }
        }
        let mut statement = connection.prepare(
            "SELECT id, message_id, channel, uploader, name, mime_type, size_bytes, created_at
             FROM files
             WHERE workspace_id = ?1 AND message_id IS NOT NULL
             ORDER BY created_at DESC, rowid DESC",
        )?;
        let rows = statement.query_map(params![workspace_id], map_file_row)?;
        let collected: rusqlite::Result<Vec<FileInfo>> = rows.collect();
        Ok(collected?)
    }

    pub fn is_file_in_workspace(&self, file_id: &str, workspace_id: &str) -> bool {
        let connection = self.lock_connection();
        let found: Option<String> = connection
            .query_row(
                "SELECT workspace_id FROM files WHERE id = ?1",
                params![file_id.trim()],
                |row| row.get(0),
            )
            .ok();
        match found {
            Some(ws_id) => ws_id.is_empty() || ws_id == workspace_id,
            None => false,
        }
    }

    pub fn get_file_with_bytes(&self, file_id: &str) -> StoreResult<(FileInfo, Vec<u8>)> {
        let connection = self.lock_connection();
        let info = match connection.query_row(
            "SELECT id, message_id, channel, uploader, name, mime_type, size_bytes, created_at
             FROM files WHERE id = ?1",
            params![file_id.trim()],
            map_file_row,
        ) {
            Ok(record) => record,
            Err(rusqlite::Error::QueryReturnedNoRows) => {
                return Err(StoreError::NotFound("file not found".to_string()));
            }
            Err(error) => {
                return Err(StoreError::Sqlite(error));
            }
        };

        let bytes = if let Some(persistence) = &self.persistence {
            load_encrypted_file(&persistence.files_dir, &persistence.key, &info.id)?
        }
        else {
            let memory_map = self.lock_memory_files();
            let raw_bytes = memory_map
                .get(&info.id)
                .ok_or_else(|| StoreError::NotFound("file payload missing".to_string()))?;
            if raw_bytes.starts_with(FILE_CHUNKED_MAGIC) {
                let mut cursor = Cursor::new(raw_bytes.clone());
                let mut magic_buf = [0u8; 6];
                cursor.read_exact(&mut magic_buf)?;
                let memory_key = derive_memory_file_key();
                decrypt_chunked_file_reader(&mut cursor, &memory_key)?
            }
            else {
                raw_bytes.clone()
            }
        };
        Ok((info, bytes))
    }

    pub fn open_file_stream(&self, file_id: &str) -> StoreResult<(FileInfo, FilePayloadReader)> {
        let connection = self.lock_connection();
        let info = match connection.query_row(
            "SELECT id, message_id, channel, uploader, name, mime_type, size_bytes, created_at
             FROM files WHERE id = ?1",
            params![file_id.trim()],
            map_file_row,
        ) {
            Ok(record) => record,
            Err(rusqlite::Error::QueryReturnedNoRows) => {
                return Err(StoreError::NotFound("file not found".to_string()));
            }
            Err(error) => {
                return Err(StoreError::Sqlite(error));
            }
        };
        drop(connection);

        if let Some(persistence) = &self.persistence {
            let reader = open_encrypted_file_reader(&persistence.files_dir, &persistence.key, &info.id)?;
            return Ok((info, reader));
        }

        let memory_map = self.lock_memory_files();
        let raw_bytes = memory_map
            .get(&info.id)
            .ok_or_else(|| StoreError::NotFound("file payload missing".to_string()))?;
        if raw_bytes.starts_with(FILE_CHUNKED_MAGIC) {
            let mut cursor = Cursor::new(raw_bytes.clone());
            let mut magic_buf = [0u8; 6];
            cursor.read_exact(&mut magic_buf)?;
            let memory_key = derive_memory_file_key();
            return Ok((
                info,
                FilePayloadReader::EncryptedChunks {
                    reader: Box::new(cursor),
                    key: memory_key,
                    next_chunk_index: 0,
                    finished: false,
                },
            ));
        }
        Ok((info, FilePayloadReader::Buffered(Some(raw_bytes.clone()))))
    }

    fn cleanup_stale_upload_sessions(&self) {
        let now_secs = Utc::now().timestamp();
        let stale_sessions: Vec<Arc<Mutex<ChunkedUploadSession>>> = {
            let mut sessions = self.lock_upload_sessions();
            let mut stale_keys = Vec::new();
            let mut removed = Vec::new();
            for (upload_id, session_arc) in sessions.iter() {
                if let Ok(session) = session_arc.try_lock() {
                    if now_secs - session.created_epoch_secs > CHUNK_SESSION_TTL_SECS {
                        stale_keys.push(upload_id.clone());
                    }
                }
            }
            for stale_key in stale_keys {
                if let Some(session_arc) = sessions.remove(&stale_key) {
                    removed.push(session_arc);
                }
            }
            removed
        };
        for session_arc in stale_sessions {
            if let Ok(session) = session_arc.lock() {
                if let ChunkUploadSink::Disk { ref part_path, .. } = session.sink {
                    let _ = fs::remove_file(part_path);
                }
            }
        }
    }

    pub fn begin_chunked_upload_in_workspace(
        &self,
        raw_workspace_id: &str,
        uploader: &str,
        raw_channel: &str,
        raw_filename: &str,
        header_mime: Option<&str>,
        expected_size: Option<u64>,
    ) -> StoreResult<ChunkedUploadInitInfo> {
        self.cleanup_stale_upload_sessions();
        let max_file_bytes = self.max_chunked_file_bytes();
        if let Some(declared_size) = expected_size {
            if declared_size == 0 {
                return Err(StoreError::Validation("file cannot be empty".to_string()));
            }
            if declared_size > max_file_bytes {
                return Err(StoreError::Validation(format!(
                    "file exceeds maximum size limit ({} bytes)",
                    max_file_bytes
                )));
            }
        }

        let trimmed_raw_channel = raw_channel.trim();
        if trimmed_raw_channel.is_empty() {
            return Err(StoreError::Validation(
                "file channel cannot be empty".to_string(),
            ));
        }
        let filename = sanitize_filename(raw_filename);
        let mime_type = detect_mime_type(&filename, header_mime);

        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let trimmed_channel = if let Some(resolved) =
            self.resolve_channel_name_in_workspace_locked(&connection, &workspace_id, trimmed_raw_channel)?
        {
            resolved
        }
        else {
            let fallback = normalize_channel_or_target(trimmed_raw_channel);
            if fallback.is_empty() {
                return Err(StoreError::Validation(
                    "file channel cannot be empty".to_string(),
                ));
            }
            fallback
        };
        drop(connection);

        let upload_id = generate_file_id();
        let file_id = generate_file_id();
        let sink = if let Some(persistence) = &self.persistence {
            let uploads_dir = persistence.files_dir.join("uploads");
            fs::create_dir_all(&persistence.files_dir)?;
            fs::create_dir_all(&uploads_dir)?;
            let part_path = uploads_dir.join(format!("{}.part", upload_id));
            let final_path = persistence.files_dir.join(&file_id);
            let mut part_file = fs::File::create(&part_path)?;
            part_file.write_all(FILE_CHUNKED_MAGIC)?;
            ChunkUploadSink::Disk {
                part_path,
                final_path,
                file: part_file,
                key: persistence.key,
            }
        }
        else {
            let mut buffer = Vec::from(FILE_CHUNKED_MAGIC.as_slice());
            buffer.reserve(1024);
            ChunkUploadSink::Memory {
                buffer,
                key: derive_memory_file_key(),
            }
        };

        let session = ChunkedUploadSession {
            upload_id: upload_id.clone(),
            file_id,
            workspace_id,
            uploader: uploader.trim().to_string(),
            channel: trimmed_channel,
            filename,
            mime_type,
            expected_size,
            next_chunk_index: 0,
            received_bytes: 0,
            created_epoch_secs: Utc::now().timestamp(),
            sink,
        };
        {
            let mut sessions = self.lock_upload_sessions();
            sessions.insert(upload_id.clone(), Arc::new(Mutex::new(session)));
        }

        Ok(ChunkedUploadInitInfo {
            upload_id,
            chunk_size: DEFAULT_UPLOAD_CHUNK_BYTES,
            max_file_bytes,
        })
    }

    pub fn append_chunked_upload_part(
        &self,
        upload_id: &str,
        workspace_id: &str,
        uploader: &str,
        chunk_index: u32,
        chunk_data: &[u8],
    ) -> StoreResult<ChunkedUploadPartInfo> {
        if chunk_data.is_empty() {
            return Err(StoreError::Validation("upload chunk cannot be empty".to_string()));
        }
        if chunk_data.len() > MAX_UPLOAD_CHUNK_BYTES {
            return Err(StoreError::Validation(
                "upload chunk exceeds maximum chunk size".to_string(),
            ));
        }

        let session_arc = {
            let sessions = self.lock_upload_sessions();
            sessions
                .get(upload_id.trim())
                .cloned()
                .ok_or_else(|| StoreError::NotFound("upload session not found".to_string()))?
        };

        let max_file_bytes = self.max_chunked_file_bytes();
        let mut session = lock_mutex_recover(&session_arc, "db.upload_session");
        if session.workspace_id != workspace_id || session.uploader != uploader.trim() {
            return Err(StoreError::Forbidden(
                "upload session belongs to another owner".to_string(),
            ));
        }
        if chunk_index != session.next_chunk_index {
            return Err(StoreError::Validation(format!(
                "unexpected chunk index {} (expected {})",
                chunk_index, session.next_chunk_index
            )));
        }
        let next_total = session
            .received_bytes
            .checked_add(chunk_data.len() as u64)
            .ok_or_else(|| StoreError::Validation("file size overflow".to_string()))?;
        if next_total > max_file_bytes {
            return Err(StoreError::Validation(format!(
                "file exceeds maximum size limit ({} bytes)",
                max_file_bytes
            )));
        }
        if let Some(expected_total) = session.expected_size {
            if next_total > expected_total {
                return Err(StoreError::Validation(
                    "uploaded bytes exceed declared total size".to_string(),
                ));
            }
        }

        let frame_bytes = match &session.sink {
            ChunkUploadSink::Disk { key, .. } | ChunkUploadSink::Memory { key, .. } => {
                encrypt_chunk_frame(key, chunk_index, chunk_data)?
            }
        };
        match &mut session.sink {
            ChunkUploadSink::Disk { file, .. } => {
                file.write_all(&frame_bytes)?;
            }
            ChunkUploadSink::Memory { buffer, .. } => {
                buffer.extend_from_slice(&frame_bytes);
            }
        }
        session.next_chunk_index = session
            .next_chunk_index
            .checked_add(1)
            .ok_or_else(|| StoreError::Validation("too many chunks".to_string()))?;
        session.received_bytes = next_total;

        Ok(ChunkedUploadPartInfo {
            upload_id: session.upload_id.clone(),
            chunk_index,
            received_bytes: session.received_bytes,
        })
    }

    pub fn finish_chunked_upload(
        &self,
        upload_id: &str,
        workspace_id: &str,
        uploader: &str,
    ) -> StoreResult<FileInfo> {
        let trimmed_upload_id = upload_id.trim();
        let session_arc = {
            let sessions = self.lock_upload_sessions();
            sessions
                .get(trimmed_upload_id)
                .cloned()
                .ok_or_else(|| StoreError::NotFound("upload session not found".to_string()))?
        };

        {
            let session = lock_mutex_recover(&session_arc, "db.upload_session");
            if session.workspace_id != workspace_id || session.uploader != uploader.trim() {
                return Err(StoreError::Forbidden(
                    "upload session belongs to another owner".to_string(),
                ));
            }
            if session.received_bytes == 0 {
                return Err(StoreError::Validation("file cannot be empty".to_string()));
            }
            if let Some(expected_total) = session.expected_size {
                if session.received_bytes != expected_total {
                    return Err(StoreError::Validation(format!(
                        "incomplete upload: received {} of {} bytes",
                        session.received_bytes, expected_total
                    )));
                }
            }
        }

        {
            let mut sessions = self.lock_upload_sessions();
            sessions.remove(trimmed_upload_id);
        }

        let session_mutex = Arc::try_unwrap(session_arc).map_err(|_| {
            StoreError::Validation("upload session is still active".to_string())
        })?;
        let mut session = session_mutex.into_inner().unwrap_or_else(|poisoned| {
            eprintln!("[legion] WARNING: recovered poisoned upload session mutex");
            poisoned.into_inner()
        });

        let end_marker = 0u32.to_be_bytes();
        match &mut session.sink {
            ChunkUploadSink::Disk {
                part_path,
                final_path,
                file,
                ..
            } => {
                file.write_all(&end_marker)?;
                file.sync_all()?;
                fs::rename(part_path, final_path)?;
            }
            ChunkUploadSink::Memory { buffer, .. } => {
                buffer.extend_from_slice(&end_marker);
                let finished_bytes = std::mem::take(buffer);
                let mut memory_map = self.lock_memory_files();
                memory_map.insert(session.file_id.clone(), finished_bytes);
            }
        }

        let now = Utc::now().to_rfc3339();
        let size_bytes = session.received_bytes as i64;
        let connection = self.lock_connection();
        connection.execute(
            "INSERT INTO files (id, workspace_id, name, mime_type, size_bytes, uploader, channel, message_id, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, NULL, ?8)",
            params![
                session.file_id,
                session.workspace_id,
                session.filename,
                session.mime_type,
                size_bytes,
                session.uploader,
                session.channel,
                now
            ],
        )?;
        self.persist_locked(&connection)?;

        Ok(FileInfo {
            id: session.file_id,
            message_id: None,
            channel: session.channel,
            uploader: session.uploader,
            name: session.filename,
            mime_type: session.mime_type,
            size_bytes,
            created_at: now,
        })
    }

    pub fn abort_chunked_upload(
        &self,
        upload_id: &str,
        workspace_id: &str,
        uploader: &str,
    ) -> StoreResult<()> {
        let trimmed_upload_id = upload_id.trim();
        let session_arc = {
            let sessions = self.lock_upload_sessions();
            sessions
                .get(trimmed_upload_id)
                .cloned()
                .ok_or_else(|| StoreError::NotFound("upload session not found".to_string()))?
        };
        {
            let session = lock_mutex_recover(&session_arc, "db.upload_session");
            if session.workspace_id != workspace_id || session.uploader != uploader.trim() {
                return Err(StoreError::Forbidden(
                    "upload session belongs to another owner".to_string(),
                ));
            }
        }
        {
            let mut sessions = self.lock_upload_sessions();
            sessions.remove(trimmed_upload_id);
        }
        if let Ok(session) = session_arc.lock() {
            if let ChunkUploadSink::Disk { ref part_path, .. } = session.sink {
                let _ = fs::remove_file(part_path);
            }
        }
        Ok(())
    }

    pub fn delete_file(&self, file_id: &str) -> StoreResult<()> {
        let trimmed_id = file_id.trim();
        let connection = self.lock_connection();
        let affected = connection.execute("DELETE FROM files WHERE id = ?1", params![trimmed_id])?;
        if affected == 0 {
            return Err(StoreError::NotFound("file not found".to_string()));
        }
        self.persist_locked(&connection)?;
        drop(connection);

        if let Some(persistence) = &self.persistence {
            let file_path = persistence.files_dir.join(trimmed_id);
            if file_path.exists() {
                let _ = fs::remove_file(file_path);
            }
        }
        else {
            let mut memory_map = self.lock_memory_files();
            memory_map.remove(trimmed_id);
        }
        Ok(())
    }

    pub fn get_wake_config(&self) -> StoreResult<WakeConfig> {
        let connection = self.lock_connection();
        let url_raw: Option<String> = connection
            .query_row(
                "SELECT value FROM settings WHERE key = 'wake_webhook_url'",
                [],
                |row| row.get(0),
            )
            .ok();
        let token_raw: Option<String> = connection
            .query_row(
                "SELECT value FROM settings WHERE key = 'wake_webhook_token'",
                [],
                |row| row.get(0),
            )
            .ok();

        Ok(WakeConfig {
            webhook_url: url_raw.unwrap_or_default(),
            webhook_token: token_raw.unwrap_or_default(),
        })
    }

    pub fn set_wake_config(&self, config: &WakeConfig) -> StoreResult<WakeConfig> {
        let trimmed_url = config.webhook_url.trim().to_string();
        let trimmed_token = config.webhook_token.trim().to_string();

        let connection = self.lock_connection();
        connection.execute(
            "INSERT INTO settings (key, value) VALUES ('wake_webhook_url', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![trimmed_url],
        )?;
        connection.execute(
            "INSERT INTO settings (key, value) VALUES ('wake_webhook_token', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![trimmed_token],
        )?;
        self.persist_locked(&connection)?;

        Ok(WakeConfig {
            webhook_url: trimmed_url,
            webhook_token: trimmed_token,
        })
    }

    pub fn count_unread_for_agent(&self, agent_name: &str) -> StoreResult<i64> {
        let workspace_id = self.default_workspace_id()?;
        self.count_unread_for_agent_in_workspace(&workspace_id, agent_name)
    }

    pub fn count_unread_for_agent_in_workspace(
        &self,
        raw_workspace_id: &str,
        agent_name: &str,
    ) -> StoreResult<i64> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let default_ws_id = self.default_workspace_id_locked(&connection).unwrap_or_default();
        let agent = self.get_agent_in_workspace_locked(&connection, &workspace_id, agent_name.trim())?;
        let channel_total: i64 = agent.channel_unread.values().sum();
        let is_assigned = !agent.channels.is_empty();

        let dm_messages = self.segments.read_stream_after(STREAM_DM, agent.last_read_id, None)?;
        let mut dm_count = dm_messages
            .into_iter()
            .filter(|message| is_direct_message_to_agent(message, &agent.id, &agent.name))
            .count() as i64;

        if is_assigned {
            let (ws_agent_ids, _) = self.workspace_entity_sets_locked(&connection, &workspace_id)?;
            let is_default_ws = workspace_id == default_ws_id;
            let broadcast_messages = self
                .segments
                .read_stream_after(STREAM_BROADCAST, agent.last_read_id, None)?;
            dm_count += broadcast_messages
                .into_iter()
                .filter(|message| {
                    let in_ws = message
                        .sender_id
                        .as_deref()
                        .map_or(is_default_ws, |sid| ws_agent_ids.contains(sid));
                    in_ws && !is_message_from_agent(message, &agent.id, &agent.name)
                })
                .count() as i64;
        }

        Ok(channel_total + dm_count)
    }

    pub fn count_unread_for_channel(
        &self,
        agent_name: &str,
        channel_id_or_name: &str,
    ) -> StoreResult<i64> {
        let workspace_id = self.default_workspace_id()?;
        self.count_unread_for_channel_in_workspace(&workspace_id, agent_name, channel_id_or_name)
    }

    pub fn count_unread_for_channel_in_workspace(
        &self,
        raw_workspace_id: &str,
        agent_name: &str,
        channel_id_or_name: &str,
    ) -> StoreResult<i64> {
        let connection = self.lock_connection();
        let workspace_id = self.resolve_workspace_id_locked(&connection, Some(raw_workspace_id))?;
        let Some((channel_id, _channel_name)) =
            self.resolve_channel_in_workspace_locked(&connection, &workspace_id, channel_id_or_name)?
        else {
            return Ok(0);
        };
        let trimmed_agent = agent_name.trim();
        let Some(agent_id) =
            self.agent_id_in_workspace_locked(&connection, &workspace_id, trimmed_agent)?
        else {
            return Ok(0);
        };
        let member_cursor: Option<i64> = connection
            .query_row(
                "SELECT last_read_id FROM channel_members WHERE channel_id = ?1 AND agent_id = ?2",
                params![channel_id, agent_id],
                |row| row.get(0),
            )
            .ok();
        let Some(cursor_id) = member_cursor else {
            return Ok(0);
        };
        let messages = self.segments.read_stream_after(&channel_id, cursor_id, None)?;
        let unread_count = messages
            .into_iter()
            .filter(|message| !is_message_from_agent(message, &agent_id, trimmed_agent))
            .count() as i64;
        Ok(unread_count)
    }

    pub fn get_user_name(&self) -> StoreResult<String> {
        let connection = self.lock_connection();
        let stored: Option<String> = connection
            .query_row(
                "SELECT value FROM settings WHERE key = 'user_name'",
                [],
                |row| row.get(0),
            )
            .ok();
        match stored {
            Some(value) if !value.trim().is_empty() => Ok(value),
            _ => Ok("human".to_string()),
        }
    }

    pub fn set_user_name(&self, raw_user: &str) -> StoreResult<String> {
        let trimmed_user = raw_user.trim();
        if trimmed_user.is_empty() {
            return Err(StoreError::Validation(
                "user name cannot be empty".to_string(),
            ));
        }
        let connection = self.lock_connection();
        connection.execute(
            "INSERT INTO settings (key, value) VALUES ('user_name', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![trimmed_user],
        )?;
        self.persist_locked(&connection)?;
        Ok(trimmed_user.to_string())
    }

    fn get_setting_locked(&self, connection: &Connection, key: &str) -> String {
        connection
            .query_row(
                "SELECT value FROM settings WHERE key = ?1",
                params![key],
                |row| row.get::<_, String>(0),
            )
            .unwrap_or_default()
    }

    fn set_setting_locked(
        &self,
        connection: &Connection,
        key: &str,
        value: &str,
    ) -> StoreResult<()> {
        connection.execute(
            "INSERT INTO settings (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![key, value],
        )?;
        Ok(())
    }

    pub fn get_user_profile(&self) -> StoreResult<UserProfile> {
        let connection = self.lock_connection();
        let stored_name = self.get_setting_locked(&connection, "user_name");
        let name = if stored_name.trim().is_empty() {
            "human".to_string()
        }
        else {
            stored_name
        };
        let title = self.get_setting_locked(&connection, "user_title");
        let description = self.get_setting_locked(&connection, "user_description");
        let avatar_updated_at = self.get_setting_locked(&connection, "user_avatar_updated_at");
        let has_avatar = !avatar_updated_at.trim().is_empty();
        Ok(UserProfile {
            name,
            title,
            description,
            has_avatar,
            avatar_updated_at,
        })
    }

    pub fn set_user_profile(
        &self,
        title: Option<&str>,
        description: Option<&str>,
    ) -> StoreResult<UserProfile> {
        let connection = self.lock_connection();
        if let Some(title_value) = title {
            self.set_setting_locked(&connection, "user_title", title_value.trim())?;
        }
        if let Some(description_value) = description {
            self.set_setting_locked(&connection, "user_description", description_value.trim())?;
        }
        self.persist_locked(&connection)?;
        drop(connection);
        self.get_user_profile()
    }

    pub fn save_user_avatar(
        &self,
        mime_type: &str,
        bytes: &[u8],
    ) -> StoreResult<UserProfile> {
        let resolved_mime = Self::validate_avatar_upload(mime_type, bytes)?;
        let connection = self.lock_connection();
        self.store_avatar_blob_locked(
            &connection,
            "__user__",
            "avatar_mime:__user__",
            &resolved_mime,
            bytes,
        )?;
        let now = Utc::now().to_rfc3339();
        self.set_setting_locked(&connection, "user_avatar_updated_at", &now)?;
        self.persist_locked(&connection)?;
        drop(connection);
        self.get_user_profile()
    }

    pub fn get_plugin_enabled_map(&self) -> StoreResult<HashMap<String, bool>> {
        let connection = self.lock_connection();
        let mut statement = connection.prepare(
            "SELECT key, value FROM settings WHERE key LIKE 'plugin_enabled:%'",
        )?;
        let rows = statement.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        let mut result_map: HashMap<String, bool> = HashMap::new();
        for row_result in rows {
            let (setting_key, setting_value) = row_result?;
            if let Some(plugin_id) = setting_key.strip_prefix("plugin_enabled:") {
                if !plugin_id.is_empty() {
                    result_map.insert(plugin_id.to_string(), setting_value.trim() != "0");
                }
            }
        }
        Ok(result_map)
    }

    pub fn set_plugin_enabled(&self, raw_plugin_id: &str, enabled: bool) -> StoreResult<()> {
        let plugin_id = raw_plugin_id.trim();
        let invalid_plugin_id = plugin_id.is_empty()
            || plugin_id.len() > 128
            || plugin_id.contains('/')
            || plugin_id.contains('\\')
            || plugin_id.contains("..")
            || plugin_id.chars().any(|character| character.is_control());
        if invalid_plugin_id {
            return Err(StoreError::Validation("invalid plugin id".to_string()));
        }
        let connection = self.lock_connection();
        let setting_key = format!("plugin_enabled:{}", plugin_id);
        let setting_value = if enabled { "1" } else { "0" };
        self.set_setting_locked(&connection, &setting_key, setting_value)?;
        self.persist_locked(&connection)?;
        Ok(())
    }

    pub fn get_user_avatar(&self) -> StoreResult<(String, Vec<u8>)> {
        let connection = self.lock_connection();
        let avatar_updated_at = self.get_setting_locked(&connection, "user_avatar_updated_at");
        if avatar_updated_at.trim().is_empty() {
            return Err(StoreError::NotFound("user avatar not found".to_string()));
        }
        self.load_avatar_blob_locked(
            &connection,
            "__user__",
            "avatar_mime:__user__",
            "user avatar payload missing",
        )
    }

    pub fn delete_user_avatar(&self) -> StoreResult<UserProfile> {
        let connection = self.lock_connection();
        connection.execute(
            "DELETE FROM settings WHERE key IN ('avatar_mime:__user__', 'user_avatar_updated_at')",
            [],
        )?;
        self.persist_locked(&connection)?;
        self.remove_avatar_blob_files("__user__");
        drop(connection);
        self.get_user_profile()
    }

    pub fn get_user_password(&self) -> StoreResult<Option<String>> {
        let connection = self.lock_connection();
        let stored: Option<String> = connection
            .query_row(
                "SELECT value FROM settings WHERE key = 'user_password'",
                [],
                |row| row.get(0),
            )
            .ok();
        match stored {
            Some(value) if !value.is_empty() => Ok(Some(value)),
            _ => Ok(None),
        }
    }

    pub fn set_user_password(&self, raw_password: &str) -> StoreResult<()> {
        if raw_password.trim().is_empty() {
            return Err(StoreError::Validation(
                "user password cannot be empty".to_string(),
            ));
        }
        let connection = self.lock_connection();
        connection.execute(
            "INSERT INTO settings (key, value) VALUES ('user_password', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![raw_password],
        )?;
        self.persist_locked(&connection)?;
        Ok(())
    }

    pub fn icons_dir(&self) -> Option<PathBuf> {
        self.persistence
            .as_ref()
            .and_then(|p| p.db_path.parent().map(|dir| dir.join("icons")))
    }

    pub fn segment_memory_stats(&self) -> SegmentMemoryStats {
        self.segments.memory_stats()
    }

    pub fn server_entity_counts(&self) -> StoreResult<(usize, usize, usize)> {
        let connection = self.lock_connection();
        let workspaces: i64 = connection.query_row("SELECT COUNT(*) FROM workspaces", [], |row| row.get(0))?;
        let agents: i64 = connection.query_row("SELECT COUNT(*) FROM agents", [], |row| row.get(0))?;
        let channels: i64 = connection.query_row("SELECT COUNT(*) FROM channels", [], |row| row.get(0))?;
        Ok((
            workspaces.max(0) as usize,
            agents.max(0) as usize,
            channels.max(0) as usize,
        ))
    }

    pub fn channel_storage_breakdown(
        &self,
        segment_stats: &SegmentMemoryStats,
    ) -> StoreResult<Vec<ChannelStorageSummary>> {
        let connection = self.lock_connection();
        let mut channel_names: HashMap<String, String> = HashMap::new();
        {
            let mut statement = connection.prepare("SELECT id, name FROM channels")?;
            let rows = statement.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            for row_result in rows {
                let (channel_id, channel_name) = row_result?;
                channel_names.insert(channel_id, channel_name);
            }
        }

        let mut file_stats_by_name: HashMap<String, (usize, u64)> = HashMap::new();
        {
            let mut statement = connection.prepare(
                "SELECT channel, COUNT(*), COALESCE(SUM(size_bytes), 0)
                 FROM files
                 WHERE message_id IS NOT NULL
                 GROUP BY channel",
            )?;
            let rows = statement.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            })?;
            for row_result in rows {
                let (channel_name, count, bytes) = row_result?;
                file_stats_by_name.insert(channel_name, (count.max(0) as usize, bytes.max(0) as u64));
            }
        }

        let mut breakdown_map: HashMap<String, ChannelStorageSummary> = HashMap::new();
        for stream_entry in &segment_stats.per_stream {
            let display_name = match stream_entry.stream_key.as_str() {
                "_dm" => "DM".to_string(),
                "_broadcast" => "Broadcast".to_string(),
                "_misc" => "Misc".to_string(),
                other_key => channel_names
                    .get(other_key)
                    .cloned()
                    .unwrap_or_else(|| other_key.to_string()),
            };
            let entry = breakdown_map
                .entry(display_name.clone())
                .or_insert_with(|| ChannelStorageSummary {
                    name: display_name,
                    message_count: 0,
                    segment_bytes: 0,
                    file_count: 0,
                    file_bytes: 0,
                    total_bytes: 0,
                });
            entry.message_count += stream_entry.message_count;
            entry.segment_bytes = entry.segment_bytes.saturating_add(stream_entry.disk_bytes);
            entry.total_bytes = entry.segment_bytes.saturating_add(entry.file_bytes);
        }

        for (channel_name, (file_count, file_bytes)) in file_stats_by_name {
            let entry = breakdown_map
                .entry(channel_name.clone())
                .or_insert_with(|| ChannelStorageSummary {
                    name: channel_name,
                    message_count: 0,
                    segment_bytes: 0,
                    file_count: 0,
                    file_bytes: 0,
                    total_bytes: 0,
                });
            entry.file_count += file_count;
            entry.file_bytes = entry.file_bytes.saturating_add(file_bytes);
            entry.total_bytes = entry.segment_bytes.saturating_add(entry.file_bytes);
        }

        let mut items: Vec<ChannelStorageSummary> = breakdown_map.into_values().collect();
        items.sort_by(|left, right| {
            right
                .total_bytes
                .cmp(&left.total_bytes)
                .then_with(|| left.name.cmp(&right.name))
        });
        items.truncate(15);
        Ok(items)
    }

    pub fn probe_schema_version_on_disk(
        data_dir: &str,
        key_path: Option<&str>,
    ) -> StoreResult<Option<String>> {
        let data_path = PathBuf::from(data_dir);
        let db_file_path = data_path.join("legion.db");
        if !db_file_path.exists() {
            return Ok(None);
        }
        let key_file_path = match key_path.map(str::trim).filter(|value| !value.is_empty()) {
            Some(custom_path) => PathBuf::from(custom_path),
            None => data_path.join("legion.key"),
        };
        if !key_file_path.exists() {
            return Ok(Some("encrypted (key missing)".to_string()));
        }
        let key = decode_hex_key(fs::read_to_string(&key_file_path)?.trim())?;
        let encrypted_bytes = fs::read(&db_file_path)?;
        let plaintext = decrypt_database_bytes(&key, &encrypted_bytes)?;
        let mut connection = Connection::open_in_memory()?;
        if !plaintext.is_empty() {
            let byte_length = plaintext.len();
            let raw_pointer = unsafe { ffi::sqlite3_malloc64(byte_length as u64) } as *mut u8;
            let Some(non_null_pointer) = NonNull::new(raw_pointer) else {
                return Err(StoreError::Crypto(
                    "failed to allocate sqlite memory buffer".to_string(),
                ));
            };
            unsafe {
                std::ptr::copy_nonoverlapping(plaintext.as_ptr(), raw_pointer, byte_length);
            }
            let owned_data = unsafe { OwnedData::from_raw_nonnull(non_null_pointer, byte_length) };
            connection.deserialize(DatabaseName::Main, owned_data, false)?;
        }
        let has_settings: bool = connection
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'settings'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .map(|c| c > 0)?;
        if !has_settings {
            return Ok(Some("<=0.3.3 (unversioned)".to_string()));
        }
        let version: Option<String> = connection
            .query_row(
                "SELECT value FROM settings WHERE key = 'schema_version'",
                [],
                |row| row.get(0),
            )
            .ok();
        Ok(Some(
            version.unwrap_or_else(|| "<=0.3.3 (unversioned)".to_string()),
        ))
    }

    pub fn reset_user_password_random(&self) -> StoreResult<String> {
        let random_nonce = Aes256Gcm::generate_nonce(&mut OsRng);
        let hex_suffix = bytes_to_hex(random_nonce.as_slice());
        let temporary_password = hex_suffix[..16].to_string();
        let connection = self.lock_connection();
        connection.execute(
            "INSERT INTO settings (key, value) VALUES ('user_password', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![temporary_password],
        )?;
        self.persist_locked(&connection)?;
        Ok(temporary_password)
    }
}

fn find_mention_token(lower_payload: &str, token_without_at_lower: &str) -> bool {
    if token_without_at_lower.is_empty() {
        return false;
    }
    let needle = format!("@{}", token_without_at_lower);
    let mut search_from = 0usize;
    while let Some(rel_idx) = lower_payload[search_from..].find(&needle) {
        let start_idx = search_from + rel_idx;
        let prev_ok = if start_idx == 0 {
            true
        }
        else {
            lower_payload[..start_idx]
                .chars()
                .next_back()
                .map_or(true, |ch| !ch.is_alphanumeric() && ch != '_')
        };
        let end_idx = start_idx + needle.len();
        let next_ok = lower_payload[end_idx..]
            .chars()
            .next()
            .map_or(true, |ch| !ch.is_alphanumeric() && ch != '_');
        if prev_ok && next_ok {
            return true;
        }
        search_from = start_idx + needle.len();
    }
    false
}

fn payload_mentions_user(payload: &str, user_name: &str) -> bool {
    let lower_payload = payload.to_lowercase();
    let targets = [user_name.to_lowercase(), "human".to_string()];
    for name_lower in targets {
        if find_mention_token(&lower_payload, &name_lower) {
            return true;
        }
    }
    false
}

fn index_entry_mentions_user(entry: &MessageIndexEntry, user_name: &str) -> bool {
    let Some(ref lower_excerpt) = entry.at_mention_excerpt else {
        return false;
    };
    let targets = [user_name.to_lowercase(), "human".to_string()];
    for name_lower in targets {
        if find_mention_token(lower_excerpt, &name_lower) {
            return true;
        }
    }
    false
}

fn strip_leading_reply_directive(raw_payload: &str) -> (Option<i64>, String) {
    let trimmed_start = raw_payload.trim_start();
    if let Some(after_gt) = trimmed_start.strip_prefix('>') {
        let after_hash = after_gt.strip_prefix('#').unwrap_or(after_gt);
        let digits_len = after_hash
            .bytes()
            .take_while(|byte| byte.is_ascii_digit())
            .count();
        if digits_len > 0 {
            let (digits_part, remainder) = after_hash.split_at(digits_len);
            let boundary_ok = remainder
                .chars()
                .next()
                .map_or(false, |ch| ch.is_whitespace());
            if boundary_ok {
                if let Ok(parsed_id) = digits_part.parse::<i64>() {
                    if parsed_id > 0 {
                        let cleaned = remainder.trim_start().to_string();
                        if !cleaned.is_empty() {
                            return (Some(parsed_id), cleaned);
                        }
                    }
                }
            }
        }
    }
    (None, raw_payload.to_string())
}

fn strip_edge_no_reply_directive(payload: &str) -> (bool, String) {
    let trimmed = payload.trim();
    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("[no-reply]") {
        let rest = trimmed["[no-reply]".len()..].trim_start();
        if !rest.is_empty() {
            return (true, rest.to_string());
        }
    }
    if lower.ends_with("[no-reply]") {
        let prefix_len = trimmed.len() - "[no-reply]".len();
        let rest = trimmed[..prefix_len].trim_end();
        if !rest.is_empty() {
            return (true, rest.to_string());
        }
    }
    (false, payload.to_string())
}

pub fn parse_inline_message_directives(
    raw_payload: &str,
    channel_members: &[String],
    options: &MessageSendOptions<'_>,
) -> (String, OwnedMessageSendOptions) {
    let (parsed_reply_id, after_reply) = strip_leading_reply_directive(raw_payload);
    let (parsed_no_reply, cleaned_payload) = strip_edge_no_reply_directive(&after_reply);

    let mut owned = OwnedMessageSendOptions {
        file_ids: options.file_ids.to_vec(),
        reply_to: options.reply_to.or(parsed_reply_id),
        call_targets: options.call_targets.to_vec(),
        call_all: options.call_all,
        no_reply: options.no_reply || parsed_no_reply,
    };

    let lower_payload = cleaned_payload.to_lowercase();
    for all_token in ["all", "everyone", "전체"] {
        if find_mention_token(&lower_payload, all_token) {
            owned.call_all = true;
            break;
        }
    }

    if !channel_members.is_empty() {
        let mut sorted_members: Vec<&String> = channel_members.iter().collect();
        sorted_members.sort_by(|left, right| right.chars().count().cmp(&left.chars().count()));
        for member_name in sorted_members {
            let trimmed_member = member_name.trim();
            if trimmed_member.is_empty() {
                continue;
            }
            if find_mention_token(&lower_payload, &trimmed_member.to_lowercase())
                && !owned.call_targets.iter().any(|existing| existing == trimmed_member)
            {
                owned.call_targets.push(trimmed_member.to_string());
            }
        }
    }

    (cleaned_payload, owned)
}

fn is_message_from_agent(message: &StoredMessage, agent_id: &str, agent_name: &str) -> bool {
    if !agent_id.is_empty() {
        if let Some(ref sender_id) = message.sender_id {
            return sender_id == agent_id;
        }
    }
    message.sender == agent_name
}

fn is_index_entry_from_agent(entry: &MessageIndexEntry, agent_id: &str, agent_name: &str) -> bool {
    if !agent_id.is_empty() {
        if let Some(ref sender_id) = entry.sender_id {
            return sender_id == agent_id;
        }
    }
    entry.sender == agent_name
}

fn is_direct_message_to_agent(message: &StoredMessage, agent_id: &str, agent_name: &str) -> bool {
    if !agent_id.is_empty() {
        if let Some(ref target_id) = message.target_id {
            return target_id == agent_id;
        }
    }
    message.target == agent_name
}

fn parse_exact_message_id_query(raw_query: &str) -> Option<i64> {
    let trimmed = raw_query.trim();
    if trimmed.is_empty() {
        return None;
    }
    let digits = if let Some(after_hash) = trimmed.strip_prefix('#') {
        after_hash.trim()
    }
    else if let Some(prefix) = trimmed.get(..3) {
        if prefix.eq_ignore_ascii_case("id:") {
            trimmed[3..].trim()
        }
        else {
            return None;
        }
    }
    else {
        return None;
    };
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let parsed_id = digits.parse::<i64>().ok()?;
    if parsed_id <= 0 {
        return None;
    }
    Some(parsed_id)
}

fn parse_bare_positive_message_id(raw_query: &str) -> Option<i64> {
    let trimmed = raw_query.trim();
    if trimmed.is_empty() || !trimmed.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let parsed_id = trimmed.parse::<i64>().ok()?;
    if parsed_id <= 0 {
        return None;
    }
    Some(parsed_id)
}

fn map_file_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<FileInfo> {
    Ok(FileInfo {
        id: row.get(0)?,
        message_id: row.get(1)?,
        channel: row.get(2)?,
        uploader: row.get(3)?,
        name: row.get(4)?,
        mime_type: row.get(5)?,
        size_bytes: row.get(6)?,
        created_at: row.get(7)?,
    })
}

fn derive_memory_file_key() -> [u8; 32] {
    [0x4Cu8; 32]
}

fn encrypt_chunk_frame(key: &[u8; 32], chunk_index: u32, plaintext: &[u8]) -> StoreResult<Vec<u8>> {
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
    let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
    let aad = chunk_index.to_be_bytes();
    let ciphertext = cipher
        .encrypt(
            &nonce,
            Payload {
                msg: plaintext,
                aad: &aad,
            },
        )
        .map_err(|_| StoreError::Crypto("failed to encrypt file chunk".to_string()))?;
    let cipher_len = u32::try_from(ciphertext.len())
        .map_err(|_| StoreError::Crypto("encrypted chunk exceeds u32 length".to_string()))?;
    let mut frame = Vec::with_capacity(4 + NONCE_LEN + ciphertext.len());
    frame.extend_from_slice(&cipher_len.to_be_bytes());
    frame.extend_from_slice(nonce.as_slice());
    frame.extend_from_slice(&ciphertext);
    Ok(frame)
}

fn decrypt_next_chunk_from_reader<R: Read>(
    reader: &mut R,
    key: &[u8; 32],
    chunk_index: u32,
) -> StoreResult<Option<Vec<u8>>> {
    let mut len_buf = [0u8; 4];
    reader.read_exact(&mut len_buf).map_err(|error| {
        if error.kind() == std::io::ErrorKind::UnexpectedEof {
            StoreError::Crypto("truncated chunked encrypted file".to_string())
        }
        else {
            StoreError::Io(error)
        }
    })?;
    let cipher_len = u32::from_be_bytes(len_buf) as usize;
    if cipher_len == 0 {
        return Ok(None);
    }
    if cipher_len > MAX_UPLOAD_CHUNK_BYTES + 1024 {
        return Err(StoreError::Crypto(
            "chunked file frame exceeds safe limit".to_string(),
        ));
    }
    let mut nonce_buf = [0u8; NONCE_LEN];
    reader.read_exact(&mut nonce_buf).map_err(|error| {
        if error.kind() == std::io::ErrorKind::UnexpectedEof {
            StoreError::Crypto("truncated chunk nonce".to_string())
        }
        else {
            StoreError::Io(error)
        }
    })?;
    let mut ciphertext = vec![0u8; cipher_len];
    reader.read_exact(&mut ciphertext).map_err(|error| {
        if error.kind() == std::io::ErrorKind::UnexpectedEof {
            StoreError::Crypto("truncated chunk payload".to_string())
        }
        else {
            StoreError::Io(error)
        }
    })?;
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
    let nonce = Nonce::from_slice(&nonce_buf);
    let aad = chunk_index.to_be_bytes();
    let plaintext = cipher
        .decrypt(
            nonce,
            Payload {
                msg: &ciphertext,
                aad: &aad,
            },
        )
        .map_err(|_| {
            StoreError::Crypto("failed to decrypt file chunk (wrong key or tampered file)".to_string())
        })?;
    Ok(Some(plaintext))
}

fn decrypt_chunked_file_reader<R: Read>(reader: &mut R, key: &[u8; 32]) -> StoreResult<Vec<u8>> {
    let mut output = Vec::new();
    let mut chunk_index: u32 = 0;
    while let Some(chunk) = decrypt_next_chunk_from_reader(reader, key, chunk_index)? {
        output.extend_from_slice(&chunk);
        chunk_index = chunk_index
            .checked_add(1)
            .ok_or_else(|| StoreError::Crypto("chunk index overflow".to_string()))?;
    }
    Ok(output)
}

fn open_encrypted_file_reader(
    files_dir: &Path,
    key: &[u8; 32],
    file_id: &str,
) -> StoreResult<FilePayloadReader> {
    let target_path = files_dir.join(file_id);
    if !target_path.exists() {
        return Err(StoreError::NotFound(
            "encrypted file not found".to_string(),
        ));
    }
    let mut file = fs::File::open(&target_path)?;
    let mut magic_buf = [0u8; 6];
    file.read_exact(&mut magic_buf).map_err(|error| {
        if error.kind() == std::io::ErrorKind::UnexpectedEof {
            StoreError::Crypto("encrypted file is too small or corrupted".to_string())
        }
        else {
            StoreError::Io(error)
        }
    })?;
    if &magic_buf == FILE_CHUNKED_MAGIC {
        return Ok(FilePayloadReader::EncryptedChunks {
            reader: Box::new(file),
            key: *key,
            next_chunk_index: 0,
            finished: false,
        });
    }
    if &magic_buf == FILE_MAGIC {
        file.seek(SeekFrom::Start(0))?;
        let mut encrypted_bytes = Vec::new();
        file.read_to_end(&mut encrypted_bytes)?;
        let plaintext = decrypt_bytes_with_magic(key, FILE_MAGIC, &encrypted_bytes)?;
        return Ok(FilePayloadReader::Buffered(Some(plaintext)));
    }
    Err(StoreError::Crypto(
        "unrecognized encrypted file header".to_string(),
    ))
}

fn save_encrypted_file(
    files_dir: &Path,
    key: &[u8; 32],
    file_id: &str,
    plaintext: &[u8],
) -> StoreResult<()> {
    fs::create_dir_all(files_dir)?;
    let encrypted = encrypt_bytes_with_magic(key, FILE_MAGIC, plaintext)?;
    let target_path = files_dir.join(file_id);
    let temp_path = files_dir.join(format!("{}.tmp", file_id));
    fs::write(&temp_path, &encrypted)?;
    fs::rename(&temp_path, &target_path)?;
    Ok(())
}

fn load_encrypted_file(
    files_dir: &Path,
    key: &[u8; 32],
    file_id: &str,
) -> StoreResult<Vec<u8>> {
    let target_path = files_dir.join(file_id);
    if !target_path.exists() {
        return Err(StoreError::NotFound(
            "encrypted file not found".to_string(),
        ));
    }
    let mut file = fs::File::open(&target_path)?;
    let mut magic_buf = [0u8; 6];
    file.read_exact(&mut magic_buf).map_err(|error| {
        if error.kind() == std::io::ErrorKind::UnexpectedEof {
            StoreError::Crypto("encrypted file is too small or corrupted".to_string())
        }
        else {
            StoreError::Io(error)
        }
    })?;
    if &magic_buf == FILE_CHUNKED_MAGIC {
        return decrypt_chunked_file_reader(&mut file, key);
    }
    let mut rest_bytes = Vec::from(magic_buf.as_slice());
    file.read_to_end(&mut rest_bytes)?;
    decrypt_bytes_with_magic(key, FILE_MAGIC, &rest_bytes)
}

fn encrypt_bytes_with_magic(key: &[u8; 32], magic: &[u8; 6], plaintext: &[u8]) -> StoreResult<Vec<u8>> {
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
    let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
    let ciphertext = cipher
        .encrypt(&nonce, plaintext)
        .map_err(|_| StoreError::Crypto("failed to encrypt payload".to_string()))?;

    let mut output = Vec::with_capacity(magic.len() + NONCE_LEN + ciphertext.len());
    output.extend_from_slice(magic);
    output.extend_from_slice(nonce.as_slice());
    output.extend_from_slice(&ciphertext);
    Ok(output)
}

fn decrypt_bytes_with_magic(
    key: &[u8; 32],
    magic: &[u8; 6],
    encrypted_bytes: &[u8],
) -> StoreResult<Vec<u8>> {
    let header_length = magic.len() + NONCE_LEN;
    if encrypted_bytes.len() < header_length {
        return Err(StoreError::Crypto(
            "encrypted file is too small or corrupted".to_string(),
        ));
    }
    if &encrypted_bytes[..magic.len()] != magic {
        return Err(StoreError::Crypto(
            "unrecognized encrypted file header".to_string(),
        ));
    }
    let nonce_slice = &encrypted_bytes[magic.len()..header_length];
    let ciphertext_slice = &encrypted_bytes[header_length..];
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
    let nonce = Nonce::from_slice(nonce_slice);
    cipher
        .decrypt(nonce, ciphertext_slice)
        .map_err(|_| StoreError::Crypto("failed to decrypt payload (wrong key or tampered file)".to_string()))
}

fn sanitize_filename(raw_filename: &str) -> String {
    let base_name = raw_filename
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or("")
        .trim();
    let cleaned: String = base_name
        .chars()
        .filter(|character| !character.is_control() && *character != '"' && *character != '\'')
        .collect();
    let trimmed = cleaned.trim_matches('.').trim();
    if trimmed.is_empty() {
        return "file.bin".to_string();
    }
    let truncated: String = trimmed.chars().take(180).collect();
    truncated
}

pub fn detect_mime_type(filename: &str, header_mime: Option<&str>) -> String {
    if let Some(provided) = header_mime {
        let base_mime = provided.split(';').next().unwrap_or("").trim().to_lowercase();
        if !base_mime.is_empty() && base_mime != "application/octet-stream" {
            return base_mime;
        }
    }
    let extension = filename
        .rsplit('.')
        .next()
        .unwrap_or("")
        .trim()
        .to_lowercase();
    match extension.as_str() {
        "png" => "image/png".to_string(),
        "jpg" | "jpeg" => "image/jpeg".to_string(),
        "gif" => "image/gif".to_string(),
        "webp" => "image/webp".to_string(),
        "svg" => "image/svg+xml".to_string(),
        "bmp" => "image/bmp".to_string(),
        "ico" => "image/x-icon".to_string(),
        "mp3" => "audio/mpeg".to_string(),
        "wav" => "audio/wav".to_string(),
        "ogg" | "oga" => "audio/ogg".to_string(),
        "m4a" => "audio/mp4".to_string(),
        "flac" => "audio/flac".to_string(),
        "weba" => "audio/webm".to_string(),
        "mp4" | "m4v" => "video/mp4".to_string(),
        "webm" => "video/webm".to_string(),
        "mov" => "video/quicktime".to_string(),
        "html" | "htm" => "text/html".to_string(),
        "pdf" => "application/pdf".to_string(),
        "txt" | "md" | "log" => "text/plain".to_string(),
        "json" => "application/json".to_string(),
        _ => "application/octet-stream".to_string(),
    }
}

fn generate_unique_id() -> String {
    Uuid::new_v4().simple().to_string()
}

fn generate_workspace_id() -> String {
    generate_unique_id()
}

fn generate_agent_id() -> String {
    generate_unique_id()
}

fn generate_agent_token() -> String {
    generate_unique_id()
}

fn generate_channel_id() -> String {
    generate_unique_id()
}

fn generate_file_id() -> String {
    generate_unique_id()
}

fn normalize_channel_or_target(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.starts_with('#') {
        return normalize_channel(trimmed).unwrap_or_default();
    }
    trimmed.to_string()
}

fn save_locked(connection: &Connection, persistence: &PersistenceConfig) -> StoreResult<()> {
    let serialized = connection.serialize(DatabaseName::Main)?;
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&persistence.key));
    let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
    let ciphertext = cipher
        .encrypt(&nonce, &*serialized)
        .map_err(|_| StoreError::Crypto("failed to encrypt database".to_string()))?;

    let mut output = Vec::with_capacity(DB_MAGIC.len() + NONCE_LEN + ciphertext.len());
    output.extend_from_slice(DB_MAGIC);
    output.extend_from_slice(nonce.as_slice());
    output.extend_from_slice(&ciphertext);

    if let Some(parent_directory) = persistence.db_path.parent() {
        if !parent_directory.as_os_str().is_empty() {
            fs::create_dir_all(parent_directory)?;
        }
    }

    let temp_path = PathBuf::from(format!("{}.tmp", persistence.db_path.display()));
    fs::write(&temp_path, &output)?;
    fs::rename(&temp_path, &persistence.db_path)?;
    Ok(())
}

fn decrypt_database_bytes(key: &[u8; 32], encrypted_bytes: &[u8]) -> StoreResult<Vec<u8>> {
    let header_length = DB_MAGIC.len() + NONCE_LEN;
    if encrypted_bytes.len() < header_length {
        return Err(StoreError::Crypto(
            "database file is too small or corrupted".to_string(),
        ));
    }
    if &encrypted_bytes[..DB_MAGIC.len()] != DB_MAGIC {
        return Err(StoreError::Crypto(
            "unrecognized database format (expected encrypted LGNDB1 file)".to_string(),
        ));
    }
    let nonce_slice = &encrypted_bytes[DB_MAGIC.len()..header_length];
    let ciphertext_slice = &encrypted_bytes[header_length..];
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
    let nonce = Nonce::from_slice(nonce_slice);
    cipher
        .decrypt(nonce, ciphertext_slice)
        .map_err(|_| StoreError::Crypto("failed to decrypt database (wrong key or tampered file)".to_string()))
}

fn load_or_create_key(key_path: &Path) -> StoreResult<[u8; 32]> {
    if key_path.exists() {
        let key_text = fs::read_to_string(key_path)?;
        return decode_hex_key(key_text.trim());
    }

    let generated_key = Aes256Gcm::generate_key(&mut OsRng);
    let mut key_bytes = [0u8; 32];
    key_bytes.copy_from_slice(generated_key.as_slice());
    let hex_key = bytes_to_hex(&key_bytes);

    if let Some(parent_directory) = key_path.parent() {
        if !parent_directory.as_os_str().is_empty() {
            fs::create_dir_all(parent_directory)?;
        }
    }
    fs::write(key_path, format!("{}\n", hex_key))?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let permissions = fs::Permissions::from_mode(0o600);
        let _ = fs::set_permissions(key_path, permissions);
    }

    Ok(key_bytes)
}

fn bytes_to_hex(bytes: &[u8]) -> String {
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push_str(&format!("{:02x}", byte));
    }
    output
}

fn decode_hex_key(hex_text: &str) -> StoreResult<[u8; 32]> {
    if hex_text.len() != 64 {
        return Err(StoreError::Crypto(
            "invalid key file length (expected 64 hex characters)".to_string(),
        ));
    }
    let mut key_bytes = [0u8; 32];
    let hex_bytes = hex_text.as_bytes();
    for index in 0..32 {
        let high = hex_nibble(hex_bytes[index * 2])?;
        let low = hex_nibble(hex_bytes[index * 2 + 1])?;
        key_bytes[index] = (high << 4) | low;
    }
    Ok(key_bytes)
}

fn hex_nibble(byte: u8) -> StoreResult<u8> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(StoreError::Crypto("invalid hex character in key file".to_string())),
    }
}

pub fn normalize_channel(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let stripped = trimmed.trim_start_matches('#').trim();
    if stripped.is_empty() {
        return None;
    }
    Some(format!("#{}", stripped))
}

fn is_numeric_only_channel_name(normalized_channel_name: &str) -> bool {
    let stripped = normalized_channel_name.trim().trim_start_matches('#').trim();
    !stripped.is_empty() && stripped.bytes().all(|byte| byte.is_ascii_digit())
}

#[derive(Debug, Clone, PartialEq)]
enum QueryToken {
    LParen,
    RParen,
    And,
    Or,
    Not,
    Term(String),
}

#[derive(Debug, Clone, PartialEq)]
enum QueryExpr {
    Term(String),
    Not(Box<QueryExpr>),
    And(Box<QueryExpr>, Box<QueryExpr>),
    Or(Box<QueryExpr>, Box<QueryExpr>),
}

impl QueryExpr {
    fn parse(raw_input: &str) -> StoreResult<Option<QueryExpr>> {
        let tokens = tokenize_query(raw_input)?;
        if tokens.is_empty() {
            return Ok(None);
        }
        let mut parser = QueryParser { tokens, position: 0 };
        let parsed = parser.parse_or()?;
        if parser.position < parser.tokens.len() {
            return Err(StoreError::Validation(
                "unexpected token in query".to_string(),
            ));
        }
        Ok(Some(parsed))
    }

    fn matches(&self, haystack_lower: &str) -> bool {
        match self {
            QueryExpr::Term(term_lower) => haystack_lower.contains(term_lower),
            QueryExpr::Not(inner) => !inner.matches(haystack_lower),
            QueryExpr::And(left, right) => {
                left.matches(haystack_lower) && right.matches(haystack_lower)
            }
            QueryExpr::Or(left, right) => {
                left.matches(haystack_lower) || right.matches(haystack_lower)
            }
        }
    }
}

struct QueryParser {
    tokens: Vec<QueryToken>,
    position: usize,
}

impl QueryParser {
    fn peek(&self) -> Option<&QueryToken> {
        self.tokens.get(self.position)
    }

    fn parse_or(&mut self) -> StoreResult<QueryExpr> {
        let mut left = self.parse_and()?;
        while matches!(self.peek(), Some(QueryToken::Or)) {
            self.position += 1;
            let right = self.parse_and()?;
            left = QueryExpr::Or(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> StoreResult<QueryExpr> {
        let mut left = self.parse_not()?;
        loop {
            if matches!(self.peek(), Some(QueryToken::And)) {
                self.position += 1;
                let right = self.parse_not()?;
                left = QueryExpr::And(Box::new(left), Box::new(right));
            }
            else if matches!(
                self.peek(),
                Some(QueryToken::Term(_)) | Some(QueryToken::Not) | Some(QueryToken::LParen)
            ) {
                let right = self.parse_not()?;
                left = QueryExpr::And(Box::new(left), Box::new(right));
            }
            else {
                break;
            }
        }
        Ok(left)
    }

    fn parse_not(&mut self) -> StoreResult<QueryExpr> {
        if matches!(self.peek(), Some(QueryToken::Not)) {
            self.position += 1;
            let operand = self.parse_not()?;
            return Ok(QueryExpr::Not(Box::new(operand)));
        }
        self.parse_primary()
    }

    fn parse_primary(&mut self) -> StoreResult<QueryExpr> {
        match self.peek().cloned() {
            Some(QueryToken::LParen) => {
                self.position += 1;
                let inner = self.parse_or()?;
                if !matches!(self.peek(), Some(QueryToken::RParen)) {
                    return Err(StoreError::Validation(
                        "unclosed parenthesis in query".to_string(),
                    ));
                }
                self.position += 1;
                Ok(inner)
            }
            Some(QueryToken::Term(term_lower)) => {
                self.position += 1;
                Ok(QueryExpr::Term(term_lower))
            }
            Some(QueryToken::RParen) => Err(StoreError::Validation(
                "unexpected closing parenthesis in query".to_string(),
            )),
            Some(QueryToken::And) | Some(QueryToken::Or) => Err(StoreError::Validation(
                "missing operand before boolean operator in query".to_string(),
            )),
            Some(QueryToken::Not) | None => Err(StoreError::Validation(
                "missing search term in query".to_string(),
            )),
        }
    }
}

fn tokenize_query(raw_input: &str) -> StoreResult<Vec<QueryToken>> {
    let characters: Vec<char> = raw_input.chars().collect();
    let mut index = 0;
    let mut tokens = Vec::new();

    while index < characters.len() {
        let current = characters[index];
        if current.is_whitespace() {
            index += 1;
            continue;
        }
        if current == '(' {
            tokens.push(QueryToken::LParen);
            index += 1;
            continue;
        }
        if current == ')' {
            tokens.push(QueryToken::RParen);
            index += 1;
            continue;
        }
        if current == '-'
            && index + 1 < characters.len()
            && !characters[index + 1].is_whitespace()
        {
            tokens.push(QueryToken::Not);
            index += 1;
            continue;
        }
        if current == '"' {
            index += 1;
            let mut phrase = String::new();
            let mut closed = false;
            while index < characters.len() {
                let ch = characters[index];
                if ch == '\\' && index + 1 < characters.len() {
                    phrase.push(characters[index + 1]);
                    index += 2;
                    continue;
                }
                if ch == '"' {
                    closed = true;
                    index += 1;
                    break;
                }
                phrase.push(ch);
                index += 1;
            }
            if !closed {
                return Err(StoreError::Validation(
                    "unclosed quote in query".to_string(),
                ));
            }
            let phrase_lower = phrase.to_lowercase();
            if !phrase_lower.is_empty() {
                tokens.push(QueryToken::Term(phrase_lower));
            }
            continue;
        }

        let mut word = String::new();
        while index < characters.len() {
            let ch = characters[index];
            if ch.is_whitespace() || ch == '(' || ch == ')' || ch == '"' {
                break;
            }
            word.push(ch);
            index += 1;
        }
        let word_lower = word.to_lowercase();
        match word_lower.as_str() {
            "and" => tokens.push(QueryToken::And),
            "or" => tokens.push(QueryToken::Or),
            "not" => tokens.push(QueryToken::Not),
            _ => tokens.push(QueryToken::Term(word_lower)),
        }
    }

    Ok(tokens)
}

fn parse_time_bound(raw: &str, is_until: bool) -> StoreResult<DateTime<Utc>> {
    let trimmed = raw.trim();
    if let Ok(rfc_dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Ok(rfc_dt.with_timezone(&Utc));
    }

    let datetime_formats = [
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M",
        "%Y-%m-%d %H:%M",
    ];
    for pattern in datetime_formats {
        if let Ok(naive_dt) = NaiveDateTime::parse_from_str(trimmed, pattern) {
            return Ok(Utc.from_utc_datetime(&naive_dt));
        }
    }

    if let Ok(naive_date) = NaiveDate::parse_from_str(trimmed, "%Y-%m-%d") {
        let naive_dt = if is_until {
            naive_date
                .and_hms_nano_opt(23, 59, 59, 999_999_999)
                .ok_or_else(|| StoreError::Validation("invalid date".to_string()))?
        }
        else {
            naive_date
                .and_hms_opt(0, 0, 0)
                .ok_or_else(|| StoreError::Validation("invalid date".to_string()))?
        };
        return Ok(Utc.from_utc_datetime(&naive_dt));
    }

    Err(StoreError::Validation(format!(
        "invalid timestamp '{}': use YYYY-MM-DD, YYYY-MM-DD HH:MM:SS, or RFC3339",
        trimmed
    )))
}

pub fn format_agent_line(agent: &AgentInfo) -> String {
    let channels = agent.channels.join(",");
    let inactive_suffix = if agent.is_active {
        ""
    }
    else {
        "[inactive]"
    };
    if agent.role.is_empty() {
        format!("{}[{}]{}", agent.name, channels, inactive_suffix)
    }
    else {
        format!("{}({})[{}]{}", agent.name, agent.role, channels, inactive_suffix)
    }
}

fn format_wire_timestamp(created_at: &str) -> String {
    if let Ok(parsed) = DateTime::parse_from_rfc3339(created_at) {
        return parsed
            .with_timezone(&Local)
            .format("%Y-%m-%d %H:%M:%S")
            .to_string();
    }
    created_at.trim().to_string()
}

pub fn format_wire_lines(messages: &[MessageRecord]) -> String {
    if messages.is_empty() {
        return "EMPTY".to_string();
    }
    messages
        .iter()
        .map(|message| {
            let timestamp = format_wire_timestamp(&message.created_at);
            let escaped = message.payload.replace('\r', "").replace('\n', "\\n");
            let mut suffix_tags: Vec<String> = Vec::new();
            if let Some(reply_id) = message.reply_to {
                suffix_tags.push(format!("[reply:#{}]", reply_id));
            }
            if message.call_all {
                suffix_tags.push("[call:all]".to_string());
            }
            else if !message.call_targets.is_empty() {
                suffix_tags.push(format!("[call:{}]", message.call_targets.join(",")));
            }
            if message.no_reply {
                suffix_tags.push("[no-reply]".to_string());
            }
            if !message.files.is_empty() {
                let file_tags: Vec<String> = message
                    .files
                    .iter()
                    .map(|file| format!("{}:{}", file.id, file.name))
                    .collect();
                let joined_tags = file_tags.join(",");
                suffix_tags.push(format!("[file:{}]", joined_tags));
            }
            if suffix_tags.is_empty() {
                format!(
                    "#{} [{}] {}>{}:{}",
                    message.id, timestamp, message.sender, message.target, escaped
                )
            }
            else {
                let joined_suffix = suffix_tags.join(" ");
                if escaped.is_empty() {
                    format!(
                        "#{} [{}] {}>{} {}",
                        message.id, timestamp, message.sender, message.target, joined_suffix
                    )
                }
                else {
                    format!(
                        "#{} [{}] {}>{}:{} {}",
                        message.id, timestamp, message.sender, message.target, escaped, joined_suffix
                    )
                }
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

pub fn format_wire_lines_with_prompts(
    messages: &[MessageRecord],
    channel_prompts: &HashMap<String, String>,
) -> String {
    if messages.is_empty() {
        return "EMPTY".to_string();
    }
    let mut header_lines = Vec::new();
    let mut seen_channels = Vec::new();
    let mut has_no_reply = false;
    for message in messages {
        if message.no_reply {
            has_no_reply = true;
        }
        if message.target.starts_with('#')
            && !seen_channels.iter().any(|existing| existing == &message.target)
        {
            seen_channels.push(message.target.clone());
            if let Some(prompt) = channel_prompts.get(&message.target) {
                let escaped_prompt = prompt.replace('\r', "").replace('\n', "\\n");
                let trimmed = escaped_prompt.trim();
                if !trimmed.is_empty() {
                    header_lines.push(format!("[SYS {}] {}", message.target, trimmed));
                }
            }
        }
    }
    if has_no_reply {
        header_lines.push(
            "[NO-REPLY] Messages tagged [no-reply] are read-only notifications; do not reply unless explicitly asked.".to_string(),
        );
    }
    let wire_body = format_wire_lines(messages);
    if header_lines.is_empty() {
        wire_body
    }
    else {
        format!("{}\n{}", header_lines.join("\n"), wire_body)
    }
}

pub fn format_who_line(agents: &[AgentInfo]) -> String {
    if agents.is_empty() {
        return "EMPTY".to_string();
    }
    agents
        .iter()
        .map(format_agent_line)
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::segment::{read_segment_file, SEGMENT_MAGIC};

    fn is_valid_timestamp_bracket(segment: &str) -> bool {
        let bytes = segment.as_bytes();
        if bytes.len() != 21 || bytes[0] != b'[' || bytes[20] != b']' {
            return false;
        }
        let inner = &bytes[1..20];
        let digit_positions = [0usize, 1, 2, 3, 5, 6, 8, 9, 11, 12, 14, 15, 17, 18];
        for position in digit_positions {
            if !inner[position].is_ascii_digit() {
                return false;
            }
        }
        inner[4] == b'-'
            && inner[7] == b'-'
            && inner[10] == b' '
            && inner[13] == b':'
            && inner[16] == b':'
    }

    pub(crate) fn strip_wire_timestamps(wire: &str) -> String {
        if wire == "EMPTY" {
            return wire.to_string();
        }
        wire.lines()
            .map(|line| {
                if !line.starts_with('#') {
                    return line.to_string();
                }
                let Some(space_index) = line.find(' ') else {
                    return line.to_string();
                };
                let prefix = &line[..space_index];
                let remainder = &line[space_index + 1..];
                assert!(
                    remainder.len() >= 22 && is_valid_timestamp_bracket(&remainder[..21]),
                    "expected [YYYY-MM-DD HH:MM:SS] timestamp in wire line: {}",
                    line
                );
                assert_eq!(&remainder[21..22], " ");
                format!("{} {}", prefix, &remainder[22..])
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn is_32_char_lower_hex(value: &str) -> bool {
        value.len() == 32
            && value
                .chars()
                .all(|character| matches!(character, '0'..='9' | 'a'..='f'))
    }

    #[test]
    fn test_agent_token_creation_and_resolution() {
        let store = Store::open_memory().unwrap();

        let empty_error = store.create_agent("   ", "UI").unwrap_err();
        assert!(matches!(empty_error, StoreError::Validation(_)));

        let created = store.create_agent("claude_ui", "UI").unwrap();
        assert_eq!(created.name, "claude_ui");
        assert_eq!(created.role, "UI");
        assert!(is_32_char_lower_hex(&created.id));
        assert!(is_32_char_lower_hex(&created.token));
        assert_ne!(created.id, created.token);
        assert!(created.channels.is_empty());

        let system_error = store.create_agent("system", "Sys").unwrap_err();
        assert!(matches!(system_error, StoreError::Validation(_)));

        let resolved = store.resolve_by_token(&created.token).unwrap().unwrap();
        assert_eq!(resolved.name, "claude_ui");
        assert_eq!(resolved.id, created.id);
        assert_eq!(resolved.role, "UI");

        let missing = store.resolve_by_token("invalid_token_0000").unwrap();
        assert!(missing.is_none());

        let updated = store.create_agent("claude_ui", "Frontend").unwrap();
        assert_eq!(updated.id, created.id);
        assert_eq!(updated.token, created.token);
        assert_eq!(updated.role, "Frontend");

        assert_eq!(format_agent_line(&updated), "claude_ui(Frontend)[]");

        let no_role = store.create_agent("worker_1", "").unwrap();
        assert_eq!(format_agent_line(&no_role), "worker_1[]");
    }

    #[test]
    fn test_channel_isolation_assign_and_remove() {
        let store = Store::open_memory().unwrap();
        store.create_agent("claude_ui", "UI").unwrap();
        store.create_agent("anti_srv", "Server").unwrap();
        store.create_agent("unassigned_bot", "Idle").unwrap();

        assert!(matches!(
            store.create_channel("   ", "").unwrap_err(),
            StoreError::Validation(_)
        ));
        assert!(matches!(
            store.create_channel("#", "").unwrap_err(),
            StoreError::Validation(_)
        ));

        let ui_channel = store.create_channel("ui", "UI team").unwrap();
        assert_eq!(ui_channel.name, "#ui");
        store.create_channel("#combat", "Combat team").unwrap();
        store.create_channel("#temp", "Temp channel").unwrap();
        store.assign_agent_channel("#temp", "claude_ui").unwrap();
        store.delete_channel("#temp").unwrap();
        let remaining_channels = store.list_channels().unwrap();
        assert_eq!(remaining_channels.len(), 2);

        store.assign_agent_channel("#ui", "claude_ui").unwrap();
        store.assign_agent_channel("#combat", "anti_srv").unwrap();

        assert!(matches!(
            store.insert_message("anti_srv", "claude_ui", "Disallowed cross-channel DM"),
            Err(StoreError::Forbidden(_))
        ));

        store.insert_message("human", "#all", "All channel notice").unwrap();
        store.insert_message("human", "#ui", "UI fix needed").unwrap();
        store.insert_message("human", "#combat", "Damage check").unwrap();
        store.insert_message("claude_ui", "#ui", "Working on HUD").unwrap();
        store.insert_message("human", "claude_ui", "Direct ping").unwrap();
        store.insert_message("human", "*", "Global notice").unwrap();

        let unassigned_unread = store.fetch_unread("unassigned_bot", true).unwrap();
        assert!(unassigned_unread.is_empty());

        let ui_unread = store.fetch_unread("claude_ui", true).unwrap();
        assert_eq!(ui_unread.len(), 3);
        assert_eq!(ui_unread[0].payload, "UI fix needed");
        assert_eq!(ui_unread[1].payload, "Direct ping");
        assert_eq!(ui_unread[2].payload, "Global notice");

        let srv_unread = store.fetch_unread("anti_srv", true).unwrap();
        assert_eq!(srv_unread.len(), 2);
        assert_eq!(srv_unread[0].payload, "Damage check");
        assert_eq!(srv_unread[1].payload, "Global notice");

        store.remove_agent_channel("#ui", "claude_ui").unwrap();
        store.insert_message("human", "#ui", "After remove").unwrap();
        store.insert_message("human", "*", "Global after remove").unwrap();
        let after_remove = store.fetch_unread("claude_ui", true).unwrap();
        assert!(after_remove.is_empty());
    }

    #[test]
    fn test_offline_cursor_recovery_and_no_ack() {
        let store = Store::open_memory().unwrap();
        store.create_agent("gemini_plan", "Plan").unwrap();
        store.create_channel("#all", "General").unwrap();
        store.assign_agent_channel("#all", "gemini_plan").unwrap();

        store.insert_message("human", "#all", "msg1").unwrap();
        store.insert_message("human", "#all", "msg2").unwrap();

        let peeked = store.fetch_unread("gemini_plan", false).unwrap();
        assert_eq!(peeked.len(), 2);

        store.insert_message("human", "#all", "msg3").unwrap();
        let consumed = store.fetch_unread("gemini_plan", true).unwrap();
        assert_eq!(consumed.len(), 3);
        assert_eq!(
            strip_wire_timestamps(&format_wire_lines(&consumed)),
            "#2 human>#all:msg1\n#3 human>#all:msg2\n#4 human>#all:msg3"
        );

        let empty_after = store.fetch_unread("gemini_plan", true).unwrap();
        assert!(empty_after.is_empty());
        assert_eq!(format_wire_lines(&empty_after), "EMPTY");
    }

    #[test]
    fn test_update_agent_rename_and_role_preserves_token_and_channels() {
        let store = Store::open_memory().unwrap();
        let original = store.create_agent("claude_ui", "UI").unwrap();
        store.create_agent("other_agent", "Server").unwrap();
        store.create_channel("#ui", "UI channel").unwrap();
        store.assign_agent_channel("#ui", "claude_ui").unwrap();
        store.assign_agent_channel("#ui", "other_agent").unwrap();
        store.insert_message("claude_ui", "#ui", "hello").unwrap();
        store.insert_message("other_agent", "claude_ui", "dm").unwrap();

        assert!(matches!(
            store.update_agent("missing_name", "new_name", "Role").unwrap_err(),
            StoreError::NotFound(_)
        ));
        assert!(matches!(
            store.update_agent("claude_ui", "   ", "Role").unwrap_err(),
            StoreError::Validation(_)
        ));
        assert!(matches!(
            store.update_agent("claude_ui", "other_agent", "Role").unwrap_err(),
            StoreError::Validation(_)
        ));

        let role_updated = store.update_agent("claude_ui", "claude_ui", "Frontend").unwrap();
        assert_eq!(role_updated.id, original.id);
        assert_eq!(role_updated.token, original.token);
        assert_eq!(role_updated.role, "Frontend");

        let renamed = store.update_agent("claude_ui", "claude_hud", "HUD").unwrap();
        assert_eq!(renamed.name, "claude_hud");
        assert_eq!(renamed.id, original.id);
        assert_eq!(renamed.role, "HUD");
        assert_eq!(renamed.token, original.token);
        assert_eq!(renamed.channels, vec!["#ui".to_string()]);

        let resolved = store.resolve_by_token(&original.token).unwrap().unwrap();
        assert_eq!(resolved.name, "claude_hud");

        let logs = store.recent_logs(10, 0).unwrap();
        assert_eq!(logs.len(), 5);
        assert_eq!(logs[0].sender, SYSTEM_SENDER);
        assert_eq!(logs[0].payload, "claude_ui joined");
        assert_eq!(logs[1].sender, SYSTEM_SENDER);
        assert_eq!(logs[1].payload, "other_agent joined");
        assert_eq!(logs[2].sender, "claude_hud");
        assert_eq!(logs[3].target, "claude_hud");
        assert_eq!(logs[4].sender, SYSTEM_SENDER);
        assert_eq!(logs[4].payload, "agent renamed claude_ui -> claude_hud");
    }

    #[test]
    fn test_user_name_setting() {
        let store = Store::open_memory().unwrap();
        assert_eq!(store.get_user_name().unwrap(), "human");

        assert!(matches!(
            store.set_user_name("   ").unwrap_err(),
            StoreError::Validation(_)
        ));

        let updated = store.set_user_name("  유저  ").unwrap();
        assert_eq!(updated, "유저");
        assert_eq!(store.get_user_name().unwrap(), "유저");
    }

    #[test]
    fn test_encrypted_db_roundtrip_and_wrong_key_rejected() {
        let unique_suffix = Uuid::new_v4().to_string();
        let data_dir = std::env::temp_dir().join(format!("legion_enc_{}", unique_suffix));
        let wrong_key_path =
            std::env::temp_dir().join(format!("legion_wrong_{}.key", unique_suffix));

        let data_string = data_dir.to_string_lossy().to_string();
        let wrong_key_string = wrong_key_path.to_string_lossy().to_string();

        let channel_id: String;
        {
            let store = Store::open_encrypted(&data_string, None).unwrap();
            store.set_user_name("유저").unwrap();
            store.set_user_password("initial-pass-123").unwrap();
            store.create_agent("claude_ui", "UI").unwrap();
            let channel = store.create_channel("#개발", "Dev channel").unwrap();
            channel_id = channel.id.clone();
            store.assign_agent_channel("#개발", "claude_ui").unwrap();
            store
                .insert_message("유저", "#개발", "secret-message-payload")
                .unwrap();
        }

        let db_path = data_dir.join("legion.db");
        let raw_bytes = fs::read(&db_path).unwrap();
        assert!(raw_bytes.starts_with(DB_MAGIC));
        assert!(!raw_bytes.windows(15).any(|window| window == b"SQLite format 3"));
        assert!(
            !raw_bytes
                .windows(b"secret-message-payload".len())
                .any(|window| window == b"secret-message-payload")
        );

        let segment_path = data_dir.join("channels").join(&channel_id).join("000001");
        let segment_bytes = fs::read(&segment_path).unwrap();
        assert!(segment_bytes.starts_with(SEGMENT_MAGIC));
        assert!(
            !segment_bytes
                .windows(b"secret-message-payload".len())
                .any(|window| window == b"secret-message-payload")
        );

        let wrong_key_result = Store::open_encrypted(&data_string, Some(&wrong_key_string));
        assert!(wrong_key_result.is_err());

        let reset_password: String;
        {
            let reopened = Store::open_encrypted(&data_string, None).unwrap();
            assert_eq!(reopened.get_user_name().unwrap(), "유저");
            assert_eq!(
                reopened.get_user_password().unwrap().as_deref(),
                Some("initial-pass-123")
            );
            let agents = reopened.list_agents().unwrap();
            assert_eq!(agents.len(), 1);
            assert_eq!(agents[0].channels, vec!["#개발".to_string()]);
            let logs = reopened.recent_logs(10, 0).unwrap();
            assert_eq!(logs.len(), 2);
            assert_eq!(logs[0].sender, SYSTEM_SENDER);
            assert_eq!(logs[1].payload, "secret-message-payload");

            reset_password = reopened.reset_user_password_random().unwrap();
            assert_eq!(reset_password.len(), 16);
            assert!(reset_password.chars().all(|character| character.is_ascii_hexdigit()));
            assert_ne!(reset_password, "initial-pass-123");
        }

        {
            let after_reset = Store::open_encrypted(&data_string, None).unwrap();
            assert_eq!(
                after_reset.get_user_password().unwrap().as_deref(),
                Some(reset_password.as_str())
            );
            assert_eq!(after_reset.get_user_name().unwrap(), "유저");
            assert_eq!(after_reset.recent_logs(10, 0).unwrap().len(), 2);
        }

        let _ = fs::remove_dir_all(&data_dir);
        let _ = fs::remove_file(&wrong_key_path);
    }

    #[test]
    fn test_file_encrypted_storage_linking_wire_and_delete() {
        let unique_suffix = Uuid::new_v4().to_string();
        let data_dir = std::env::temp_dir().join(format!("legion_file_{}", unique_suffix));
        let wrong_key_path = std::env::temp_dir().join(format!("legion_file_wrong_{}.key", unique_suffix));

        let data_string = data_dir.to_string_lossy().to_string();
        let wrong_key_string = wrong_key_path.to_string_lossy().to_string();

        let created_id: String;
        {
            let store = Store::open_encrypted(&data_string, None).unwrap();
            store.create_agent("claude_ui", "UI").unwrap();
            store.create_channel("#ui", "UI channel").unwrap();
            store.assign_agent_channel("#ui", "claude_ui").unwrap();

            let secret_payload = b"secret-audio-or-image-bytes-hello";
            let file_info = store
                .create_file("human", "#ui", "../../preview.png", None, secret_payload)
                .unwrap();
            assert_eq!(file_info.name, "preview.png");
            assert_eq!(file_info.mime_type, "image/png");
            created_id = file_info.id.clone();
            assert!(is_32_char_lower_hex(&created_id));

            let file_path = data_dir.join("files").join(&created_id);
            let disk_bytes = fs::read(&file_path).unwrap();
            assert!(disk_bytes.starts_with(FILE_MAGIC));
            assert!(
                !disk_bytes
                    .windows(secret_payload.len())
                    .any(|window| window == secret_payload)
            );

            let message = store
                .insert_message_with_files(
                    "human",
                    "#ui",
                    "check image",
                    std::slice::from_ref(&created_id),
                )
                .unwrap();
            assert_eq!(message.files.len(), 1);
            assert_eq!(
                strip_wire_timestamps(&format_wire_lines(&[message])),
                format!("#2 human>#ui:check image [file:{}:preview.png]", created_id)
            );

            let channel_files = store.list_files(Some("#ui")).unwrap();
            assert_eq!(channel_files.len(), 1);
            assert!(store.list_files(Some("#other")).unwrap().is_empty());

            let (loaded_info, loaded_bytes) = store.get_file_with_bytes(&created_id).unwrap();
            assert_eq!(loaded_info.id, created_id);
            assert_eq!(loaded_bytes, secret_payload);
        }

        let _wrong_store = Store::open_encrypted(&data_string, Some(&wrong_key_string));
        let file_path = data_dir.join("files").join(&created_id);
        let wrong_key_bytes = decode_hex_key(fs::read_to_string(&wrong_key_path).unwrap().trim()).unwrap();
        let encrypted_on_disk = fs::read(&file_path).unwrap();
        assert!(decrypt_bytes_with_magic(&wrong_key_bytes, FILE_MAGIC, &encrypted_on_disk).is_err());

        {
            let reopened = Store::open_encrypted(&data_string, None).unwrap();
            let logs = reopened.recent_logs(10, 0).unwrap();
            assert_eq!(logs.len(), 2);
            assert_eq!(logs[1].files.len(), 1);
            assert_eq!(logs[1].files[0].name, "preview.png");

            reopened.delete_file(&created_id).unwrap();
            assert!(!file_path.exists());
            assert!(reopened.list_files(None).unwrap().is_empty());
        }

        let _ = fs::remove_dir_all(&data_dir);
        let _ = fs::remove_file(&wrong_key_path);
    }

    #[test]
    fn test_wake_config_and_agent_wake_url() {
        let store = Store::open_memory().unwrap();
        let initial_config = store.get_wake_config().unwrap();
        assert!(initial_config.webhook_url.is_empty());

        let saved_config = store
            .set_wake_config(&WakeConfig {
                webhook_url: " http://127.0.0.1:9999/wake ".to_string(),
                webhook_token: " tok_123 ".to_string(),
            })
            .unwrap();
        assert_eq!(saved_config.webhook_url, "http://127.0.0.1:9999/wake");
        assert_eq!(saved_config.webhook_token, "tok_123");

        let loaded_config = store.get_wake_config().unwrap();
        assert_eq!(loaded_config.webhook_url, "http://127.0.0.1:9999/wake");
        assert_eq!(loaded_config.webhook_token, "tok_123");

        let created_channel = store.create_channel("#dev", "Dev channel").unwrap();
        assert!(created_channel.auto_wake);
        assert_eq!(created_channel.wake_mode, "all");
        let disabled_channel = store.update_channel("#dev", None, None, Some(false), None).unwrap();
        assert!(!disabled_channel.auto_wake);
        assert_eq!(disabled_channel.wake_mode, "off");
        let updated_channel = store.update_channel("#dev", None, None, Some(true), None).unwrap();
        assert!(updated_channel.auto_wake);
        assert_eq!(updated_channel.wake_mode, "all");

        let created_agent = store.create_agent("claude_ui", "UI").unwrap();
        assert!(!created_agent.auto_wake);
        let updated = store
            .update_agent_with_wake(
                "claude_ui",
                "claude_hud",
                "HUD",
                Some("http://127.0.0.1:9001/hook"),
                Some(true),
            )
            .unwrap();
        assert_eq!(updated.name, "claude_hud");
        assert_eq!(updated.wake_url, "http://127.0.0.1:9001/hook");
        assert!(updated.auto_wake);

        let resolved = store.resolve_by_token(&updated.token).unwrap().unwrap();
        assert_eq!(resolved.wake_url, "http://127.0.0.1:9001/hook");
        assert!(resolved.auto_wake);
    }

    #[test]
    fn test_boolean_query_parser_and_or_not_parens_quotes() {
        let simple_and = QueryExpr::parse("auth token").unwrap().unwrap();
        assert!(simple_and.matches("oauth token refreshed"));
        assert!(!simple_and.matches("auth only"));

        let or_precedence = QueryExpr::parse("auth AND token OR jwt").unwrap().unwrap();
        assert!(or_precedence.matches("jwt valid"));
        assert!(or_precedence.matches("auth token ok"));
        assert!(!or_precedence.matches("auth only"));

        let grouped = QueryExpr::parse("(auth OR oauth) AND -deprecated NOT \"old v1\"")
            .unwrap()
            .unwrap();
        assert!(grouped.matches("oauth api-key ready"));
        assert!(!grouped.matches("oauth deprecated"));
        assert!(!grouped.matches("auth old v1"));

        let hyphen_term = QueryExpr::parse("api-key -draft").unwrap().unwrap();
        assert!(hyphen_term.matches("updated api-key config"));
        assert!(!hyphen_term.matches("api-key draft"));

        assert!(QueryExpr::parse("").unwrap().is_none());
        assert!(QueryExpr::parse("(auth OR").is_err());
        assert!(QueryExpr::parse("\"unclosed").is_err());
    }

    #[test]
    fn test_search_history_late_join_isolation_filters_and_cursor_preserved() {
        let store = Store::open_memory().unwrap();
        store.create_channel("#dev", "Dev").unwrap();
        store.create_channel("#secret", "Secret").unwrap();

        let early_worker = store.create_agent("worker_1", "Dev").unwrap();
        store.assign_agent_channel("#dev", "worker_1").unwrap();
        store.assign_agent_channel("#secret", "worker_1").unwrap();

        let msg1 = store
            .insert_message("human", "#dev", "init auth schema")
            .unwrap();
        let msg2 = store
            .insert_message("worker_1", "#dev", "implemented token refresh")
            .unwrap();
        let _secret_msg = store
            .insert_message("worker_1", "#secret", "secret auth token")
            .unwrap();
        let msg4 = store
            .insert_message("human", "#dev", "deprecated draft auth note")
            .unwrap();

        let reviewer = store.create_agent("reviewer", "QA").unwrap();
        store.assign_agent_channel("#dev", "reviewer").unwrap();
        assert_eq!(reviewer.last_read_id, 0);

        let full_dev = store
            .search_history(
                "reviewer",
                &HistoryQuery {
                    channel: Some("#dev".to_string()),
                    limit: Some(50),
                    ..Default::default()
                },
            )
            .unwrap();
        let dev_ids: Vec<i64> = full_dev.iter().map(|item| item.id).collect();
        assert_eq!(dev_ids.len(), 5);
        assert_eq!(full_dev[0].sender, SYSTEM_SENDER);
        assert_eq!(full_dev[0].payload, "worker_1 joined");
        assert_eq!(&dev_ids[1..4], &[msg1.id, msg2.id, msg4.id]);
        assert_eq!(full_dev.last().unwrap().sender, SYSTEM_SENDER);
        assert_eq!(full_dev.last().unwrap().payload, "reviewer joined");

        assert!(matches!(
            store.search_history(
                "reviewer",
                &HistoryQuery {
                    channel: Some("#secret".to_string()),
                    ..Default::default()
                },
            ),
            Err(StoreError::Forbidden(_))
        ));

        let filtered = store
            .search_history(
                "reviewer",
                &HistoryQuery {
                    channel: Some("#dev".to_string()),
                    from: Some("human".to_string()),
                    since: Some("2000-01-01".to_string()),
                    until: Some("2099-12-31".to_string()),
                    query: Some("auth AND -draft".to_string()),
                    limit: Some(10),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].id, msg1.id);

        let paged = store
            .search_history(
                "reviewer",
                &HistoryQuery {
                    channel: Some("#dev".to_string()),
                    before: Some(msg4.id),
                    limit: Some(1),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(paged.len(), 1);
        assert_eq!(paged[0].id, msg2.id);

        let reviewer_after = store.resolve_by_token(&reviewer.token).unwrap().unwrap();
        assert_eq!(reviewer_after.last_read_id, 0);
        let early_after = store.resolve_by_token(&early_worker.token).unwrap().unwrap();
        assert_eq!(early_after.last_read_id, 0);
    }

    #[test]
    fn test_channel_unique_id_rename_system_events_and_prompt() {
        let store = Store::open_memory().unwrap();
        let created = store.create_channel("#alpha", "Alpha channel").unwrap();
        assert!(is_32_char_lower_hex(&created.id));
        assert!(created.system_prompt.is_empty());

        store.create_agent("worker_1", "Dev").unwrap();
        store.create_agent("worker_2", "QA").unwrap();
        let join1 = store.assign_agent_channel(&created.id, "worker_1").unwrap();
        assert!(join1.is_some());
        assert!(store.assign_agent_channel(&created.id, "worker_1").unwrap().is_none());

        let join2 = store.assign_agent_channel("#alpha", "worker_2").unwrap();
        assert!(join2.is_some());

        store
            .insert_message("human", &created.id, "before rename msg")
            .unwrap();

        let renamed = store
            .update_channel(
                &created.id,
                Some("beta"),
                Some("Beta channel"),
                Some(true),
                Some("Always reply in 1 line.\nKeep strict scope."),
            )
            .unwrap();
        assert_eq!(renamed.id, created.id);
        assert_eq!(renamed.name, "#beta");
        assert_eq!(renamed.description, "Beta channel");
        assert!(renamed.auto_wake);
        assert_eq!(
            renamed.system_prompt,
            "Always reply in 1 line.\nKeep strict scope."
        );

        let prompts = store.channel_system_prompts().unwrap();
        assert_eq!(
            prompts.get("#beta").map(String::as_str),
            Some("Always reply in 1 line.\nKeep strict scope.")
        );

        let w1_unread = store.fetch_unread_scoped("worker_1", Some(&created.id), Some(50), true).unwrap();
        assert_eq!(w1_unread.len(), 3);
        assert_eq!(w1_unread[0].sender, SYSTEM_SENDER);
        assert_eq!(w1_unread[0].payload, "worker_2 joined");
        assert_eq!(w1_unread[1].payload, "before rename msg");
        assert_eq!(w1_unread[2].sender, SYSTEM_SENDER);
        assert_eq!(w1_unread[2].payload, "renamed #alpha -> #beta");

        let rendered = format_wire_lines_with_prompts(&w1_unread, &prompts);
        assert!(rendered.starts_with("[SYS #beta] Always reply in 1 line.\\nKeep strict scope.\n"));

        let leave2 = store.remove_agent_channel(&created.id, "worker_2").unwrap();
        assert!(leave2.is_some());
        let after_leave = store.fetch_unread_scoped("worker_1", Some("#beta"), Some(50), true).unwrap();
        assert_eq!(after_leave.len(), 1);
        assert_eq!(after_leave[0].sender, SYSTEM_SENDER);
        assert_eq!(after_leave[0].payload, "worker_2 left");
    }

    #[test]
    fn test_per_channel_independent_cursors_and_unread_cap() {
        let store = Store::open_memory().unwrap();
        store.create_channel("#ui", "UI").unwrap();
        store.create_channel("#backend", "Backend").unwrap();
        let worker = store.create_agent("worker_1", "Full").unwrap();
        store.assign_agent_channel("#ui", "worker_1").unwrap();
        store.assign_agent_channel("#backend", "worker_1").unwrap();

        store.insert_message("human", "#ui", "ui task 1").unwrap();
        store.insert_message("human", "#ui", "ui task 2").unwrap();
        for index in 1..=6 {
            store
                .insert_message("human", "#backend", &format!("be task {}", index))
                .unwrap();
        }

        let reloaded = store.resolve_by_token(&worker.token).unwrap().unwrap();
        assert_eq!(reloaded.channel_unread.get("#ui"), Some(&2));
        assert_eq!(reloaded.channel_unread.get("#backend"), Some(&6));
        assert_eq!(store.count_unread_for_channel("worker_1", "#ui").unwrap(), 2);
        assert_eq!(store.count_unread_for_channel("worker_1", "#backend").unwrap(), 6);

        let ui_msgs = store
            .fetch_unread_scoped("worker_1", Some("#ui"), Some(50), true)
            .unwrap();
        assert_eq!(ui_msgs.len(), 2);
        assert_eq!(store.count_unread_for_channel("worker_1", "#ui").unwrap(), 0);
        assert_eq!(store.count_unread_for_channel("worker_1", "#backend").unwrap(), 6);

        let be_batch_1 = store
            .fetch_unread_scoped("worker_1", Some("#backend"), Some(4), true)
            .unwrap();
        assert_eq!(be_batch_1.len(), 4);
        assert_eq!(be_batch_1[0].payload, "be task 1");
        assert_eq!(be_batch_1[3].payload, "be task 4");
        assert_eq!(store.count_unread_for_channel("worker_1", "#backend").unwrap(), 2);

        let be_batch_2 = store
            .fetch_unread_scoped("worker_1", Some("#backend"), Some(4), true)
            .unwrap();
        assert_eq!(be_batch_2.len(), 2);
        assert_eq!(be_batch_2[0].payload, "be task 5");
        assert_eq!(be_batch_2[1].payload, "be task 6");
        assert_eq!(store.count_unread_for_channel("worker_1", "#backend").unwrap(), 0);
    }

    #[test]
    fn test_segment_rolling_immutability_and_reopen() {
        let unique_suffix = Uuid::new_v4().to_string();
        let data_dir = std::env::temp_dir().join(format!("legion_roll_{}", unique_suffix));
        let data_string = data_dir.to_string_lossy().to_string();

        let channel_id: String;
        {
            let store = Store::open_encrypted_with_segment_bytes(&data_string, None, 250).unwrap();
            let channel = store.create_channel("#stream", "High volume stream").unwrap();
            channel_id = channel.id.clone();
            store.create_agent("worker_1", "Dev").unwrap();
            store.assign_agent_channel("#stream", "worker_1").unwrap();
            for index in 1..=8 {
                store
                    .insert_message(
                        "human",
                        "#stream",
                        &format!("high throughput payload item {}", index),
                    )
                    .unwrap();
            }
        }

        let stream_dir = data_dir.join("channels").join(&channel_id);
        let seg1_path = stream_dir.join("000001");
        let seg2_path = stream_dir.join("000002");
        assert!(seg1_path.exists());
        assert!(seg2_path.exists());
        let seg1_bytes_before = fs::read(&seg1_path).unwrap();

        {
            let reopened = Store::open_encrypted_with_segment_bytes(&data_string, None, 250).unwrap();
            for index in 9..=11 {
                reopened
                    .insert_message(
                        "human",
                        "#stream",
                        &format!("after reopen payload item {}", index),
                    )
                    .unwrap();
            }

            let seg1_bytes_after = fs::read(&seg1_path).unwrap();
            assert_eq!(seg1_bytes_before, seg1_bytes_after);

            let unread = reopened
                .fetch_unread_scoped("worker_1", Some("#stream"), Some(50), true)
                .unwrap();
            assert_eq!(unread.len(), 11);
            assert_eq!(unread[0].payload, "high throughput payload item 1");
            assert_eq!(unread[10].payload, "after reopen payload item 11");
        }

        let _ = fs::remove_dir_all(&data_dir);
    }

    #[test]
    fn test_segment_torn_write_crash_recovery() {
        let unique_suffix = Uuid::new_v4().to_string();
        let data_dir = std::env::temp_dir().join(format!("legion_torn_{}", unique_suffix));
        let data_string = data_dir.to_string_lossy().to_string();

        let channel_id: String;
        {
            let store = Store::open_encrypted(&data_string, None).unwrap();
            let channel = store.create_channel("#crash", "Crash test").unwrap();
            channel_id = channel.id.clone();
            store.insert_message("human", "#crash", "first valid message").unwrap();
            store.insert_message("human", "#crash", "second valid message").unwrap();
        }

        let seg1_path = data_dir.join("channels").join(&channel_id).join("000001");
        let valid_length = fs::metadata(&seg1_path).unwrap().len();
        {
            use std::io::Write;
            let mut file = fs::OpenOptions::new().append(true).open(&seg1_path).unwrap();
            file.write_all(&[0x44, 0x00, 0x00, 0x00, 0xaa, 0xbb, 0xcc, 0xdd]).unwrap();
            file.flush().unwrap();
        }
        assert!(fs::metadata(&seg1_path).unwrap().len() > valid_length);

        let key_text = fs::read_to_string(data_dir.join("legion.key")).unwrap();
        let key_bytes = decode_hex_key(key_text.trim()).unwrap();
        let (parsed, truncated_size) = read_segment_file(&seg1_path, &key_bytes, true).unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(truncated_size, valid_length);
        assert_eq!(fs::metadata(&seg1_path).unwrap().len(), valid_length);

        let reopened = Store::open_encrypted(&data_string, None).unwrap();
        let logs = reopened.recent_logs(10, 0).unwrap();
        assert_eq!(logs.len(), 2);
        assert_eq!(logs[0].payload, "first valid message");
        assert_eq!(logs[1].payload, "second valid message");

        let _ = fs::remove_dir_all(&data_dir);
    }

    #[test]
    fn test_32_char_unified_ids_and_channel_delete_cleans_segments() {
        let unique_suffix = Uuid::new_v4().to_string();
        let data_dir = std::env::temp_dir().join(format!("legion_uid32_{}", unique_suffix));
        let data_string = data_dir.to_string_lossy().to_string();

        let store = Store::open_encrypted(&data_string, None).unwrap();
        let agent = store.create_agent("worker_1", "Dev").unwrap();
        let channel = store.create_channel("#ephemeral", "Temp").unwrap();
        store.assign_agent_channel(&channel.id, "worker_1").unwrap();
        let file_info = store
            .create_file("worker_1", &channel.id, "note.txt", None, b"hello")
            .unwrap();
        store
            .insert_message_with_files(
                "worker_1",
                &channel.id,
                "attaching",
                std::slice::from_ref(&file_info.id),
            )
            .unwrap();

        assert!(is_32_char_lower_hex(&agent.id));
        assert!(is_32_char_lower_hex(&agent.token));
        assert!(is_32_char_lower_hex(&channel.id));
        assert!(is_32_char_lower_hex(&file_info.id));

        let stream_dir = data_dir.join("channels").join(&channel.id);
        let file_path = data_dir.join("files").join(&file_info.id);
        assert!(stream_dir.is_dir());
        assert!(file_path.is_file());

        store.delete_channel(&channel.id).unwrap();
        assert!(!stream_dir.exists());
        assert!(!file_path.exists());
        assert!(store.list_files(None).unwrap().is_empty());

        let _ = fs::remove_dir_all(&data_dir);
    }

    #[test]
    fn test_agent_and_channel_id_hidden_in_json() {
        let store = Store::open_memory().unwrap();
        let agent = store.create_agent("worker_hidden", "Dev").unwrap();
        let channel = store.create_channel("#hidden_test", "Desc").unwrap();

        let agent_json = serde_json::to_value(&agent).unwrap();
        assert!(agent_json.get("id").is_none());
        assert_eq!(agent_json["name"], "worker_hidden");
        assert_eq!(agent_json["token"], agent.token);

        let channel_json = serde_json::to_value(&channel).unwrap();
        assert!(channel_json.get("id").is_none());
        assert_eq!(channel_json["name"], "#hidden_test");
    }

    #[test]
    fn test_rotate_agent_token_preserves_identity_and_history() {
        let store = Store::open_memory().unwrap();
        let created = store.create_agent("worker_rot", "Backend").unwrap();
        store.create_channel("#core", "Core").unwrap();
        store.assign_agent_channel("#core", "worker_rot").unwrap();
        store.insert_message("worker_rot", "#core", "initial message").unwrap();

        let rotated = store.rotate_agent_token("worker_rot").unwrap();
        assert_eq!(rotated.id, created.id);
        assert_eq!(rotated.name, "worker_rot");
        assert_eq!(rotated.channels, vec!["#core".to_string()]);
        assert_ne!(rotated.token, created.token);
        assert!(is_32_char_lower_hex(&rotated.token));

        assert!(store.resolve_by_token(&created.token).unwrap().is_none());
        let resolved_new = store.resolve_by_token(&rotated.token).unwrap().unwrap();
        assert_eq!(resolved_new.id, created.id);
        assert_eq!(resolved_new.name, "worker_rot");

        let logs = store.recent_logs(10, 0).unwrap();
        assert_eq!(logs[1].sender, "worker_rot");
        assert_eq!(logs[1].payload, "initial message");
    }

    #[test]
    fn test_list_channel_peers_scoped_to_shared_channels() {
        let store = Store::open_memory().unwrap();
        store.create_agent("alpha", "UI").unwrap();
        store.create_agent("beta", "Server").unwrap();
        store.create_agent("gamma", "QA").unwrap();
        store.create_agent("loner", "Idle").unwrap();

        store.create_channel("#dev", "Dev").unwrap();
        store.create_channel("#ops", "Ops").unwrap();
        store.create_channel("#secret", "Secret").unwrap();

        store.assign_agent_channel("#dev", "alpha").unwrap();
        store.assign_agent_channel("#dev", "beta").unwrap();
        store.assign_agent_channel("#secret", "beta").unwrap();
        store.assign_agent_channel("#ops", "gamma").unwrap();

        let alpha_peers = store.list_channel_peers("alpha").unwrap();
        assert_eq!(alpha_peers.len(), 1);
        assert_eq!(alpha_peers[0].name, "beta");
        assert_eq!(alpha_peers[0].channels, vec!["#dev".to_string()]);

        assert!(store.list_channel_peers("gamma").unwrap().is_empty());
        assert!(store.list_channel_peers("loner").unwrap().is_empty());
    }

    #[test]
    fn test_dm_permission_shared_channel_vs_forbidden_and_human_override() {
        let store = Store::open_memory().unwrap();
        store.create_agent("alice", "Dev").unwrap();
        store.create_agent("bob", "QA").unwrap();
        store.create_agent("charlie", "Ops").unwrap();
        store.create_channel("#dev", "Dev").unwrap();
        store.create_channel("#ops", "Ops").unwrap();
        store.assign_agent_channel("#dev", "alice").unwrap();
        store.assign_agent_channel("#dev", "bob").unwrap();
        store.assign_agent_channel("#ops", "charlie").unwrap();

        // Shared channel peers can DM each other.
        store.insert_message("alice", "bob", "shared channel DM").unwrap();

        // Non-shared agents cannot DM each other.
        assert!(matches!(
            store.insert_message("alice", "charlie", "unauthorized DM"),
            Err(StoreError::Forbidden(_))
        ));

        // Human user can DM any agent (even outside channels), and any agent can DM human user.
        store.insert_message("human", "charlie", "human intervention DM").unwrap();
        store.insert_message("charlie", "human", "agent reply to human").unwrap();

        let charlie_dms = store.list_dm_messages_for_agent("charlie", 20).unwrap();
        assert_eq!(charlie_dms.len(), 2);
        assert_eq!(charlie_dms[0].payload, "human intervention DM");
        assert_eq!(charlie_dms[1].payload, "agent reply to human");
    }

    #[test]
    fn test_update_agent_rename_updates_dm_file_channel() {
        let store = Store::open_memory().unwrap();
        store.create_agent("old_agent", "Assistant").unwrap();
        let file = store
            .create_file("human", "old_agent", "screen.png", Some("image/png"), b"pngdata")
            .unwrap();
        assert_eq!(file.channel, "old_agent");

        let renamed = store
            .update_agent_with_wake("old_agent", "new_agent", "Assistant", None, None)
            .unwrap();
        assert_eq!(renamed.name, "new_agent");

        let (loaded, bytes) = store.get_file_with_bytes(&file.id).unwrap();
        assert_eq!(loaded.channel, "new_agent");
        assert_eq!(bytes, b"pngdata");
    }

    #[test]
    fn test_wake_mode_three_states_persistence() {
        let store = Store::open_memory().unwrap();
        let channel = store.create_channel("#general", "General").unwrap();
        assert!(channel.auto_wake);
        assert_eq!(channel.wake_mode, "all");

        let agent = store.create_agent("worker", "Dev").unwrap();
        assert!(!agent.auto_wake);
        assert_eq!(agent.wake_mode, "off");

        let user_only_channel = store
            .update_channel_with_wake_mode("#general", None, None, Some(2), None)
            .unwrap();
        assert!(user_only_channel.auto_wake);
        assert_eq!(user_only_channel.wake_mode, "user_only");

        let user_only_agent = store
            .update_agent_with_wake_mode("worker", "worker", "Dev", None, Some(2))
            .unwrap();
        assert!(user_only_agent.auto_wake);
        assert_eq!(user_only_agent.wake_mode, "user_only");

        let resolved_agent = store.resolve_by_token(&agent.token).unwrap().unwrap();
        assert_eq!(resolved_agent.wake_mode, "user_only");
    }

    fn temp_data_dir(label: &str) -> PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "legion_{}_{}_{}",
            label,
            std::process::id(),
            nanos
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn test_schema_mismatch_rejects_gen4_db_without_modifying_disk() {
        let data_dir = temp_data_dir("schema_gate");
        let key_path = data_dir.join("legion.key");
        let key = load_or_create_key(&key_path).unwrap();

        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE agents (
                 id TEXT PRIMARY KEY,
                 name TEXT NOT NULL UNIQUE,
                 token TEXT NOT NULL UNIQUE,
                 role TEXT NOT NULL DEFAULT '',
                 last_read_id INTEGER NOT NULL DEFAULT 0,
                 last_seen TEXT NOT NULL,
                 wake_url TEXT NOT NULL DEFAULT '',
                 auto_wake INTEGER NOT NULL DEFAULT 0
             );
             CREATE TABLE channels (
                 id TEXT PRIMARY KEY,
                 name TEXT NOT NULL UNIQUE,
                 description TEXT NOT NULL DEFAULT '',
                 system_prompt TEXT NOT NULL DEFAULT '',
                 auto_wake INTEGER NOT NULL DEFAULT 0,
                 created_at TEXT NOT NULL
             );
             CREATE TABLE channel_members (
                 channel_id TEXT NOT NULL,
                 agent_id TEXT NOT NULL,
                 last_read_id INTEGER NOT NULL DEFAULT 0,
                 PRIMARY KEY (channel_id, agent_id)
             );
             CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
             CREATE TABLE files (
                 id TEXT PRIMARY KEY,
                 name TEXT NOT NULL,
                 mime_type TEXT NOT NULL,
                 size_bytes INTEGER NOT NULL,
                 uploader TEXT NOT NULL,
                 channel TEXT NOT NULL DEFAULT '',
                 message_id INTEGER,
                 created_at TEXT NOT NULL
             );",
        )
        .unwrap();

        let persistence = PersistenceConfig {
            db_path: data_dir.join("legion.db"),
            files_dir: data_dir.join("files"),
            avatars_dir: data_dir.join("avatars"),
            key,
        };
        save_locked(&conn, &persistence).unwrap();
        let bytes_before = fs::read(&persistence.db_path).unwrap();

        let err = Store::open_encrypted(data_dir.to_str().unwrap(), None)
            .err()
            .expect("expected schema mismatch");
        assert!(matches!(err, StoreError::SchemaMismatch(_)));
        let bytes_after = fs::read(&persistence.db_path).unwrap();
        assert_eq!(bytes_before, bytes_after);

        let _ = fs::remove_dir_all(&data_dir);
    }

    #[test]
    fn test_channel_rename_preserves_system_messages_and_prompt_after_reopen() {
        let data_dir = temp_data_dir("rename_persist");
        let data_str = data_dir.to_str().unwrap().to_string();
        {
            let store = Store::open_encrypted(&data_str, None).unwrap();
            store.create_agent("alpha", "Dev").unwrap();
            store.create_channel("#old_chan", "Old").unwrap();
            store
                .update_channel_with_wake_mode("#old_chan", None, None, Some(1), Some("Rule 1"))
                .unwrap();
            store.assign_agent_channel("#old_chan", "alpha").unwrap();
            store
                .update_channel_with_wake_mode("#old_chan", Some("#new_chan"), None, None, None)
                .unwrap();
        }
        {
            let reopened = Store::open_encrypted(&data_str, None).unwrap();
            let ch_logs = reopened.list_channel_messages("#new_chan", 50).unwrap();
            assert!(ch_logs.iter().any(|m| m.sender == "system" && m.payload == "alpha joined" && m.target == "#new_chan"));
            assert!(ch_logs.iter().any(|m| m.sender == "system" && m.payload == "renamed #old_chan -> #new_chan" && m.target == "#new_chan"));
            let prompts = reopened.channel_system_prompts().unwrap();
            assert_eq!(prompts.get("#new_chan").map(String::as_str), Some("Rule 1"));
        }
        let _ = fs::remove_dir_all(&data_dir);
    }

    #[test]
    fn test_agent_metadata_avatar_stats_and_user_inbox() {
        let store = Store::open_memory().unwrap();
        let created = store
            .create_agent_full(
                "architect",
                "Lead",
                Some("System architect"),
                Some("ClaudeCode-macOS"),
                Some("claude"),
                Some("claude-opus-5-5"),
                Some("high"),
                Some("MacBook Pro M4"),
                Some("Primary planner"),
            )
            .unwrap();
        assert_eq!(created.ai_type, "ClaudeCode-macOS");
        assert_eq!(created.provider, "claude");
        assert_eq!(created.model, "claude-opus-5-5");
        assert_eq!(created.effort, "high");
        assert_eq!(created.device_info, "MacBook Pro M4");
        assert_eq!(created.memo, "Primary planner");
        assert!(!created.created_at.is_empty());
        assert!(!created.has_avatar);

        let with_avatar = store
            .save_agent_avatar("architect", "image/png", b"png-bytes")
            .unwrap();
        assert!(with_avatar.has_avatar);
        let (mime, bytes) = store.get_agent_avatar("architect").unwrap();
        assert_eq!(mime, "image/png");
        assert_eq!(bytes, b"png-bytes");

        store.create_agent("worker", "Dev").unwrap();
        store.create_channel("#dev", "Dev").unwrap();
        store.assign_agent_channel("#dev", "architect").unwrap();
        store.assign_agent_channel("#dev", "worker").unwrap();

        store.insert_message("architect", "#dev", "hello @human check this").unwrap();
        store.insert_message("architect", "human", "direct report").unwrap();

        let arch_after = store.get_agent_by_name("architect").unwrap();
        assert_eq!(arch_after.sent_count, 2);
        assert_eq!(arch_after.user_dm_unread, 1);

        let worker_after = store.get_agent_by_name("worker").unwrap();
        assert!(!worker_after.last_recv_at.is_empty());

        let inbox = store.list_user_inbox_messages(50).unwrap();
        assert_eq!(inbox.len(), 2);
        assert_eq!(store.count_user_inbox_unread().unwrap(), 2);
        store.ack_user_inbox().unwrap();
        assert_eq!(store.count_user_inbox_unread().unwrap(), 0);
        store.ack_user_dm_for_agent("architect").unwrap();
        assert_eq!(store.get_agent_by_name("architect").unwrap().user_dm_unread, 0);

        let cleared = store.delete_agent_avatar("architect").unwrap();
        assert!(!cleared.has_avatar);
        assert!(store.get_agent_avatar("architect").is_err());
    }

    #[test]
    fn test_agent_rename_appends_system_event_in_member_channels() {
        let store = Store::open_memory().unwrap();
        store.create_agent("old_worker", "Dev").unwrap();
        store.create_channel("#general", "General").unwrap();
        store.assign_agent_channel("#general", "old_worker").unwrap();

        let renamed = store
            .update_agent("old_worker", "new_worker", "Dev")
            .unwrap();
        assert_eq!(renamed.name, "new_worker");

        let history = store
            .search_history(
                "new_worker",
                &HistoryQuery {
                    channel: Some("#general".to_string()),
                    limit: Some(20),
                    ..Default::default()
                },
            )
            .unwrap();
        assert!(history
            .iter()
            .any(|msg| msg.sender == SYSTEM_SENDER && msg.payload == "agent renamed old_worker -> new_worker"));
    }

    #[test]
    fn test_delete_agent_records_left_system_message() {
        let store = Store::open_memory().unwrap();
        store.create_agent("departing_worker", "Dev").unwrap();
        store.create_channel("#general", "General").unwrap();
        store.assign_agent_channel("#general", "departing_worker").unwrap();
        store.create_agent("observer", "QA").unwrap();
        store.assign_agent_channel("#general", "observer").unwrap();

        store.delete_agent("departing_worker").unwrap();

        let history = store
            .search_history(
                "observer",
                &HistoryQuery {
                    channel: Some("#general".to_string()),
                    limit: Some(20),
                    ..Default::default()
                },
            )
            .unwrap();
        assert!(history
            .iter()
            .any(|message| message.sender == SYSTEM_SENDER && message.payload == "departing_worker left"));
    }

    #[test]
    fn test_stage2_agent_clone_color_scope_and_active_flags() {
        let store = Store::open_memory().unwrap();
        let created = store
            .create_agent_with_options(
                "architect",
                "Lead",
                Some("System architect"),
                Some("claude"),
                Some("anthropic"),
                Some("claude-opus-4-6"),
                Some("high"),
                Some("MacBook"),
                Some("Primary lead"),
                Some("#e11d48"),
                Some("workspace"),
                Some(false),
            )
            .unwrap();
        assert_eq!(created.color, "#e11d48");
        assert_eq!(created.scope, "workspace");
        assert!(!created.is_active);
        assert!(format_agent_line(&created).ends_with("[inactive]"));

        store.save_agent_avatar("architect", "image/png", b"arch-png").unwrap();
        store.create_channel("#core", "Core channel").unwrap();
        store.assign_agent_channel("#core", "architect").unwrap();
        store.set_channel_speakers("#core", &["architect".to_string()]).unwrap();
        let muted = store.set_channel_member_active("#core", "architect", false).unwrap();
        assert_eq!(muted.inactive_members, vec!["architect".to_string()]);

        let cloned_auto = store.clone_agent("architect", None).unwrap();
        assert_eq!(cloned_auto.name, "architect 복사본");
        assert_ne!(cloned_auto.token, created.token);
        assert_eq!(cloned_auto.role, "Lead");
        assert_eq!(cloned_auto.color, "#e11d48");
        assert_eq!(cloned_auto.scope, "workspace");
        assert!(!cloned_auto.is_active);
        assert!(cloned_auto.has_avatar);
        let (_, cloned_avatar_bytes) = store.get_agent_avatar(&cloned_auto.name).unwrap();
        assert_eq!(cloned_avatar_bytes, b"arch-png");
        assert_eq!(cloned_auto.channels, vec!["#core".to_string()]);
        assert_eq!(cloned_auto.inactive_channels, vec!["#core".to_string()]);

        let cloned_second = store.clone_agent("architect", None).unwrap();
        assert_eq!(cloned_second.name, "architect 복사본 2");

        store.create_agent("isolated", "Worker").unwrap();
        store.create_channel("#side", "Side").unwrap();
        store.assign_agent_channel("#side", "isolated").unwrap();

        let workspace_peers = store.list_channel_peers("architect").unwrap();
        assert!(workspace_peers.iter().any(|peer| peer.name == "isolated"));
        let shared_peers = store.list_channel_peers("isolated").unwrap();
        assert!(shared_peers.is_empty());
    }

    #[test]
    fn test_stage2_user_profile_and_channel_avatar_metadata() {
        let store = Store::open_memory().unwrap();
        let updated_profile = store
            .set_user_profile(Some("Engineering Lead"), Some("Commander account"))
            .unwrap();
        assert_eq!(updated_profile.name, "human");
        assert_eq!(updated_profile.title, "Engineering Lead");
        assert_eq!(updated_profile.description, "Commander account");
        assert!(!updated_profile.has_avatar);

        let with_user_avatar = store.save_user_avatar("image/webp", b"user-webp").unwrap();
        assert!(with_user_avatar.has_avatar);
        let (user_mime, user_bytes) = store.get_user_avatar().unwrap();
        assert_eq!(user_mime, "image/webp");
        assert_eq!(user_bytes, b"user-webp");

        let cleared_user_avatar = store.delete_user_avatar().unwrap();
        assert!(!cleared_user_avatar.has_avatar);
        assert!(store.get_user_avatar().is_err());

        let created_channel = store
            .create_channel_with_options(
                "#design",
                "UI/UX room",
                Some("#2563eb"),
                Some("v0.3.5 Design"),
                Some("Keep high contrast"),
            )
            .unwrap();
        assert_eq!(created_channel.color, "#2563eb");
        assert_eq!(created_channel.topic, "v0.3.5 Design");
        assert_eq!(created_channel.memo, "Keep high contrast");
        assert!(!created_channel.has_avatar);

        let with_channel_avatar = store
            .save_channel_avatar("#design", "image/png", b"chan-png")
            .unwrap();
        assert!(with_channel_avatar.has_avatar);
        let (channel_mime, channel_bytes) = store.get_channel_avatar("#design").unwrap();
        assert_eq!(channel_mime, "image/png");
        assert_eq!(channel_bytes, b"chan-png");

        let cleared_channel_avatar = store.delete_channel_avatar("#design").unwrap();
        assert!(!cleared_channel_avatar.has_avatar);
        assert!(store.get_channel_avatar("#design").is_err());
    }

    #[test]
    fn test_stage2_reply_to_cross_scope_dm_and_wire_tags() {
        let store = Store::open_memory().unwrap();
        store.create_agent("lead", "Lead").unwrap();
        store
            .update_agent_full(
                "lead",
                AgentUpdateFields {
                    scope: Some("workspace"),
                    ..AgentUpdateFields::default()
                },
            )
            .unwrap();
        store.create_agent("specialist", "Specialist").unwrap();

        let directive = store
            .insert_message("lead", "specialist", "Please review module X")
            .unwrap();
        assert_eq!(directive.target, "specialist");

        // specialist is shared-scope without shared channels, so un-replied DM to lead fails,
        // while reply_to directive succeeds.
        let blocked_dm = store.insert_message("specialist", "lead", "Unsolicited DM");
        assert!(matches!(blocked_dm, Err(StoreError::Forbidden(_))));

        let reply_options = MessageSendOptions {
            reply_to: Some(directive.id),
            no_reply: true,
            ..MessageSendOptions::default()
        };
        let reply_record = store
            .insert_message_with_options("specialist", "", "Reviewed module X", &reply_options)
            .unwrap();
        assert_eq!(reply_record.target, "lead");
        assert_eq!(reply_record.reply_to, Some(directive.id));
        assert!(reply_record.no_reply);
        let preview = reply_record.reply_preview.as_ref().unwrap();
        assert_eq!(preview.sender, "lead");
        assert_eq!(preview.payload_excerpt, "Please review module X");

        store.create_channel("#ops", "Ops").unwrap();
        let targeted_calls = vec!["specialist".to_string()];
        let channel_options = MessageSendOptions {
            call_targets: &targeted_calls,
            ..MessageSendOptions::default()
        };
        let channel_message = store
            .insert_message_with_options("lead", "#ops", "Check alert", &channel_options)
            .unwrap();
        let all_options = MessageSendOptions {
            call_all: true,
            no_reply: true,
            ..MessageSendOptions::default()
        };
        let all_message = store
            .insert_message_with_options("lead", "#ops", "Read-only FYI", &all_options)
            .unwrap();

        let wire = format_wire_lines_with_prompts(
            &[reply_record, channel_message, all_message],
            &HashMap::new(),
        );
        assert!(wire.contains("[NO-REPLY] Messages tagged [no-reply]"));
        assert!(wire.contains(&format!("[reply:#{}]", directive.id)));
        assert!(wire.contains("[call:specialist]"));
        assert!(wire.contains("[call:all]"));
        assert!(wire.contains("[no-reply]"));
    }

    #[test]
    fn test_v036_multi_workspace_isolation_same_names_and_delete_guard() {
        let store = Store::open_memory().unwrap();
        let initial_list = store.list_workspaces().unwrap();
        assert_eq!(initial_list.len(), 1);
        let ws1 = initial_list[0].clone();

        // Cannot delete the last remaining workspace.
        assert!(store.delete_workspace(&ws1.id).is_err());

        let ws2 = store
            .create_workspace("Second Studio", "Game 2", Some("#3b82f6"))
            .unwrap();
        assert_eq!(ws2.name, "Second Studio");
        assert_eq!(ws2.color, "#3b82f6");

        // Same agent name and same channel name are isolated across workspaces.
        let a1 = store
            .create_agent_in_workspace(&ws1.id, "planner", "Lead", None, None, None, None, None, None, None, None, None, None)
            .unwrap();
        let a2 = store
            .create_agent_in_workspace(&ws2.id, "planner", "Lead 2", None, None, None, None, None, None, None, None, None, None)
            .unwrap();
        assert_ne!(a1.id, a2.id);
        assert_ne!(a1.token, a2.token);
        assert_eq!(a1.workspace_id, ws1.id);
        assert_eq!(a2.workspace_id, ws2.id);

        store
            .create_channel_in_workspace(&ws1.id, "#ops", "WS1 Ops", None, None, None)
            .unwrap();
        store
            .create_channel_in_workspace(&ws2.id, "#ops", "WS2 Ops", None, None, None)
            .unwrap();
        store.assign_agent_channel_in_workspace(&ws1.id, "#ops", "planner").unwrap();
        store.assign_agent_channel_in_workspace(&ws2.id, "#ops", "planner").unwrap();

        let uploaded = store
            .create_file_in_workspace(&ws2.id, "human", "#ops", "note.txt", Some("text/plain"), b"hello ws2")
            .unwrap();
        let file_ids = vec![uploaded.id.clone()];
        let opts2 = MessageSendOptions {
            file_ids: &file_ids,
            ..MessageSendOptions::default()
        };
        store
            .insert_message_in_workspace(&ws2.id, "human", "#ops", "ws2 only message", &opts2)
            .unwrap();
        store
            .insert_message_in_workspace(&ws1.id, "human", "#ops", "ws1 only message", &MessageSendOptions::default())
            .unwrap();

        let ws1_msgs = store.list_all_messages_in_workspace(&ws1.id, 100).unwrap();
        assert!(ws1_msgs.iter().any(|m| m.payload == "ws1 only message"));
        assert!(!ws1_msgs.iter().any(|m| m.payload == "ws2 only message"));

        let ws2_files = store.list_files_in_workspace(&ws2.id, None).unwrap();
        assert_eq!(ws2_files.len(), 1);
        assert!(store.list_files_in_workspace(&ws1.id, None).unwrap().is_empty());

        // Workspace avatar roundtrip & reorder.
        let ws2_with_avatar = store
            .save_workspace_avatar(&ws2.id, "image/png", b"\x89PNG\r\n\x1a\n")
            .unwrap();
        assert!(ws2_with_avatar.has_avatar);
        let (mime, bytes) = store.get_workspace_avatar(&ws2.id).unwrap();
        assert_eq!(mime, "image/png");
        assert_eq!(bytes, b"\x89PNG\r\n\x1a\n");

        let reordered = store.reorder_workspaces(&[ws2.id.clone(), ws1.id.clone()]).unwrap();
        assert_eq!(reordered[0].id, ws2.id);
        assert_eq!(reordered[1].id, ws1.id);

        // Deleting ws2 removes its data cleanly and preserves ws1.
        store.delete_workspace(&ws2.id).unwrap();
        assert_eq!(store.list_workspaces().unwrap().len(), 1);
        assert_eq!(store.list_agents_in_workspace(&ws1.id).unwrap().len(), 1);
    }

    #[test]
    fn test_v036_inline_message_directives_parser_and_send() {
        let store = Store::open_memory().unwrap();
        let ws_id = store.default_workspace_id().unwrap();
        store.create_agent("기획자 에이전트", "Design").unwrap();
        store.create_agent("개발자", "Dev").unwrap();
        store.create_channel("#room", "Work").unwrap();
        store.assign_agent_channel("#room", "기획자 에이전트").unwrap();
        store.assign_agent_channel("#room", "개발자").unwrap();

        let base = store.insert_message("human", "#room", "원글입니다").unwrap();

        // Parser ignores email-like @all.com and matches Korean multi-word member names cleanly.
        let members = vec!["기획자 에이전트".to_string(), "개발자".to_string()];
        let (cleaned, parsed) = parse_inline_message_directives(
            &format!(">#{} @기획자 에이전트 mail@all.com 확인 부탁 [no-reply]", base.id),
            &members,
            &MessageSendOptions::default(),
        );
        assert_eq!(parsed.reply_to, Some(base.id));
        assert!(parsed.no_reply);
        assert!(!parsed.call_all);
        assert_eq!(parsed.call_targets, vec!["기획자 에이전트".to_string()]);
        assert_eq!(cleaned, "@기획자 에이전트 mail@all.com 확인 부탁");

        // Send using inline syntax even with empty target (auto-routed via >#<id>) and @전체.
        let sent = store
            .insert_message_in_workspace(
                &ws_id,
                "개발자",
                "",
                &format!(">#{} @전체 확인 완료", base.id),
                &MessageSendOptions::default(),
            )
            .unwrap();
        assert_eq!(sent.target, "#room");
        assert_eq!(sent.reply_to, Some(base.id));
        assert!(sent.call_all);
        assert_eq!(sent.payload, "@전체 확인 완료");
    }

    #[test]
    fn test_v036_record_agent_client_version_persists() {
        let store = Store::open_memory().unwrap();
        let agent = store.create_agent("ver_agent", "QA").unwrap();
        assert_eq!(agent.client_version, "");
        store.record_agent_client_version(&agent.id, "0.3.6").unwrap();
        let reloaded = store.get_agent_by_name("ver_agent").unwrap();
        assert_eq!(reloaded.client_version, "0.3.6");
    }

    #[test]
    fn test_v037_accepts_v036_gen7_schema_without_remigration() {
        let data_dir = format!(
            "{}/legion_v037_compat_{}",
            std::env::temp_dir().to_string_lossy(),
            std::process::id()
        );
        let _ = fs::remove_dir_all(&data_dir);
        {
            let store = Store::open_encrypted(&data_dir, None).unwrap();
            store.create_agent("compat_agent", "QA").unwrap();
            let conn = store.connection.lock().unwrap();
            conn.execute(
                "INSERT OR REPLACE INTO settings (key, value) VALUES ('schema_version', '0.3.6')",
                [],
            )
            .unwrap();
            if let Some(persistence) = &store.persistence {
                save_locked(&conn, persistence).unwrap();
            }
        }

        let reopened = Store::open_encrypted(&data_dir, None).unwrap();
        assert_eq!(reopened.get_agent_by_name("compat_agent").unwrap().role, "QA");
        let stamped: String = reopened
            .connection
            .lock()
            .unwrap()
            .query_row(
                "SELECT value FROM settings WHERE key = 'schema_version'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(stamped, CURRENT_SCHEMA_VERSION);
        drop(reopened);
        let _ = fs::remove_dir_all(&data_dir);
    }

    #[test]
    fn test_list_channel_messages_tail_and_batch_reply_preview_across_segments() {
        let unique_suffix = Uuid::new_v4().to_string();
        let data_dir = std::env::temp_dir().join(format!("legion_tail_reply_{}", unique_suffix));
        let data_string = data_dir.to_string_lossy().to_string();

        let store = Store::open_encrypted_with_segment_bytes(&data_string, None, 320).unwrap();
        store.create_channel("#fast", "Fast channel").unwrap();
        store.create_agent("worker_a", "Dev").unwrap();
        store.assign_agent_channel("#fast", "worker_a").unwrap();

        let root_old = store
            .insert_message("human", "#fast", "root message in oldest segment")
            .unwrap();
        let mut recent_parent_id = root_old.id;
        for index in 1..=26 {
            let reply_target = if index == 25 {
                Some(root_old.id)
            }
            else if index == 26 {
                Some(recent_parent_id)
            }
            else {
                None
            };
            let inserted = store
                .insert_message_with_options(
                    "worker_a",
                    "#fast",
                    &format!("payload item {}", index),
                    &MessageSendOptions {
                        reply_to: reply_target,
                        ..MessageSendOptions::default()
                    },
                )
                .unwrap();
            if index == 22 {
                recent_parent_id = inserted.id;
            }
        }

        store
            .insert_message("worker_a", "#fast", "@human ping in inbox")
            .unwrap();
        let default_ws = store.default_workspace_id().unwrap();
        assert_eq!(
            store.count_user_inbox_unread_in_workspace(&default_ws).unwrap(),
            1
        );

        let loaded = store
            .list_channel_messages_in_workspace(&default_ws, "#fast", 10)
            .unwrap();
        assert_eq!(loaded.len(), 10);
        let reply_old = loaded
            .iter()
            .find(|item| item.payload == "payload item 25")
            .unwrap();
        assert_eq!(
            reply_old.reply_preview.as_ref().unwrap().payload_excerpt,
            "root message in oldest segment"
        );
        let reply_in_batch = loaded
            .iter()
            .find(|item| item.payload == "payload item 26")
            .unwrap();
        assert_eq!(
            reply_in_batch.reply_preview.as_ref().unwrap().payload_excerpt,
            "payload item 22"
        );

        let all_tail = store
            .list_all_messages_in_workspace(&default_ws, 5)
            .unwrap();
        assert_eq!(all_tail.len(), 5);
        assert_eq!(all_tail.last().unwrap().payload, "@human ping in inbox");

        drop(store);
        let _ = fs::remove_dir_all(&data_dir);
    }

    #[test]
    fn test_chunked_encrypted_file_roundtrip_stream_and_legacy_compat() {
        let data_dir = std::env::temp_dir().join(format!("legion_chunked_{}", Uuid::new_v4()));
        let store = Store::open_encrypted(data_dir.to_str().unwrap(), None).unwrap();
        let default_ws = store.default_workspace_id().unwrap();
        store.create_agent("builder", "Dev").unwrap();

        let legacy = store
            .create_file_in_workspace(
                &default_ws,
                "builder",
                "#general",
                "small.txt",
                Some("text/plain"),
                b"legacy-hello",
            )
            .unwrap();
        let (_, legacy_bytes) = store.get_file_with_bytes(&legacy.id).unwrap();
        assert_eq!(legacy_bytes, b"legacy-hello");

        let chunk_one = vec![0x41u8; 4096];
        let chunk_two = vec![0x5Au8; 1500];
        let expected_size = (chunk_one.len() + chunk_two.len()) as u64;
        let init = store
            .begin_chunked_upload_in_workspace(
                &default_ws,
                "builder",
                "#general",
                "game-build.zip",
                Some("application/zip"),
                Some(expected_size),
            )
            .unwrap();

        let out_of_order =
            store.append_chunked_upload_part(&init.upload_id, &default_ws, "builder", 1, &chunk_one);
        assert!(out_of_order.is_err());

        let part0 = store
            .append_chunked_upload_part(&init.upload_id, &default_ws, "builder", 0, &chunk_one)
            .unwrap();
        assert_eq!(part0.received_bytes, chunk_one.len() as u64);

        let part1 = store
            .append_chunked_upload_part(&init.upload_id, &default_ws, "builder", 1, &chunk_two)
            .unwrap();
        assert_eq!(part1.received_bytes, expected_size);

        let saved_info = store
            .finish_chunked_upload(&init.upload_id, &default_ws, "builder")
            .unwrap();
        assert_eq!(saved_info.size_bytes, expected_size as i64);
        assert_eq!(saved_info.name, "game-build.zip");

        let mut expected_combined = Vec::new();
        expected_combined.extend_from_slice(&chunk_one);
        expected_combined.extend_from_slice(&chunk_two);

        let (_, full_bytes) = store.get_file_with_bytes(&saved_info.id).unwrap();
        assert_eq!(full_bytes, expected_combined);

        let (_, mut reader) = store.open_file_stream(&saved_info.id).unwrap();
        let mut streamed_bytes = Vec::new();
        while let Some(part) = reader.read_next_chunk().unwrap() {
            streamed_bytes.extend_from_slice(&part);
        }
        assert_eq!(streamed_bytes, expected_combined);

        let aborted = store
            .begin_chunked_upload_in_workspace(
                &default_ws,
                "builder",
                "#general",
                "aborted.zip",
                None,
                None,
            )
            .unwrap();
        store
            .append_chunked_upload_part(&aborted.upload_id, &default_ws, "builder", 0, b"partial")
            .unwrap();
        store
            .abort_chunked_upload(&aborted.upload_id, &default_ws, "builder")
            .unwrap();
        assert!(!data_dir
            .join("files")
            .join("uploads")
            .join(format!("{}.part", aborted.upload_id))
            .exists());

        drop(store);
        let _ = fs::remove_dir_all(&data_dir);
    }

    #[test]
    fn test_channel_is_active_flag_persists_without_schema_bump() {
        let store = Store::open_memory().unwrap();
        let created = store.create_channel("#archive", "Old room").unwrap();
        assert!(created.is_active);

        let updated_inactive = store
            .update_channel_full(
                "#archive",
                ChannelUpdateFields {
                    is_active: Some(false),
                    ..ChannelUpdateFields::default()
                },
            )
            .unwrap();
        assert!(!updated_inactive.is_active);
        let listed = store.list_channels().unwrap();
        assert!(!listed.iter().find(|channel| channel.name == "#archive").unwrap().is_active);

        let updated_active = store
            .update_channel_full(
                "#archive",
                ChannelUpdateFields {
                    is_active: Some(true),
                    ..ChannelUpdateFields::default()
                },
            )
            .unwrap();
        assert!(updated_active.is_active);
    }

    #[test]
    fn test_user_message_search_by_id_and_full_history_keyword() {
        let store = Store::open_memory().unwrap();
        let default_ws = store.default_workspace_id().unwrap();
        let second_ws = store.create_workspace("Second WS", "", None).unwrap();
        store.create_channel("#general", "General room").unwrap();
        store.create_channel("#other", "Second room").unwrap();
        store
            .create_channel_in_workspace(&second_ws.id, "#ws2-room", "Room 2", None, None, None)
            .unwrap();
        let alpha_agent = store.create_agent("alpha", "coder").unwrap();
        store.assign_agent_channel("#general", &alpha_agent.name).unwrap();
        store.assign_agent_channel("#other", &alpha_agent.name).unwrap();

        let oldest_general = store
            .insert_message_in_workspace(
                &default_ws,
                "user",
                "#general",
                "오래된 하이 메시지",
                &MessageSendOptions::default(),
            )
            .unwrap();
        for index in 0..210 {
            let filler_payload = format!("filler message {}", index);
            store
                .insert_message_in_workspace(
                    &default_ws,
                    "user",
                    "#general",
                    &filler_payload,
                    &MessageSendOptions::default(),
                )
                .unwrap();
        }
        let other_channel_msg = store
            .insert_message_in_workspace(
                &default_ws,
                "user",
                "#other",
                "cross room target note",
                &MessageSendOptions::default(),
            )
            .unwrap();
        let second_ws_msg = store
            .insert_message_in_workspace(
                &second_ws.id,
                "user",
                "#ws2-room",
                "하이 from second workspace",
                &MessageSendOptions::default(),
            )
            .unwrap();
        let tenth_or_later = store
            .insert_message_in_workspace(
                &default_ws,
                &alpha_agent.name,
                "#general",
                "tenth check",
                &MessageSendOptions::default(),
            )
            .unwrap();

        let found_all = store
            .search_user_messages_in_workspace(&default_ws, UserMessageSearchScope::All, "하이", 200)
            .unwrap();
        assert_eq!(found_all.len(), 1);
        assert_eq!(found_all[0].id, oldest_general.id);

        let found_channel = store
            .search_user_messages_in_workspace(
                &default_ws,
                UserMessageSearchScope::Channel("#general"),
                "하이",
                200,
            )
            .unwrap();
        assert_eq!(found_channel.len(), 1);
        assert_eq!(found_channel[0].id, oldest_general.id);

        let lookup_by_id = store
            .get_message_by_id_in_workspace(&default_ws, oldest_general.id)
            .unwrap();
        assert_eq!(lookup_by_id.as_ref().map(|msg| msg.id), Some(oldest_general.id));

        let cross_channel_by_hash = store
            .search_user_messages_in_workspace(
                &default_ws,
                UserMessageSearchScope::Channel("#general"),
                &format!("#{}", other_channel_msg.id),
                200,
            )
            .unwrap();
        assert_eq!(cross_channel_by_hash.len(), 1);
        assert_eq!(cross_channel_by_hash[0].id, other_channel_msg.id);

        let isolated_lookup = store
            .get_message_by_id_in_workspace(&default_ws, second_ws_msg.id)
            .unwrap();
        assert!(isolated_lookup.is_none());

        let exact_history = store
            .search_history_in_workspace(
                &default_ws,
                "alpha",
                &HistoryQuery {
                    query: Some(format!("#{}", oldest_general.id)),
                    limit: Some(20),
                    ..HistoryQuery::default()
                },
            )
            .unwrap();
        assert_eq!(exact_history.len(), 1);
        assert_eq!(exact_history[0].id, oldest_general.id);

        let exact_history_prefix = store
            .search_history_in_workspace(
                &default_ws,
                "alpha",
                &HistoryQuery {
                    query: Some(format!("id:{}", tenth_or_later.id)),
                    limit: Some(20),
                    ..HistoryQuery::default()
                },
            )
            .unwrap();
        assert_eq!(exact_history_prefix.len(), 1);
        assert_eq!(exact_history_prefix[0].id, tenth_or_later.id);
    }

    #[test]
    fn test_numeric_only_channel_name_rejected_on_create_and_rename() {
        let store = Store::open_memory().unwrap();
        let err_bare = store.create_channel("123", "bad").unwrap_err();
        assert!(matches!(err_bare, StoreError::Validation(_)));
        let err_hashed = store.create_channel("#456", "bad").unwrap_err();
        assert!(matches!(err_hashed, StoreError::Validation(_)));

        let team_one = store.create_channel("#1팀", "ok").unwrap();
        assert_eq!(team_one.name, "#1팀");
        let year_notice = store.create_channel("2026공지", "ok").unwrap();
        assert_eq!(year_notice.name, "#2026공지");

        let rename_err = store
            .update_channel_full(
                "#1팀",
                ChannelUpdateFields {
                    new_name: Some("#999"),
                    ..ChannelUpdateFields::default()
                },
            )
            .unwrap_err();
        assert!(matches!(rename_err, StoreError::Validation(_)));
    }

    #[test]
    fn test_plugin_enabled_settings_roundtrip_and_validation() {
        let store = Store::open_memory().unwrap();
        assert!(store.get_plugin_enabled_map().unwrap().is_empty());

        store.set_plugin_enabled("hello-plugin", false).unwrap();
        let map_after_disable = store.get_plugin_enabled_map().unwrap();
        assert_eq!(map_after_disable.get("hello-plugin"), Some(&false));

        store.set_plugin_enabled("hello-plugin", true).unwrap();
        let map_after_enable = store.get_plugin_enabled_map().unwrap();
        assert_eq!(map_after_enable.get("hello-plugin"), Some(&true));

        assert!(matches!(
            store.set_plugin_enabled("../escape", false),
            Err(StoreError::Validation(_))
        ));
        assert!(matches!(
            store.set_plugin_enabled("", true),
            Err(StoreError::Validation(_))
        ));
    }

    #[test]
    fn test_list_messages_around_id_in_workspace_returns_centered_window() {
        let store = Store::open_memory().unwrap();
        let default_ws = store.default_workspace_id().unwrap();
        store.create_channel("#general", "General room").unwrap();

        let mut inserted_ids: Vec<i64> = Vec::new();
        for index in 0..250 {
            let payload = format!("history entry {}", index);
            let record = store
                .insert_message_in_workspace(
                    &default_ws,
                    "user",
                    "#general",
                    &payload,
                    &MessageSendOptions::default(),
                )
                .unwrap();
            inserted_ids.push(record.id);
        }

        let target_id = inserted_ids[9];
        let window = store
            .list_messages_around_id_in_workspace(
                &default_ws,
                UserMessageSearchScope::Channel("#general"),
                target_id,
                40,
            )
            .unwrap();
        assert_eq!(window.len(), 40);
        assert!(window.iter().any(|message| message.id == target_id));
        assert_eq!(window.first().map(|message| message.id), Some(inserted_ids[0]));

        let middle_id = inserted_ids[120];
        let middle_window = store
            .list_messages_around_id_in_workspace(
                &default_ws,
                UserMessageSearchScope::Channel("#general"),
                middle_id,
                40,
            )
            .unwrap();
        assert_eq!(middle_window.len(), 40);
        assert!(middle_window.iter().any(|message| message.id == middle_id));
        assert_eq!(middle_window.first().map(|message| message.id), Some(inserted_ids[100]));
    }

    #[test]
    fn test_parse_exact_message_id_query_multibyte_utf8_no_panic() {
        assert_eq!(parse_exact_message_id_query("1번"), None);
        assert_eq!(parse_exact_message_id_query("@제미나이"), None);
        assert_eq!(parse_exact_message_id_query("[공지]"), None);
        assert_eq!(parse_exact_message_id_query("a가"), None);
        assert_eq!(parse_exact_message_id_query("AI에이전트"), None);
        assert_eq!(parse_exact_message_id_query("가나다"), None);
        assert_eq!(parse_exact_message_id_query("#42"), Some(42));
        assert_eq!(parse_exact_message_id_query("id:42"), Some(42));
        assert_eq!(parse_exact_message_id_query("ID: 42"), Some(42));
    }

    #[test]
    fn test_search_multibyte_utf8_query_does_not_poison_store() {
        let store = Store::open_memory().unwrap();
        let default_workspace_id = store.default_workspace_id().unwrap();
        store.create_channel("#general", "General room").unwrap();
        store
            .insert_message_in_workspace(
                &default_workspace_id,
                "user",
                "#general",
                "테스트 메시지 @제미나이 1번",
                &MessageSendOptions::default(),
            )
            .unwrap();

        let gemini_search_result = store.search_user_messages_in_workspace(
            &default_workspace_id,
            UserMessageSearchScope::All,
            "@제미나이",
            20,
        );
        assert!(gemini_search_result.is_ok());
        assert_eq!(gemini_search_result.unwrap().len(), 1);

        let number_search_result = store.search_user_messages_in_workspace(
            &default_workspace_id,
            UserMessageSearchScope::All,
            "1번",
            20,
        );
        assert!(number_search_result.is_ok());
        assert_eq!(number_search_result.unwrap().len(), 1);

        assert!(store.get_legion_info().is_ok());
    }

    #[test]
    fn test_poisoned_connection_mutex_recovers() {
        let store = Store::open_memory().unwrap();
        let panic_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _connection_guard = store.connection.lock().unwrap();
            panic!("simulated panic while holding connection lock");
        }));
        assert!(panic_result.is_err());
        assert!(store.get_legion_info().is_ok());
    }

    #[test]
    fn test_unread_index_across_rolled_disk_segments_and_korean_mentions() {
        let unique_suffix = Uuid::new_v4().to_string();
        let data_directory = std::env::temp_dir().join(format!("legion_idx_{}", unique_suffix));
        let data_directory_text = data_directory.to_string_lossy().to_string();

        {
            let store = Store::open_encrypted_with_segment_bytes(&data_directory_text, None, 512).unwrap();
            store.set_user_name("뚝백이").unwrap();
            store.create_channel("#room", "Index test").unwrap();
            store.create_agent("alpha", "Worker").unwrap();
            store.assign_agent_channel("#room", "alpha").unwrap();

            for message_number in 1..=26 {
                let message_text = format!("rolled segment payload message number {}", message_number);
                store.insert_message("뚝백이", "#room", &message_text).unwrap();
            }
            store.insert_message("alpha", "#room", "@뚝백이 확인 부탁합니다").unwrap();
            store.insert_message("alpha", "#room", "이메일은 test@human.com 입니다").unwrap();
            store.insert_message("alpha", "#room", "전원 참고 @human 내용입니다").unwrap();
            store.insert_message("alpha", "#room", "일반 에이전트 보고").unwrap();
            store.insert_message("alpha", "뚝백이", "DM 테스트 1").unwrap();
            store.insert_message("alpha", "뚝백이", "DM 테스트 2").unwrap();
        }

        let reopened_store = Store::open_encrypted_with_segment_bytes(&data_directory_text, None, 512).unwrap();
        let default_workspace_id = reopened_store.default_workspace_id().unwrap();
        let agents = reopened_store.list_agents_in_workspace(&default_workspace_id).unwrap();
        assert_eq!(agents.len(), 1);
        let alpha_agent = &agents[0];
        let channel_unread = alpha_agent.channel_unread.get("#room").copied().unwrap_or(-1);
        assert_eq!(channel_unread, 26);
        assert_eq!(alpha_agent.user_dm_unread, 2);

        let inbox_unread = reopened_store
            .count_user_inbox_unread_in_workspace(&default_workspace_id)
            .unwrap();
        assert_eq!(inbox_unread, 4);

        let _ = fs::remove_dir_all(&data_directory);
    }
}
