use crate::segment::{SegmentStore, StoredMessage, DEFAULT_SEGMENT_MAX_BYTES};
use aes_gcm::aead::{Aead, AeadCore, KeyInit, OsRng};
use aes_gcm::{Aes256Gcm, Key, Nonce};
use chrono::{DateTime, Local, NaiveDate, NaiveDateTime, TimeZone, Utc};
use rusqlite::ffi;
use rusqlite::serialize::OwnedData;
use rusqlite::{params, Connection, DatabaseName};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::ptr::NonNull;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

const DB_MAGIC: &[u8; 6] = b"LGNDB1";
const ATTACHMENT_MAGIC: &[u8; 6] = b"LGNAT1";
const NONCE_LEN: usize = 12;
pub const MAX_ATTACHMENT_BYTES: usize = 25 * 1024 * 1024;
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionInfo {
    pub id: String,
    #[serde(default)]
    pub uid: String,
    pub api_key: String,
    pub role: String,
    pub rooms: Vec<String>,
    pub last_read_id: i64,
    pub last_seen: String,
    #[serde(default)]
    pub wake_url: String,
    #[serde(default)]
    pub auto_wake: bool,
    #[serde(default)]
    pub room_unread: HashMap<String, i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AttachmentInfo {
    pub id: String,
    pub message_id: Option<i64>,
    pub room: String,
    pub sender: String,
    pub filename: String,
    pub mime_type: String,
    pub size_bytes: i64,
    pub created_at: String,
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoomInfo {
    #[serde(default)]
    pub id: String,
    pub name: String,
    pub description: String,
    pub members: Vec<String>,
    #[serde(default)]
    pub auto_wake: bool,
    #[serde(default)]
    pub system_prompt: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MessageRecord {
    pub id: i64,
    pub sender: String,
    pub target: String,
    pub payload: String,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<AttachmentInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WakeConfig {
    pub webhook_url: String,
    pub webhook_token: String,
}

#[derive(Clone)]
struct PersistenceConfig {
    db_path: PathBuf,
    files_dir: PathBuf,
    key: [u8; 32],
}

#[derive(Clone)]
pub struct Store {
    connection: Arc<Mutex<Connection>>,
    segments: Arc<SegmentStore>,
    persistence: Option<PersistenceConfig>,
    memory_attachments: Arc<Mutex<HashMap<String, Vec<u8>>>>,
}

impl Store {
    #[cfg(test)]
    pub fn open_memory() -> StoreResult<Self> {
        let connection = Connection::open_in_memory()?;
        connection.execute_batch("PRAGMA foreign_keys = ON;")?;
        Self::ensure_schema(&connection)?;
        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
            segments: Arc::new(SegmentStore::open_memory()),
            persistence: None,
            memory_attachments: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    pub fn open_encrypted(data_dir: &str, key_path: Option<&str>) -> StoreResult<Self> {
        Self::open_encrypted_with_segment_bytes(data_dir, key_path, DEFAULT_SEGMENT_MAX_BYTES)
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
        let channels_dir = data_path.join("channels");

        let key = load_or_create_key(&key_file_path)?;
        let persistence = PersistenceConfig {
            db_path: db_file_path.clone(),
            files_dir,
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
            Self::ensure_schema(&connection)?;
        }
        else {
            connection.execute_batch("PRAGMA foreign_keys = ON;")?;
            Self::ensure_schema(&connection)?;
            save_locked(&connection, &persistence)?;
        }

        // Open channel segment logs only after the index DB key is verified above.
        let segments = SegmentStore::open_disk(channels_dir, key, max_segment_bytes)?;

        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
            segments: Arc::new(segments),
            persistence: Some(persistence),
            memory_attachments: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    fn ensure_schema(connection: &Connection) -> rusqlite::Result<()> {
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS sessions (
                 id TEXT PRIMARY KEY,
                 uid TEXT UNIQUE NOT NULL,
                 api_key TEXT UNIQUE NOT NULL,
                 role TEXT NOT NULL DEFAULT '',
                 last_read_id INTEGER NOT NULL DEFAULT 0,
                 last_seen TEXT NOT NULL,
                 wake_url TEXT NOT NULL DEFAULT '',
                 auto_wake INTEGER NOT NULL DEFAULT 0
             );
             CREATE TABLE IF NOT EXISTS rooms (
                 name TEXT PRIMARY KEY,
                 id TEXT UNIQUE NOT NULL,
                 description TEXT NOT NULL DEFAULT '',
                 created_at TEXT NOT NULL,
                 auto_wake INTEGER NOT NULL DEFAULT 0,
                 system_prompt TEXT NOT NULL DEFAULT ''
             );
             CREATE TABLE IF NOT EXISTS room_members (
                 room_name TEXT NOT NULL,
                 session_id TEXT NOT NULL,
                 last_read_id INTEGER NOT NULL DEFAULT 0,
                 PRIMARY KEY (room_name, session_id),
                 FOREIGN KEY (room_name) REFERENCES rooms(name) ON DELETE CASCADE,
                 FOREIGN KEY (session_id) REFERENCES sessions(id) ON DELETE CASCADE
             );
             CREATE TABLE IF NOT EXISTS settings (
                 key TEXT PRIMARY KEY,
                 value TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS attachments (
                 id TEXT PRIMARY KEY,
                 message_id INTEGER,
                 room TEXT NOT NULL,
                 sender TEXT NOT NULL,
                 filename TEXT NOT NULL,
                 mime_type TEXT NOT NULL,
                 size_bytes INTEGER NOT NULL,
                 created_at TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS idx_attachments_message_id ON attachments(message_id);
             CREATE INDEX IF NOT EXISTS idx_attachments_room ON attachments(room);",
        )?;
        Ok(())
    }

    fn persist_locked(&self, connection: &Connection) -> StoreResult<()> {
        if let Some(persistence) = &self.persistence {
            save_locked(connection, persistence)?;
        }
        Ok(())
    }

    pub fn create_session(&self, raw_id: &str, role: &str) -> StoreResult<SessionInfo> {
        let trimmed_id = raw_id.trim();
        if trimmed_id.is_empty() {
            return Err(StoreError::Validation(
                "session id cannot be empty".to_string(),
            ));
        }
        if trimmed_id.eq_ignore_ascii_case(SYSTEM_SENDER) {
            return Err(StoreError::Validation(
                "session id 'system' is reserved".to_string(),
            ));
        }

        let connection = self.connection.lock().unwrap();
        let now = Utc::now().to_rfc3339();
        let agent_uid = generate_agent_uid();
        let api_key = generate_api_key();

        connection.execute(
            "INSERT INTO sessions (id, uid, api_key, role, last_read_id, last_seen)
             VALUES (?1, ?2, ?3, ?4, 0, ?5)
             ON CONFLICT(id) DO UPDATE SET role = excluded.role, last_seen = excluded.last_seen",
            params![trimmed_id, agent_uid, api_key, role.trim(), now],
        )?;
        self.persist_locked(&connection)?;

        self.get_session_locked(&connection, trimmed_id)
    }

    #[cfg(test)]
    pub fn update_session(
        &self,
        current_id: &str,
        new_raw_id: &str,
        new_role: &str,
    ) -> StoreResult<SessionInfo> {
        self.update_session_with_wake(current_id, new_raw_id, new_role, None, None)
    }

    pub fn update_session_with_wake(
        &self,
        current_id: &str,
        new_raw_id: &str,
        new_role: &str,
        new_wake_url: Option<&str>,
        new_auto_wake: Option<bool>,
    ) -> StoreResult<SessionInfo> {
        let trimmed_current_id = current_id.trim();
        let trimmed_new_id = new_raw_id.trim();
        let trimmed_role = new_role.trim();
        if trimmed_new_id.is_empty() {
            return Err(StoreError::Validation(
                "session id cannot be empty".to_string(),
            ));
        }
        if trimmed_new_id.eq_ignore_ascii_case(SYSTEM_SENDER) {
            return Err(StoreError::Validation(
                "session id 'system' is reserved".to_string(),
            ));
        }

        let mut connection = self.connection.lock().unwrap();
        let existing = match self.get_session_locked(&connection, trimmed_current_id) {
            Ok(session) => session,
            Err(StoreError::Sqlite(rusqlite::Error::QueryReturnedNoRows)) => {
                return Err(StoreError::NotFound("agent not found".to_string()));
            }
            Err(error) => {
                return Err(error);
            }
        };

        let resolved_wake_url = match new_wake_url {
            Some(url_value) => url_value.trim().to_string(),
            None => existing.wake_url.clone(),
        };
        let resolved_auto_wake = new_auto_wake.unwrap_or(existing.auto_wake);
        let auto_wake_int: i64 = if resolved_auto_wake {
            1
        }
        else {
            0
        };

        if trimmed_new_id == trimmed_current_id {
            let now = Utc::now().to_rfc3339();
            connection.execute(
                "UPDATE sessions SET role = ?1, last_seen = ?2, wake_url = ?3, auto_wake = ?4 WHERE id = ?5",
                params![trimmed_role, now, resolved_wake_url, auto_wake_int, trimmed_current_id],
            )?;
            self.persist_locked(&connection)?;
            return self.get_session_locked(&connection, trimmed_current_id);
        }

        let target_exists = connection
            .query_row(
                "SELECT 1 FROM sessions WHERE id = ?1",
                params![trimmed_new_id],
                |row| row.get::<_, i64>(0),
            )
            .is_ok();
        if target_exists {
            return Err(StoreError::Validation(
                "agent name already exists".to_string(),
            ));
        }

        let saved_room_cursors = self.session_room_cursors_locked(&connection, trimmed_current_id)?;
        let transaction = connection.transaction()?;
        transaction.execute(
            "DELETE FROM sessions WHERE id = ?1",
            params![trimmed_current_id],
        )?;
        transaction.execute(
            "INSERT INTO sessions (id, uid, api_key, role, last_read_id, last_seen, wake_url, auto_wake)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                trimmed_new_id,
                existing.uid,
                existing.api_key,
                trimmed_role,
                existing.last_read_id,
                existing.last_seen,
                resolved_wake_url,
                auto_wake_int
            ],
        )?;
        for (room_name, cursor_id) in &saved_room_cursors {
            transaction.execute(
                "INSERT OR IGNORE INTO room_members (room_name, session_id, last_read_id) VALUES (?1, ?2, ?3)",
                params![room_name, trimmed_new_id, cursor_id],
            )?;
        }
        transaction.execute(
            "UPDATE attachments SET sender = ?1 WHERE sender = ?2",
            params![trimmed_new_id, trimmed_current_id],
        )?;
        transaction.commit()?;
        self.persist_locked(&connection)?;

        self.get_session_locked(&connection, trimmed_new_id)
    }

    pub fn delete_session(&self, session_id: &str) -> StoreResult<()> {
        let connection = self.connection.lock().unwrap();
        connection.execute("DELETE FROM sessions WHERE id = ?1", params![session_id])?;
        self.persist_locked(&connection)?;
        Ok(())
    }

    pub fn resolve_by_key(&self, api_key: &str) -> StoreResult<Option<SessionInfo>> {
        let connection = self.connection.lock().unwrap();
        let found_id: Option<String> = connection
            .query_row(
                "SELECT id FROM sessions WHERE api_key = ?1",
                params![api_key],
                |row| row.get(0),
            )
            .ok();
        let Some(session_id) = found_id else {
            return Ok(None);
        };
        let now = Utc::now().to_rfc3339();
        let _ = connection.execute(
            "UPDATE sessions SET last_seen = ?1 WHERE id = ?2",
            params![now, session_id],
        );
        let session = self.get_session_locked(&connection, &session_id)?;
        Ok(Some(session))
    }

    fn session_uid_locked(
        &self,
        connection: &Connection,
        session_id: &str,
    ) -> rusqlite::Result<Option<String>> {
        let found: Option<String> = connection
            .query_row(
                "SELECT uid FROM sessions WHERE id = ?1",
                params![session_id],
                |row| row.get(0),
            )
            .ok();
        Ok(found)
    }

    fn get_session_locked(
        &self,
        connection: &Connection,
        session_id: &str,
    ) -> StoreResult<SessionInfo> {
        let (resolved_id, uid, api_key, role, last_read_id, last_seen, wake_url, auto_wake_int): (
            String,
            String,
            String,
            String,
            i64,
            String,
            String,
            i64,
        ) = connection.query_row(
            "SELECT id, uid, api_key, role, last_read_id, last_seen, wake_url, auto_wake FROM sessions WHERE id = ?1",
            params![session_id],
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
                ))
            },
        )?;
        let rooms = self.session_rooms_locked(connection, &resolved_id)?;
        let room_unread = self.room_unread_map_locked(connection, &resolved_id, &uid)?;
        Ok(SessionInfo {
            id: resolved_id,
            uid,
            api_key,
            role,
            rooms,
            last_read_id,
            last_seen,
            wake_url,
            auto_wake: auto_wake_int != 0,
            room_unread,
        })
    }

    fn session_rooms_locked(
        &self,
        connection: &Connection,
        session_id: &str,
    ) -> rusqlite::Result<Vec<String>> {
        let mut statement = connection.prepare(
            "SELECT room_name FROM room_members WHERE session_id = ?1 ORDER BY room_name ASC",
        )?;
        let rows = statement.query_map(params![session_id], |row| row.get(0))?;
        rows.collect()
    }

    fn session_room_cursors_locked(
        &self,
        connection: &Connection,
        session_id: &str,
    ) -> rusqlite::Result<Vec<(String, i64)>> {
        let mut statement = connection.prepare(
            "SELECT room_name, last_read_id FROM room_members WHERE session_id = ?1 ORDER BY room_name ASC",
        )?;
        let rows = statement.query_map(params![session_id], |row| Ok((row.get(0)?, row.get(1)?)))?;
        rows.collect()
    }

    fn room_unread_map_locked(
        &self,
        connection: &Connection,
        session_id: &str,
        session_uid: &str,
    ) -> StoreResult<HashMap<String, i64>> {
        let cursors = self.session_room_cursors_locked(connection, session_id)?;
        let mut counts = HashMap::new();
        for (room_name, cursor_id) in cursors {
            let unread_count = if let Some((room_id, _)) = self.resolve_room_locked(connection, &room_name)? {
                let messages = self.segments.read_stream_after(&room_id, cursor_id, None)?;
                messages
                    .into_iter()
                    .filter(|message| !is_message_from_session(message, session_id, session_uid))
                    .count() as i64
            }
            else {
                0
            };
            counts.insert(room_name, unread_count);
        }
        Ok(counts)
    }

    pub fn list_sessions(&self) -> StoreResult<Vec<SessionInfo>> {
        let connection = self.connection.lock().unwrap();
        let mut statement = connection.prepare(
            "SELECT id, uid, api_key, role, last_read_id, last_seen, wake_url, auto_wake FROM sessions ORDER BY id ASC",
        )?;
        let rows = statement.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, String>(5)?,
                row.get::<_, String>(6)?,
                row.get::<_, i64>(7)?,
            ))
        })?;
        let mut sessions = Vec::new();
        for row_result in rows {
            let (id, uid, api_key, role, last_read_id, last_seen, wake_url, auto_wake_int) = row_result?;
            let rooms = self.session_rooms_locked(&connection, &id)?;
            let room_unread = self.room_unread_map_locked(&connection, &id, &uid)?;
            sessions.push(SessionInfo {
                id,
                uid,
                api_key,
                role,
                rooms,
                last_read_id,
                last_seen,
                wake_url,
                auto_wake: auto_wake_int != 0,
                room_unread,
            });
        }
        Ok(sessions)
    }

    fn resolve_room_locked(
        &self,
        connection: &Connection,
        id_or_name: &str,
    ) -> rusqlite::Result<Option<(String, String)>> {
        let trimmed = id_or_name.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }
        let by_id: Option<(String, String)> = connection
            .query_row(
                "SELECT id, name FROM rooms WHERE id = ?1",
                params![trimmed],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .ok();
        if by_id.is_some() {
            return Ok(by_id);
        }
        let Some(normalized) = normalize_room(trimmed) else {
            return Ok(None);
        };
        let by_name: Option<(String, String)> = connection
            .query_row(
                "SELECT id, name FROM rooms WHERE name = ?1",
                params![normalized],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .ok();
        Ok(by_name)
    }

    fn resolve_room_name_locked(
        &self,
        connection: &Connection,
        id_or_name: &str,
    ) -> rusqlite::Result<Option<String>> {
        Ok(self
            .resolve_room_locked(connection, id_or_name)?
            .map(|(_, room_name)| room_name))
    }

    pub fn create_room(&self, raw_name: &str, description: &str) -> StoreResult<RoomInfo> {
        let Some(name) = normalize_room(raw_name) else {
            return Err(StoreError::Validation(
                "channel name cannot be empty".to_string(),
            ));
        };
        let connection = self.connection.lock().unwrap();
        let channel_id = generate_channel_id();
        let now = Utc::now().to_rfc3339();
        connection.execute(
            "INSERT INTO rooms (name, id, description, created_at) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(name) DO UPDATE SET description = excluded.description",
            params![name, channel_id, description.trim(), now],
        )?;
        self.persist_locked(&connection)?;
        Ok(self.get_room_locked(&connection, &name)?)
    }

    pub fn update_room(
        &self,
        id_or_name: &str,
        new_name: Option<&str>,
        description: Option<&str>,
        auto_wake: Option<bool>,
        system_prompt: Option<&str>,
    ) -> StoreResult<RoomInfo> {
        let connection = self.connection.lock().unwrap();
        let Some(current_name) = self.resolve_room_name_locked(&connection, id_or_name)? else {
            return Err(StoreError::NotFound("channel not found".to_string()));
        };
        let existing = match self.get_room_locked(&connection, &current_name) {
            Ok(room) => room,
            Err(rusqlite::Error::QueryReturnedNoRows) => {
                return Err(StoreError::NotFound("channel not found".to_string()));
            }
            Err(error) => {
                return Err(StoreError::Sqlite(error));
            }
        };

        let target_name = match new_name {
            Some(raw_new) => {
                let Some(normalized) = normalize_room(raw_new) else {
                    return Err(StoreError::Validation(
                        "channel name cannot be empty".to_string(),
                    ));
                };
                normalized
            }
            None => existing.name.clone(),
        };

        let resolved_description = match description {
            Some(value) => value.trim().to_string(),
            None => existing.description.clone(),
        };
        let resolved_auto_wake = auto_wake.unwrap_or(existing.auto_wake);
        let auto_wake_int: i64 = if resolved_auto_wake {
            1
        }
        else {
            0
        };
        let resolved_prompt = match system_prompt {
            Some(value) => value.trim().to_string(),
            None => existing.system_prompt.clone(),
        };

        if target_name != current_name {
            let duplicate = connection
                .query_row(
                    "SELECT 1 FROM rooms WHERE name = ?1",
                    params![target_name],
                    |row| row.get::<_, i64>(0),
                )
                .is_ok();
            if duplicate {
                return Err(StoreError::Validation(
                    "channel already exists".to_string(),
                ));
            }

            connection.execute_batch("PRAGMA foreign_keys = OFF;")?;
            let rename_result: rusqlite::Result<()> = (|| {
                let transaction = connection.unchecked_transaction()?;
                transaction.execute(
                    "UPDATE rooms SET name = ?1, description = ?2, auto_wake = ?3, system_prompt = ?4 WHERE name = ?5",
                    params![
                        target_name,
                        resolved_description,
                        auto_wake_int,
                        resolved_prompt,
                        current_name
                    ],
                )?;
                transaction.execute(
                    "UPDATE room_members SET room_name = ?1 WHERE room_name = ?2",
                    params![target_name, current_name],
                )?;
                transaction.execute(
                    "UPDATE attachments SET room = ?1 WHERE room = ?2",
                    params![target_name, current_name],
                )?;
                transaction.commit()?;
                Ok(())
            })();
            let _ = connection.execute_batch("PRAGMA foreign_keys = ON;");
            rename_result?;

            let rename_note = format!("renamed {} -> {}", current_name, target_name);
            self.segments.append(
                &existing.id,
                StoredMessage {
                    id: 0,
                    sender: SYSTEM_SENDER.to_string(),
                    sender_uid: None,
                    target: target_name.clone(),
                    target_uid: Some(existing.id.clone()),
                    payload: rename_note,
                    created_at: Utc::now().to_rfc3339(),
                    attachment_ids: Vec::new(),
                },
            )?;
        }
        else {
            connection.execute(
                "UPDATE rooms SET description = ?1, auto_wake = ?2, system_prompt = ?3 WHERE name = ?4",
                params![resolved_description, auto_wake_int, resolved_prompt, current_name],
            )?;
        }

        self.persist_locked(&connection)?;
        Ok(self.get_room_locked(&connection, &target_name)?)
    }

    pub fn delete_room(&self, id_or_name: &str) -> StoreResult<()> {
        let connection = self.connection.lock().unwrap();
        let resolved = self.resolve_room_locked(&connection, id_or_name)?;
        let Some((room_id, room_name)) = resolved else {
            return Err(StoreError::NotFound("channel not found".to_string()));
        };

        let mut att_statement = connection.prepare("SELECT id FROM attachments WHERE room = ?1")?;
        let attachment_ids: Vec<String> = att_statement
            .query_map(params![room_name], |row| row.get(0))?
            .collect::<rusqlite::Result<Vec<String>>>()?;
        drop(att_statement);

        connection.execute("DELETE FROM attachments WHERE room = ?1", params![room_name])?;
        connection.execute("DELETE FROM rooms WHERE name = ?1", params![room_name])?;
        self.persist_locked(&connection)?;
        drop(connection);

        if let Some(persistence) = &self.persistence {
            for attachment_id in &attachment_ids {
                let file_path = persistence.files_dir.join(attachment_id);
                if file_path.exists() {
                    let _ = fs::remove_file(file_path);
                }
            }
        }
        else {
            let mut memory_map = self.memory_attachments.lock().unwrap();
            for attachment_id in &attachment_ids {
                memory_map.remove(attachment_id);
            }
        }

        self.segments.delete_stream(&room_id)?;
        Ok(())
    }

    fn get_room_locked(&self, connection: &Connection, name: &str) -> rusqlite::Result<RoomInfo> {
        let (room_id, room_name, description, auto_wake_int, system_prompt): (
            String,
            String,
            String,
            i64,
            String,
        ) = connection.query_row(
            "SELECT id, name, description, auto_wake, system_prompt FROM rooms WHERE name = ?1",
            params![name],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
        )?;
        let mut statement = connection.prepare(
            "SELECT session_id FROM room_members WHERE room_name = ?1 ORDER BY session_id ASC",
        )?;
        let members: rusqlite::Result<Vec<String>> =
            statement.query_map(params![room_name], |row| row.get(0))?.collect();
        Ok(RoomInfo {
            id: room_id,
            name: room_name,
            description,
            members: members?,
            auto_wake: auto_wake_int != 0,
            system_prompt,
        })
    }

    pub fn list_rooms(&self) -> StoreResult<Vec<RoomInfo>> {
        let connection = self.connection.lock().unwrap();
        let mut statement = connection.prepare("SELECT name FROM rooms ORDER BY name ASC")?;
        let names: rusqlite::Result<Vec<String>> = statement.query_map([], |row| row.get(0))?.collect();
        let mut rooms = Vec::new();
        for room_name in names? {
            rooms.push(self.get_room_locked(&connection, &room_name)?);
        }
        Ok(rooms)
    }

    pub fn room_system_prompts(&self) -> StoreResult<HashMap<String, String>> {
        let connection = self.connection.lock().unwrap();
        let mut statement =
            connection.prepare("SELECT name, system_prompt FROM rooms WHERE system_prompt != ''")?;
        let rows = statement.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?;
        let mut prompts = HashMap::new();
        for row_result in rows {
            let (room_name, prompt) = row_result?;
            let trimmed = prompt.trim();
            if !trimmed.is_empty() {
                prompts.insert(room_name, trimmed.to_string());
            }
        }
        Ok(prompts)
    }

    pub fn assign_member(&self, raw_room: &str, session_id: &str) -> StoreResult<Option<i64>> {
        let trimmed_session = session_id.trim();
        if trimmed_session.is_empty() {
            return Err(StoreError::Validation(
                "session id cannot be empty".to_string(),
            ));
        }
        let connection = self.connection.lock().unwrap();
        let Some((room_id, room_name)) = self.resolve_room_locked(&connection, raw_room)? else {
            return Err(StoreError::NotFound("channel not found".to_string()));
        };
        let initial_cursor = self.segments.stream_max_id(&room_id);
        let inserted = connection.execute(
            "INSERT OR IGNORE INTO room_members (room_name, session_id, last_read_id)
             VALUES (?1, ?2, ?3)",
            params![room_name, trimmed_session, initial_cursor],
        )?;
        let mut join_event_id = None;
        if inserted > 0 {
            let now = Utc::now().to_rfc3339();
            let join_payload = format!("{} joined", trimmed_session);
            let appended = self.segments.append(
                &room_id,
                StoredMessage {
                    id: 0,
                    sender: SYSTEM_SENDER.to_string(),
                    sender_uid: None,
                    target: room_name.clone(),
                    target_uid: Some(room_id.clone()),
                    payload: join_payload,
                    created_at: now,
                    attachment_ids: Vec::new(),
                },
            )?;
            connection.execute(
                "UPDATE room_members SET last_read_id = ?1 WHERE room_name = ?2 AND session_id = ?3",
                params![appended.id, room_name, trimmed_session],
            )?;
            join_event_id = Some(appended.id);
        }
        self.persist_locked(&connection)?;
        Ok(join_event_id)
    }

    pub fn unassign_member(&self, raw_room: &str, session_id: &str) -> StoreResult<Option<i64>> {
        let connection = self.connection.lock().unwrap();
        let resolved = self.resolve_room_locked(&connection, raw_room)?;
        let Some((room_id, room_name)) = resolved else {
            return Err(StoreError::NotFound("channel not found".to_string()));
        };
        let trimmed_session = session_id.trim();
        let removed = connection.execute(
            "DELETE FROM room_members WHERE room_name = ?1 AND session_id = ?2",
            params![room_name, trimmed_session],
        )?;
        let mut leave_event_id = None;
        if removed > 0 {
            let now = Utc::now().to_rfc3339();
            let leave_payload = format!("{} left", trimmed_session);
            let appended = self.segments.append(
                &room_id,
                StoredMessage {
                    id: 0,
                    sender: SYSTEM_SENDER.to_string(),
                    sender_uid: None,
                    target: room_name.clone(),
                    target_uid: Some(room_id.clone()),
                    payload: leave_payload,
                    created_at: now,
                    attachment_ids: Vec::new(),
                },
            )?;
            leave_event_id = Some(appended.id);
        }
        self.persist_locked(&connection)?;
        Ok(leave_event_id)
    }

    pub fn insert_message(
        &self,
        sender: &str,
        target: &str,
        payload: &str,
    ) -> StoreResult<MessageRecord> {
        self.insert_message_with_attachments(sender, target, payload, &[])
    }

    pub fn insert_message_with_attachments(
        &self,
        sender: &str,
        target: &str,
        payload: &str,
        attachment_ids: &[String],
    ) -> StoreResult<MessageRecord> {
        if payload.trim().is_empty() && attachment_ids.is_empty() {
            return Err(StoreError::Validation(
                "message payload or attachment is required".to_string(),
            ));
        }

        let trimmed_target = target.trim();
        if trimmed_target.is_empty() {
            return Err(StoreError::Validation(
                "message target cannot be empty".to_string(),
            ));
        }

        let connection = self.connection.lock().unwrap();
        let sender_uid = self.session_uid_locked(&connection, sender.trim())?;

        let (stream_key, resolved_target, target_uid) = if trimmed_target == "*" {
            (STREAM_BROADCAST.to_string(), "*".to_string(), None)
        }
        else if let Some((room_id, room_name)) = self.resolve_room_locked(&connection, trimmed_target)? {
            (room_id.clone(), room_name, Some(room_id))
        }
        else if trimmed_target.starts_with('#') {
            let normalized = normalize_room(trimmed_target).unwrap_or_else(|| trimmed_target.to_string());
            (STREAM_MISC.to_string(), normalized, None)
        }
        else {
            let dm_target_uid = self.session_uid_locked(&connection, trimmed_target)?;
            (STREAM_DM.to_string(), trimmed_target.to_string(), dm_target_uid)
        };

        let normalized_attachment_ids: Vec<String> = attachment_ids
            .iter()
            .take(10)
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .collect();

        let now = Utc::now().to_rfc3339();
        let stored = self.segments.append(
            &stream_key,
            StoredMessage {
                id: 0,
                sender: sender.trim().to_string(),
                sender_uid,
                target: resolved_target.clone(),
                target_uid,
                payload: payload.to_string(),
                created_at: now,
                attachment_ids: normalized_attachment_ids.clone(),
            },
        )?;

        if !normalized_attachment_ids.is_empty() {
            let room_value = normalize_room_or_target(&resolved_target);
            for attachment_id in &normalized_attachment_ids {
                connection.execute(
                    "UPDATE attachments SET message_id = ?1, room = ?2 WHERE id = ?3 AND message_id IS NULL",
                    params![stored.id, room_value, attachment_id],
                )?;
            }
            self.persist_locked(&connection)?;
        }

        let hydrated = self.hydrate_messages_locked(&connection, vec![stored])?;
        Ok(hydrated.into_iter().next().unwrap())
    }

    fn hydrate_messages_locked(
        &self,
        connection: &Connection,
        stored_messages: Vec<StoredMessage>,
    ) -> StoreResult<Vec<MessageRecord>> {
        if stored_messages.is_empty() {
            return Ok(Vec::new());
        }

        let mut uid_to_name: HashMap<String, String> = HashMap::new();
        {
            let mut statement = connection.prepare("SELECT uid, id FROM sessions")?;
            let rows = statement.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?;
            for row_result in rows {
                let (uid, session_id) = row_result?;
                uid_to_name.insert(uid, session_id);
            }
        }

        let mut room_id_to_name: HashMap<String, String> = HashMap::new();
        {
            let mut statement = connection.prepare("SELECT id, name FROM rooms")?;
            let rows = statement.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?;
            for row_result in rows {
                let (room_id, room_name) = row_result?;
                room_id_to_name.insert(room_id, room_name);
            }
        }

        let mut attachment_lookup: HashMap<String, AttachmentInfo> = HashMap::new();
        let has_any_attachments = stored_messages
            .iter()
            .any(|message| !message.attachment_ids.is_empty());
        if has_any_attachments {
            let mut statement = connection.prepare(
                "SELECT id, message_id, room, sender, filename, mime_type, size_bytes, created_at
                 FROM attachments",
            )?;
            let rows = statement.query_map([], map_attachment_row)?;
            for row_result in rows {
                let info = row_result?;
                attachment_lookup.insert(info.id.clone(), info);
            }
        }

        let mut records = Vec::with_capacity(stored_messages.len());
        for message in stored_messages {
            let sender = match message.sender_uid.as_ref() {
                Some(uid) => uid_to_name
                    .get(uid)
                    .cloned()
                    .unwrap_or(message.sender),
                None => message.sender,
            };

            let target = match message.target_uid.as_ref() {
                Some(uid) => room_id_to_name
                    .get(uid)
                    .or_else(|| uid_to_name.get(uid))
                    .cloned()
                    .unwrap_or(message.target),
                None => message.target,
            };

            let mut attachments = Vec::new();
            for attachment_id in &message.attachment_ids {
                if let Some(info) = attachment_lookup.get(attachment_id) {
                    attachments.push(info.clone());
                }
            }

            records.push(MessageRecord {
                id: message.id,
                sender,
                target,
                payload: message.payload,
                created_at: message.created_at,
                attachments,
            });
        }

        Ok(records)
    }

    /// Strict server-side room isolation:
    pub fn fetch_unread(
        &self,
        session_id: &str,
        advance_cursor: bool,
    ) -> StoreResult<Vec<MessageRecord>> {
        self.fetch_unread_scoped(session_id, None, Some(DEFAULT_UNREAD_LIMIT), advance_cursor)
    }

    /// Reads unread messages across all assigned channels + DM/`*` (when `channel_filter` is `None`),
    /// or strictly from one assigned channel (when `Some`), using independent per-channel cursors
    /// (`room_members.last_read_id`) and bounded by `limit` (default 50, max 500) to avoid context overflow.
    pub fn fetch_unread_scoped(
        &self,
        session_id: &str,
        channel_filter: Option<&str>,
        limit: Option<usize>,
        advance_cursor: bool,
    ) -> StoreResult<Vec<MessageRecord>> {
        let connection = self.connection.lock().unwrap();
        let session = self.get_session_locked(&connection, session_id)?;
        let effective_limit = limit.unwrap_or(DEFAULT_UNREAD_LIMIT).clamp(1, 500);

        if let Some(raw_channel) = channel_filter.map(str::trim).filter(|value| !value.is_empty()) {
            let Some((room_id, channel_name)) = self.resolve_room_locked(&connection, raw_channel)? else {
                let maybe_valid = normalize_room(raw_channel);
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
                    "SELECT last_read_id FROM room_members WHERE room_name = ?1 AND session_id = ?2",
                    params![channel_name, session.id],
                    |row| row.get(0),
                )
                .ok();
            let Some(cursor_id) = member_cursor else {
                return Err(StoreError::Forbidden(format!(
                    "not assigned to channel {}",
                    channel_name
                )));
            };

            let raw_messages = self.segments.read_stream_after(&room_id, cursor_id, None)?;
            let matched: Vec<StoredMessage> = raw_messages
                .into_iter()
                .filter(|message| !is_message_from_session(message, &session.id, &session.uid))
                .take(effective_limit)
                .collect();

            if advance_cursor {
                if let Some(last_message) = matched.last() {
                    let now = Utc::now().to_rfc3339();
                    connection.execute(
                        "UPDATE room_members SET last_read_id = ?1 WHERE room_name = ?2 AND session_id = ?3",
                        params![last_message.id, channel_name, session.id],
                    )?;
                    connection.execute(
                        "UPDATE sessions SET last_seen = ?1 WHERE id = ?2",
                        params![now, session.id],
                    )?;
                    self.persist_locked(&connection)?;
                }
            }

            return self.hydrate_messages_locked(&connection, matched);
        }

        let room_cursor_pairs = self.session_room_cursors_locked(&connection, &session.id)?;
        let is_assigned = !room_cursor_pairs.is_empty();
        let dm_cursor = session.last_read_id;

        #[derive(Clone)]
        enum CandidateKind {
            Room(String),
            DirectOrBroadcast,
        }

        let mut candidates: Vec<(CandidateKind, StoredMessage)> = Vec::new();

        for (room_name, cursor_id) in room_cursor_pairs {
            if let Some((room_id, resolved_name)) = self.resolve_room_locked(&connection, &room_name)? {
                let stream_messages = self.segments.read_stream_after(&room_id, cursor_id, None)?;
                for message in stream_messages {
                    if !is_message_from_session(&message, &session.id, &session.uid) {
                        candidates.push((CandidateKind::Room(resolved_name.clone()), message));
                    }
                }
            }
        }

        let dm_messages = self.segments.read_stream_after(STREAM_DM, dm_cursor, None)?;
        for message in dm_messages {
            if is_direct_message_to_session(&message, &session.id, &session.uid) {
                candidates.push((CandidateKind::DirectOrBroadcast, message));
            }
        }

        if is_assigned {
            let broadcast_messages = self.segments.read_stream_after(STREAM_BROADCAST, dm_cursor, None)?;
            for message in broadcast_messages {
                if !is_message_from_session(&message, &session.id, &session.uid) {
                    candidates.push((CandidateKind::DirectOrBroadcast, message));
                }
            }
        }

        candidates.sort_by_key(|(_, message)| message.id);
        candidates.truncate(effective_limit);

        let mut delivered_room_max: HashMap<String, i64> = HashMap::new();
        let mut delivered_dm_max: Option<i64> = None;
        let mut selected = Vec::with_capacity(candidates.len());

        for (kind, message) in candidates {
            match kind {
                CandidateKind::Room(room_name) => {
                    let current = delivered_room_max.entry(room_name).or_insert(message.id);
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

        if advance_cursor && (!delivered_room_max.is_empty() || delivered_dm_max.is_some()) {
            let now = Utc::now().to_rfc3339();
            for (room_name, max_id) in delivered_room_max {
                connection.execute(
                    "UPDATE room_members SET last_read_id = ?1 WHERE room_name = ?2 AND session_id = ?3 AND last_read_id < ?1",
                    params![max_id, room_name, session.id],
                )?;
            }
            if let Some(dm_max_id) = delivered_dm_max {
                connection.execute(
                    "UPDATE sessions SET last_read_id = ?1, last_seen = ?2 WHERE id = ?3",
                    params![dm_max_id, now, session.id],
                )?;
            }
            else {
                connection.execute(
                    "UPDATE sessions SET last_seen = ?1 WHERE id = ?2",
                    params![now, session.id],
                )?;
            }
            self.persist_locked(&connection)?;
        }

        self.hydrate_messages_locked(&connection, selected)
    }

    pub fn search_history(
        &self,
        session_id: &str,
        history_query: &HistoryQuery,
    ) -> StoreResult<Vec<MessageRecord>> {
        let connection = self.connection.lock().unwrap();
        let session = self.get_session_locked(&connection, session_id)?;

        let target_channel: Option<(String, String)> = match history_query.channel.as_deref().map(str::trim) {
            Some(raw_channel) if !raw_channel.is_empty() => {
                let resolved = self.resolve_room_locked(&connection, raw_channel)?;
                let Some((room_id, channel_name)) = resolved else {
                    let fallback = normalize_room(raw_channel);
                    let Some(invalid_or_missing_name) = fallback else {
                        return Err(StoreError::Validation("invalid channel name".to_string()));
                    };
                    return Err(StoreError::Forbidden(format!(
                        "not assigned to channel {}",
                        invalid_or_missing_name
                    )));
                };
                if !session.rooms.iter().any(|room| room == &channel_name) {
                    return Err(StoreError::Forbidden(format!(
                        "not assigned to channel {}",
                        channel_name
                    )));
                }
                Some((room_id, channel_name))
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

        let query_expr = match history_query.query.as_deref() {
            Some(raw_query) => QueryExpr::parse(raw_query)?,
            None => None,
        };

        let effective_limit = history_query.limit.unwrap_or(20).clamp(1, 1000) as usize;
        let is_assigned = !session.rooms.is_empty();
        let before_id = history_query.before.unwrap_or(i64::MAX);

        let mut raw_candidates: Vec<StoredMessage> = Vec::new();
        if let Some((room_id, _)) = target_channel {
            raw_candidates.extend(self.segments.read_stream_all(&room_id)?);
        }
        else {
            for room_name in &session.rooms {
                if let Some((room_id, _)) = self.resolve_room_locked(&connection, room_name)? {
                    raw_candidates.extend(self.segments.read_stream_all(&room_id)?);
                }
            }
            let dm_messages = self.segments.read_stream_all(STREAM_DM)?;
            for message in dm_messages {
                if is_direct_message_to_session(&message, &session.id, &session.uid)
                    || is_message_from_session(&message, &session.id, &session.uid)
                {
                    raw_candidates.push(message);
                }
            }
            if is_assigned {
                raw_candidates.extend(self.segments.read_stream_all(STREAM_BROADCAST)?);
            }
        }

        raw_candidates.retain(|message| message.id < before_id);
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
                let attachment_names: Vec<&str> = message
                    .attachments
                    .iter()
                    .map(|attachment| attachment.filename.as_str())
                    .collect();
                let haystack_lower = format!(
                    "{}\n{}\n{}",
                    message.payload,
                    message.sender,
                    attachment_names.join(" ")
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
        let clamped_limit = limit.max(0) as usize;
        let stored_messages = if after_id > 0 {
            self.segments.read_all_streams_after(after_id, clamped_limit)?
        }
        else {
            self.segments.read_all_streams_recent(clamped_limit)?
        };
        let connection = self.connection.lock().unwrap();
        self.hydrate_messages_locked(&connection, stored_messages)
    }

    pub fn create_attachment(
        &self,
        sender: &str,
        raw_room: &str,
        raw_filename: &str,
        header_mime: Option<&str>,
        data: &[u8],
    ) -> StoreResult<AttachmentInfo> {
        if data.is_empty() {
            return Err(StoreError::Validation(
                "attachment file cannot be empty".to_string(),
            ));
        }
        if data.len() > MAX_ATTACHMENT_BYTES {
            return Err(StoreError::Validation(
                "attachment file exceeds maximum size limit".to_string(),
            ));
        }

        let trimmed_raw_room = raw_room.trim();
        if trimmed_raw_room.is_empty() {
            return Err(StoreError::Validation(
                "attachment room cannot be empty".to_string(),
            ));
        }

        let filename = sanitize_filename(raw_filename);
        let mime_type = detect_mime_type(&filename, header_mime);
        let attachment_id = generate_attachment_id();
        let now = Utc::now().to_rfc3339();
        let size_bytes = data.len() as i64;

        let connection = self.connection.lock().unwrap();
        let trimmed_room = if let Some(resolved) = self.resolve_room_name_locked(&connection, trimmed_raw_room)? {
            resolved
        }
        else {
            let fallback = normalize_room_or_target(trimmed_raw_room);
            if fallback.is_empty() {
                return Err(StoreError::Validation(
                    "attachment room cannot be empty".to_string(),
                ));
            }
            fallback
        };

        if let Some(persistence) = &self.persistence {
            save_encrypted_attachment(&persistence.files_dir, &persistence.key, &attachment_id, data)?;
        }
        else {
            let mut memory_map = self.memory_attachments.lock().unwrap();
            memory_map.insert(attachment_id.clone(), data.to_vec());
        }

        connection.execute(
            "INSERT INTO attachments (id, message_id, room, sender, filename, mime_type, size_bytes, created_at)
             VALUES (?1, NULL, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                attachment_id,
                trimmed_room,
                sender.trim(),
                filename,
                mime_type,
                size_bytes,
                now
            ],
        )?;
        self.persist_locked(&connection)?;

        Ok(AttachmentInfo {
            id: attachment_id,
            message_id: None,
            room: trimmed_room,
            sender: sender.trim().to_string(),
            filename,
            mime_type,
            size_bytes,
            created_at: now,
        })
    }

    pub fn list_attachments(&self, room_filter: Option<&str>) -> StoreResult<Vec<AttachmentInfo>> {
        let connection = self.connection.lock().unwrap();
        if let Some(raw_room) = room_filter {
            let normalized = self
                .resolve_room_name_locked(&connection, raw_room)?
                .unwrap_or_else(|| normalize_room_or_target(raw_room));
            if !normalized.is_empty() {
                let mut statement = connection.prepare(
                    "SELECT id, message_id, room, sender, filename, mime_type, size_bytes, created_at
                     FROM attachments
                     WHERE message_id IS NOT NULL AND room = ?1
                     ORDER BY created_at DESC, rowid DESC",
                )?;
                let rows = statement.query_map(params![normalized], map_attachment_row)?;
                let collected: rusqlite::Result<Vec<AttachmentInfo>> = rows.collect();
                return Ok(collected?);
            }
        }
        let mut statement = connection.prepare(
            "SELECT id, message_id, room, sender, filename, mime_type, size_bytes, created_at
             FROM attachments
             WHERE message_id IS NOT NULL
             ORDER BY created_at DESC, rowid DESC",
        )?;
        let rows = statement.query_map([], map_attachment_row)?;
        let collected: rusqlite::Result<Vec<AttachmentInfo>> = rows.collect();
        Ok(collected?)
    }

    pub fn get_attachment_with_bytes(&self, attachment_id: &str) -> StoreResult<(AttachmentInfo, Vec<u8>)> {
        let connection = self.connection.lock().unwrap();
        let info = match connection.query_row(
            "SELECT id, message_id, room, sender, filename, mime_type, size_bytes, created_at
             FROM attachments WHERE id = ?1",
            params![attachment_id.trim()],
            map_attachment_row,
        ) {
            Ok(record) => record,
            Err(rusqlite::Error::QueryReturnedNoRows) => {
                return Err(StoreError::NotFound("attachment not found".to_string()));
            }
            Err(error) => {
                return Err(StoreError::Sqlite(error));
            }
        };

        let bytes = if let Some(persistence) = &self.persistence {
            load_encrypted_attachment(&persistence.files_dir, &persistence.key, &info.id)?
        }
        else {
            let memory_map = self.memory_attachments.lock().unwrap();
            memory_map
                .get(&info.id)
                .cloned()
                .ok_or_else(|| StoreError::NotFound("attachment payload missing".to_string()))?
        };
        Ok((info, bytes))
    }

    pub fn delete_attachment(&self, attachment_id: &str) -> StoreResult<()> {
        let trimmed_id = attachment_id.trim();
        let connection = self.connection.lock().unwrap();
        let affected = connection.execute("DELETE FROM attachments WHERE id = ?1", params![trimmed_id])?;
        if affected == 0 {
            return Err(StoreError::NotFound("attachment not found".to_string()));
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
            let mut memory_map = self.memory_attachments.lock().unwrap();
            memory_map.remove(trimmed_id);
        }
        Ok(())
    }

    pub fn get_wake_config(&self) -> StoreResult<WakeConfig> {
        let connection = self.connection.lock().unwrap();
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

        let connection = self.connection.lock().unwrap();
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

    pub fn count_unread_for_session(&self, session_id: &str) -> StoreResult<i64> {
        let connection = self.connection.lock().unwrap();
        let session = self.get_session_locked(&connection, session_id)?;
        let room_total: i64 = session.room_unread.values().sum();
        let is_assigned = !session.rooms.is_empty();

        let dm_messages = self.segments.read_stream_after(STREAM_DM, session.last_read_id, None)?;
        let mut dm_count = dm_messages
            .into_iter()
            .filter(|message| is_direct_message_to_session(message, &session.id, &session.uid))
            .count() as i64;

        if is_assigned {
            let broadcast_messages = self
                .segments
                .read_stream_after(STREAM_BROADCAST, session.last_read_id, None)?;
            dm_count += broadcast_messages
                .into_iter()
                .filter(|message| !is_message_from_session(message, &session.id, &session.uid))
                .count() as i64;
        }

        Ok(room_total + dm_count)
    }

    pub fn count_unread_for_channel(
        &self,
        session_id: &str,
        channel_id_or_name: &str,
    ) -> StoreResult<i64> {
        let connection = self.connection.lock().unwrap();
        let Some((room_id, channel_name)) = self.resolve_room_locked(&connection, channel_id_or_name)? else {
            return Ok(0);
        };
        let session_uid = self
            .session_uid_locked(&connection, session_id)?
            .unwrap_or_default();
        let member_cursor: Option<i64> = connection
            .query_row(
                "SELECT last_read_id FROM room_members WHERE room_name = ?1 AND session_id = ?2",
                params![channel_name, session_id],
                |row| row.get(0),
            )
            .ok();
        let Some(cursor_id) = member_cursor else {
            return Ok(0);
        };
        let messages = self.segments.read_stream_after(&room_id, cursor_id, None)?;
        let unread_count = messages
            .into_iter()
            .filter(|message| !is_message_from_session(message, session_id, &session_uid))
            .count() as i64;
        Ok(unread_count)
    }

    pub fn get_server_user(&self) -> StoreResult<String> {
        let connection = self.connection.lock().unwrap();
        let stored: Option<String> = connection
            .query_row(
                "SELECT value FROM settings WHERE key = 'server_user'",
                [],
                |row| row.get(0),
            )
            .ok();
        match stored {
            Some(value) if !value.trim().is_empty() => Ok(value),
            _ => Ok("human".to_string()),
        }
    }

    pub fn set_server_user(&self, raw_user: &str) -> StoreResult<String> {
        let trimmed_user = raw_user.trim();
        if trimmed_user.is_empty() {
            return Err(StoreError::Validation(
                "server user cannot be empty".to_string(),
            ));
        }
        let connection = self.connection.lock().unwrap();
        connection.execute(
            "INSERT INTO settings (key, value) VALUES ('server_user', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![trimmed_user],
        )?;
        self.persist_locked(&connection)?;
        Ok(trimmed_user.to_string())
    }

    pub fn get_server_password(&self) -> StoreResult<Option<String>> {
        let connection = self.connection.lock().unwrap();
        let stored: Option<String> = connection
            .query_row(
                "SELECT value FROM settings WHERE key = 'server_password'",
                [],
                |row| row.get(0),
            )
            .ok();
        match stored {
            Some(value) if !value.is_empty() => Ok(Some(value)),
            _ => Ok(None),
        }
    }

    pub fn set_server_password(&self, raw_password: &str) -> StoreResult<()> {
        if raw_password.trim().is_empty() {
            return Err(StoreError::Validation(
                "server password cannot be empty".to_string(),
            ));
        }
        let connection = self.connection.lock().unwrap();
        connection.execute(
            "INSERT INTO settings (key, value) VALUES ('server_password', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![raw_password],
        )?;
        self.persist_locked(&connection)?;
        Ok(())
    }

    pub fn reset_server_password_random(&self) -> StoreResult<String> {
        let random_nonce = Aes256Gcm::generate_nonce(&mut OsRng);
        let hex_suffix = bytes_to_hex(random_nonce.as_slice());
        let temporary_password = hex_suffix[..16].to_string();
        let connection = self.connection.lock().unwrap();
        connection.execute(
            "INSERT INTO settings (key, value) VALUES ('server_password', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![temporary_password],
        )?;
        self.persist_locked(&connection)?;
        Ok(temporary_password)
    }
}

fn is_message_from_session(message: &StoredMessage, session_id: &str, session_uid: &str) -> bool {
    if !session_uid.is_empty() {
        if let Some(ref sender_uid) = message.sender_uid {
            return sender_uid == session_uid;
        }
    }
    message.sender == session_id
}

fn is_direct_message_to_session(message: &StoredMessage, session_id: &str, session_uid: &str) -> bool {
    if !session_uid.is_empty() {
        if let Some(ref target_uid) = message.target_uid {
            return target_uid == session_uid;
        }
    }
    message.target == session_id
}

fn map_attachment_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<AttachmentInfo> {
    Ok(AttachmentInfo {
        id: row.get(0)?,
        message_id: row.get(1)?,
        room: row.get(2)?,
        sender: row.get(3)?,
        filename: row.get(4)?,
        mime_type: row.get(5)?,
        size_bytes: row.get(6)?,
        created_at: row.get(7)?,
    })
}

fn save_encrypted_attachment(
    files_dir: &Path,
    key: &[u8; 32],
    attachment_id: &str,
    plaintext: &[u8],
) -> StoreResult<()> {
    fs::create_dir_all(files_dir)?;
    let encrypted = encrypt_bytes_with_magic(key, ATTACHMENT_MAGIC, plaintext)?;
    let target_path = files_dir.join(attachment_id);
    let temp_path = files_dir.join(format!("{}.tmp", attachment_id));
    fs::write(&temp_path, &encrypted)?;
    fs::rename(&temp_path, &target_path)?;
    Ok(())
}

fn load_encrypted_attachment(
    files_dir: &Path,
    key: &[u8; 32],
    attachment_id: &str,
) -> StoreResult<Vec<u8>> {
    let target_path = files_dir.join(attachment_id);
    if !target_path.exists() {
        return Err(StoreError::NotFound(
            "encrypted attachment file not found".to_string(),
        ));
    }
    let encrypted_bytes = fs::read(&target_path)?;
    decrypt_bytes_with_magic(key, ATTACHMENT_MAGIC, &encrypted_bytes)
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

fn generate_agent_uid() -> String {
    generate_unique_id()
}

fn generate_api_key() -> String {
    generate_unique_id()
}

fn generate_channel_id() -> String {
    generate_unique_id()
}

fn generate_attachment_id() -> String {
    generate_unique_id()
}

fn normalize_room_or_target(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.starts_with('#') {
        return normalize_room(trimmed).unwrap_or_default();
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

pub fn normalize_room(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let stripped = trimmed.trim_start_matches('#').trim();
    if stripped.is_empty() {
        return None;
    }
    Some(format!("#{}", stripped))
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

pub fn format_session_line(session: &SessionInfo) -> String {
    let rooms = session.rooms.join(",");
    if session.role.is_empty() {
        format!("{}[{}]", session.id, rooms)
    }
    else {
        format!("{}({})[{}]", session.id, session.role, rooms)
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
            if message.attachments.is_empty() {
                format!(
                    "#{} [{}] {}>{}:{}",
                    message.id, timestamp, message.sender, message.target, escaped
                )
            }
            else {
                let attachment_tags: Vec<String> = message
                    .attachments
                    .iter()
                    .map(|attachment| format!("{}:{}", attachment.id, attachment.filename))
                    .collect();
                let joined_tags = attachment_tags.join(",");
                if escaped.is_empty() {
                    format!(
                        "#{} [{}] {}>{} [att:{}]",
                        message.id, timestamp, message.sender, message.target, joined_tags
                    )
                }
                else {
                    format!(
                        "#{} [{}] {}>{}:{} [att:{}]",
                        message.id, timestamp, message.sender, message.target, escaped, joined_tags
                    )
                }
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

pub fn format_wire_lines_with_prompts(
    messages: &[MessageRecord],
    room_prompts: &HashMap<String, String>,
) -> String {
    if messages.is_empty() {
        return "EMPTY".to_string();
    }
    let mut header_lines = Vec::new();
    let mut seen_rooms = Vec::new();
    for message in messages {
        if message.target.starts_with('#')
            && !seen_rooms.iter().any(|existing| existing == &message.target)
        {
            seen_rooms.push(message.target.clone());
            if let Some(prompt) = room_prompts.get(&message.target) {
                let escaped_prompt = prompt.replace('\r', "").replace('\n', "\\n");
                let trimmed = escaped_prompt.trim();
                if !trimmed.is_empty() {
                    header_lines.push(format!("[SYS {}] {}", message.target, trimmed));
                }
            }
        }
    }
    let wire_body = format_wire_lines(messages);
    if header_lines.is_empty() {
        wire_body
    }
    else {
        format!("{}\n{}", header_lines.join("\n"), wire_body)
    }
}

pub fn format_who_line(sessions: &[SessionInfo]) -> String {
    if sessions.is_empty() {
        return "EMPTY".to_string();
    }
    sessions
        .iter()
        .map(format_session_line)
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
    fn test_session_key_creation_and_resolution() {
        let store = Store::open_memory().unwrap();

        let empty_error = store.create_session("   ", "UI").unwrap_err();
        assert!(matches!(empty_error, StoreError::Validation(_)));

        let created = store.create_session("claude_ui", "UI").unwrap();
        assert_eq!(created.id, "claude_ui");
        assert_eq!(created.role, "UI");
        assert!(is_32_char_lower_hex(&created.uid));
        assert!(is_32_char_lower_hex(&created.api_key));
        assert_ne!(created.uid, created.api_key);
        assert!(created.rooms.is_empty());

        let system_error = store.create_session("system", "Sys").unwrap_err();
        assert!(matches!(system_error, StoreError::Validation(_)));

        let resolved = store.resolve_by_key(&created.api_key).unwrap().unwrap();
        assert_eq!(resolved.id, "claude_ui");
        assert_eq!(resolved.uid, created.uid);
        assert_eq!(resolved.role, "UI");

        let missing = store.resolve_by_key("invalid_key_0000").unwrap();
        assert!(missing.is_none());

        let updated = store.create_session("claude_ui", "Frontend").unwrap();
        assert_eq!(updated.uid, created.uid);
        assert_eq!(updated.api_key, created.api_key);
        assert_eq!(updated.role, "Frontend");

        assert_eq!(format_session_line(&updated), "claude_ui(Frontend)[]");

        let no_role = store.create_session("worker_1", "").unwrap();
        assert_eq!(format_session_line(&no_role), "worker_1[]");
    }

    #[test]
    fn test_room_isolation_assign_and_unassign() {
        let store = Store::open_memory().unwrap();
        store.create_session("claude_ui", "UI").unwrap();
        store.create_session("anti_srv", "Server").unwrap();
        store.create_session("unassigned_bot", "Idle").unwrap();

        assert!(matches!(
            store.create_room("   ", "").unwrap_err(),
            StoreError::Validation(_)
        ));
        assert!(matches!(
            store.create_room("#", "").unwrap_err(),
            StoreError::Validation(_)
        ));

        let ui_room = store.create_room("ui", "UI team").unwrap();
        assert_eq!(ui_room.name, "#ui");
        store.create_room("#combat", "Combat team").unwrap();
        store.create_room("#temp", "Temp room").unwrap();
        store.assign_member("#temp", "claude_ui").unwrap();
        store.delete_room("#temp").unwrap();
        let remaining_rooms = store.list_rooms().unwrap();
        assert_eq!(remaining_rooms.len(), 2);

        store.assign_member("#ui", "claude_ui").unwrap();
        store.assign_member("#combat", "anti_srv").unwrap();

        store.insert_message("human", "#all", "All room notice").unwrap();
        store.insert_message("human", "#ui", "UI fix needed").unwrap();
        store.insert_message("human", "#combat", "Damage check").unwrap();
        store.insert_message("claude_ui", "#ui", "Working on HUD").unwrap();
        store.insert_message("anti_srv", "claude_ui", "Direct ping").unwrap();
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

        store.unassign_member("#ui", "claude_ui").unwrap();
        store.insert_message("human", "#ui", "After unassign").unwrap();
        store.insert_message("human", "*", "Global after unassign").unwrap();
        let after_unassign = store.fetch_unread("claude_ui", true).unwrap();
        assert!(after_unassign.is_empty());
    }

    #[test]
    fn test_offline_cursor_recovery_and_no_ack() {
        let store = Store::open_memory().unwrap();
        store.create_session("gemini_plan", "Plan").unwrap();
        store.create_room("#all", "General").unwrap();
        store.assign_member("#all", "gemini_plan").unwrap();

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
    fn test_update_session_rename_and_role_preserves_key_and_rooms() {
        let store = Store::open_memory().unwrap();
        let original = store.create_session("claude_ui", "UI").unwrap();
        store.create_session("other_agent", "Server").unwrap();
        store.create_room("#ui", "UI room").unwrap();
        store.assign_member("#ui", "claude_ui").unwrap();
        store.insert_message("claude_ui", "#ui", "hello").unwrap();
        store.insert_message("other_agent", "claude_ui", "dm").unwrap();

        assert!(matches!(
            store.update_session("missing_id", "new_id", "Role").unwrap_err(),
            StoreError::NotFound(_)
        ));
        assert!(matches!(
            store.update_session("claude_ui", "   ", "Role").unwrap_err(),
            StoreError::Validation(_)
        ));
        assert!(matches!(
            store.update_session("claude_ui", "other_agent", "Role").unwrap_err(),
            StoreError::Validation(_)
        ));

        let role_updated = store.update_session("claude_ui", "claude_ui", "Frontend").unwrap();
        assert_eq!(role_updated.uid, original.uid);
        assert_eq!(role_updated.api_key, original.api_key);
        assert_eq!(role_updated.role, "Frontend");

        let renamed = store.update_session("claude_ui", "claude_hud", "HUD").unwrap();
        assert_eq!(renamed.id, "claude_hud");
        assert_eq!(renamed.uid, original.uid);
        assert_eq!(renamed.role, "HUD");
        assert_eq!(renamed.api_key, original.api_key);
        assert_eq!(renamed.rooms, vec!["#ui".to_string()]);

        let resolved = store.resolve_by_key(&original.api_key).unwrap().unwrap();
        assert_eq!(resolved.id, "claude_hud");

        let logs = store.recent_logs(10, 0).unwrap();
        assert_eq!(logs.len(), 3);
        assert_eq!(logs[0].sender, SYSTEM_SENDER);
        assert_eq!(logs[0].payload, "claude_ui joined");
        assert_eq!(logs[1].sender, "claude_hud");
        assert_eq!(logs[2].target, "claude_hud");
    }

    #[test]
    fn test_server_user_setting() {
        let store = Store::open_memory().unwrap();
        assert_eq!(store.get_server_user().unwrap(), "human");

        assert!(matches!(
            store.set_server_user("   ").unwrap_err(),
            StoreError::Validation(_)
        ));

        let updated = store.set_server_user("  관리자  ").unwrap();
        assert_eq!(updated, "관리자");
        assert_eq!(store.get_server_user().unwrap(), "관리자");
    }

    #[test]
    fn test_encrypted_db_roundtrip_and_wrong_key_rejected() {
        let unique_suffix = Uuid::new_v4().to_string();
        let data_dir = std::env::temp_dir().join(format!("legion_enc_{}", unique_suffix));
        let wrong_key_path =
            std::env::temp_dir().join(format!("legion_wrong_{}.key", unique_suffix));

        let data_string = data_dir.to_string_lossy().to_string();
        let wrong_key_string = wrong_key_path.to_string_lossy().to_string();

        let room_id: String;
        {
            let store = Store::open_encrypted(&data_string, None).unwrap();
            store.set_server_user("관리자").unwrap();
            store.set_server_password("initial-pass-123").unwrap();
            store.create_session("claude_ui", "UI").unwrap();
            let room = store.create_room("#개발", "Dev room").unwrap();
            room_id = room.id.clone();
            store.assign_member("#개발", "claude_ui").unwrap();
            store
                .insert_message("관리자", "#개발", "secret-message-payload")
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

        let segment_path = data_dir.join("channels").join(&room_id).join("000001");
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
            assert_eq!(reopened.get_server_user().unwrap(), "관리자");
            assert_eq!(
                reopened.get_server_password().unwrap().as_deref(),
                Some("initial-pass-123")
            );
            let sessions = reopened.list_sessions().unwrap();
            assert_eq!(sessions.len(), 1);
            assert_eq!(sessions[0].rooms, vec!["#개발".to_string()]);
            let logs = reopened.recent_logs(10, 0).unwrap();
            assert_eq!(logs.len(), 2);
            assert_eq!(logs[0].sender, SYSTEM_SENDER);
            assert_eq!(logs[1].payload, "secret-message-payload");

            reset_password = reopened.reset_server_password_random().unwrap();
            assert_eq!(reset_password.len(), 16);
            assert!(reset_password.chars().all(|character| character.is_ascii_hexdigit()));
            assert_ne!(reset_password, "initial-pass-123");
        }

        {
            let after_reset = Store::open_encrypted(&data_string, None).unwrap();
            assert_eq!(
                after_reset.get_server_password().unwrap().as_deref(),
                Some(reset_password.as_str())
            );
            assert_eq!(after_reset.get_server_user().unwrap(), "관리자");
            assert_eq!(after_reset.recent_logs(10, 0).unwrap().len(), 2);
        }

        let _ = fs::remove_dir_all(&data_dir);
        let _ = fs::remove_file(&wrong_key_path);
    }

    #[test]
    fn test_attachment_encrypted_storage_linking_wire_and_delete() {
        let unique_suffix = Uuid::new_v4().to_string();
        let data_dir = std::env::temp_dir().join(format!("legion_att_{}", unique_suffix));
        let wrong_key_path = std::env::temp_dir().join(format!("legion_att_wrong_{}.key", unique_suffix));

        let data_string = data_dir.to_string_lossy().to_string();
        let wrong_key_string = wrong_key_path.to_string_lossy().to_string();

        let created_id: String;
        {
            let store = Store::open_encrypted(&data_string, None).unwrap();
            store.create_session("claude_ui", "UI").unwrap();
            store.create_room("#ui", "UI room").unwrap();
            store.assign_member("#ui", "claude_ui").unwrap();

            let secret_payload = b"secret-audio-or-image-bytes-hello";
            let attachment = store
                .create_attachment("human", "#ui", "../../preview.png", None, secret_payload)
                .unwrap();
            assert_eq!(attachment.filename, "preview.png");
            assert_eq!(attachment.mime_type, "image/png");
            created_id = attachment.id.clone();
            assert!(is_32_char_lower_hex(&created_id));

            let attachment_path = data_dir.join("files").join(&created_id);
            let disk_bytes = fs::read(&attachment_path).unwrap();
            assert!(disk_bytes.starts_with(ATTACHMENT_MAGIC));
            assert!(
                !disk_bytes
                    .windows(secret_payload.len())
                    .any(|window| window == secret_payload)
            );

            let message = store
                .insert_message_with_attachments(
                    "human",
                    "#ui",
                    "check image",
                    std::slice::from_ref(&created_id),
                )
                .unwrap();
            assert_eq!(message.attachments.len(), 1);
            assert_eq!(
                strip_wire_timestamps(&format_wire_lines(&[message])),
                format!("#2 human>#ui:check image [att:{}:preview.png]", created_id)
            );

            let room_attachments = store.list_attachments(Some("#ui")).unwrap();
            assert_eq!(room_attachments.len(), 1);
            assert!(store.list_attachments(Some("#other")).unwrap().is_empty());

            let (loaded_info, loaded_bytes) = store.get_attachment_with_bytes(&created_id).unwrap();
            assert_eq!(loaded_info.id, created_id);
            assert_eq!(loaded_bytes, secret_payload);
        }

        let _wrong_store = Store::open_encrypted(&data_string, Some(&wrong_key_string));
        let attachment_path = data_dir.join("files").join(&created_id);
        let wrong_key_bytes = decode_hex_key(fs::read_to_string(&wrong_key_path).unwrap().trim()).unwrap();
        let encrypted_on_disk = fs::read(&attachment_path).unwrap();
        assert!(decrypt_bytes_with_magic(&wrong_key_bytes, ATTACHMENT_MAGIC, &encrypted_on_disk).is_err());

        {
            let reopened = Store::open_encrypted(&data_string, None).unwrap();
            let logs = reopened.recent_logs(10, 0).unwrap();
            assert_eq!(logs.len(), 2);
            assert_eq!(logs[1].attachments.len(), 1);
            assert_eq!(logs[1].attachments[0].filename, "preview.png");

            reopened.delete_attachment(&created_id).unwrap();
            assert!(!attachment_path.exists());
            assert!(reopened.list_attachments(None).unwrap().is_empty());
        }

        let _ = fs::remove_dir_all(&data_dir);
        let _ = fs::remove_file(&wrong_key_path);
    }

    #[test]
    fn test_wake_config_and_session_wake_url() {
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

        let created_room = store.create_room("#dev", "Dev channel").unwrap();
        assert!(!created_room.auto_wake);
        let updated_room = store.update_room("#dev", None, None, Some(true), None).unwrap();
        assert!(updated_room.auto_wake);

        let created_session = store.create_session("claude_ui", "UI").unwrap();
        assert!(!created_session.auto_wake);
        let updated = store
            .update_session_with_wake(
                "claude_ui",
                "claude_hud",
                "HUD",
                Some("http://127.0.0.1:9001/hook"),
                Some(true),
            )
            .unwrap();
        assert_eq!(updated.id, "claude_hud");
        assert_eq!(updated.wake_url, "http://127.0.0.1:9001/hook");
        assert!(updated.auto_wake);

        let resolved = store.resolve_by_key(&updated.api_key).unwrap().unwrap();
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
        store.create_room("#dev", "Dev").unwrap();
        store.create_room("#secret", "Secret").unwrap();

        let early_worker = store.create_session("worker_1", "Dev").unwrap();
        store.assign_member("#dev", "worker_1").unwrap();
        store.assign_member("#secret", "worker_1").unwrap();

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

        let reviewer = store.create_session("reviewer", "QA").unwrap();
        store.assign_member("#dev", "reviewer").unwrap();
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

        let reviewer_after = store.resolve_by_key(&reviewer.api_key).unwrap().unwrap();
        assert_eq!(reviewer_after.last_read_id, 0);
        let early_after = store.resolve_by_key(&early_worker.api_key).unwrap().unwrap();
        assert_eq!(early_after.last_read_id, 0);
    }

    #[test]
    fn test_channel_unique_id_rename_system_events_and_prompt() {
        let store = Store::open_memory().unwrap();
        let created = store.create_room("#alpha", "Alpha channel").unwrap();
        assert!(is_32_char_lower_hex(&created.id));
        assert!(created.system_prompt.is_empty());

        store.create_session("worker_1", "Dev").unwrap();
        store.create_session("worker_2", "QA").unwrap();
        let join1 = store.assign_member(&created.id, "worker_1").unwrap();
        assert!(join1.is_some());
        assert!(store.assign_member(&created.id, "worker_1").unwrap().is_none());

        let join2 = store.assign_member("#alpha", "worker_2").unwrap();
        assert!(join2.is_some());

        store
            .insert_message("human", &created.id, "before rename msg")
            .unwrap();

        let renamed = store
            .update_room(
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

        let prompts = store.room_system_prompts().unwrap();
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

        let leave2 = store.unassign_member(&created.id, "worker_2").unwrap();
        assert!(leave2.is_some());
        let after_leave = store.fetch_unread_scoped("worker_1", Some("#beta"), Some(50), true).unwrap();
        assert_eq!(after_leave.len(), 1);
        assert_eq!(after_leave[0].sender, SYSTEM_SENDER);
        assert_eq!(after_leave[0].payload, "worker_2 left");
    }

    #[test]
    fn test_per_channel_independent_cursors_and_unread_cap() {
        let store = Store::open_memory().unwrap();
        store.create_room("#ui", "UI").unwrap();
        store.create_room("#backend", "Backend").unwrap();
        let worker = store.create_session("worker_1", "Full").unwrap();
        store.assign_member("#ui", "worker_1").unwrap();
        store.assign_member("#backend", "worker_1").unwrap();

        store.insert_message("human", "#ui", "ui task 1").unwrap();
        store.insert_message("human", "#ui", "ui task 2").unwrap();
        for index in 1..=6 {
            store
                .insert_message("human", "#backend", &format!("be task {}", index))
                .unwrap();
        }

        let reloaded = store.resolve_by_key(&worker.api_key).unwrap().unwrap();
        assert_eq!(reloaded.room_unread.get("#ui"), Some(&2));
        assert_eq!(reloaded.room_unread.get("#backend"), Some(&6));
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

        let room_id: String;
        {
            let store = Store::open_encrypted_with_segment_bytes(&data_string, None, 250).unwrap();
            let room = store.create_room("#stream", "High volume stream").unwrap();
            room_id = room.id.clone();
            store.create_session("worker_1", "Dev").unwrap();
            store.assign_member("#stream", "worker_1").unwrap();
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

        let stream_dir = data_dir.join("channels").join(&room_id);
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

        let room_id: String;
        {
            let store = Store::open_encrypted(&data_string, None).unwrap();
            let room = store.create_room("#crash", "Crash test").unwrap();
            room_id = room.id.clone();
            store.insert_message("human", "#crash", "first valid message").unwrap();
            store.insert_message("human", "#crash", "second valid message").unwrap();
        }

        let seg1_path = data_dir.join("channels").join(&room_id).join("000001");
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
        let session = store.create_session("worker_1", "Dev").unwrap();
        let room = store.create_room("#ephemeral", "Temp").unwrap();
        store.assign_member(&room.id, "worker_1").unwrap();
        let attachment = store
            .create_attachment("worker_1", &room.id, "note.txt", None, b"hello")
            .unwrap();
        store
            .insert_message_with_attachments(
                "worker_1",
                &room.id,
                "attaching",
                std::slice::from_ref(&attachment.id),
            )
            .unwrap();

        assert!(is_32_char_lower_hex(&session.uid));
        assert!(is_32_char_lower_hex(&session.api_key));
        assert!(is_32_char_lower_hex(&room.id));
        assert!(is_32_char_lower_hex(&attachment.id));

        let stream_dir = data_dir.join("channels").join(&room.id);
        let file_path = data_dir.join("files").join(&attachment.id);
        assert!(stream_dir.is_dir());
        assert!(file_path.is_file());

        store.delete_room(&room.id).unwrap();
        assert!(!stream_dir.exists());
        assert!(!file_path.exists());
        assert!(store.list_attachments(None).unwrap().is_empty());

        let _ = fs::remove_dir_all(&data_dir);
    }
}
