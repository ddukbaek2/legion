use aes_gcm::aead::{Aead, AeadCore, KeyInit, OsRng};
use aes_gcm::{Aes256Gcm, Key, Nonce};
use chrono::{DateTime, NaiveDate, NaiveDateTime, TimeZone, Utc};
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
    attachments_dir: PathBuf,
    key: [u8; 32],
}

#[derive(Clone)]
pub struct Store {
    connection: Arc<Mutex<Connection>>,
    persistence: Option<PersistenceConfig>,
    memory_attachments: Arc<Mutex<HashMap<String, Vec<u8>>>>,
}

impl Store {
    #[cfg(test)]
    pub fn open_memory() -> StoreResult<Self> {
        let connection = Connection::open_in_memory()?;
        connection.execute_batch("PRAGMA foreign_keys = ON;")?;
        Self::ensure_v2_schema(&connection)?;
        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
            persistence: None,
            memory_attachments: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    pub fn open_encrypted(db_path: &str, key_path: &str) -> StoreResult<Self> {
        let key_file_path = PathBuf::from(key_path);
        let db_file_path = PathBuf::from(db_path);
        let attachments_dir = PathBuf::from(format!("{}.attachments", db_file_path.display()));
        let key = load_or_create_key(&key_file_path)?;
        let persistence = PersistenceConfig {
            db_path: db_file_path.clone(),
            attachments_dir,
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
            Self::ensure_v2_schema(&connection)?;
        }
        else {
            connection.execute_batch("PRAGMA foreign_keys = ON;")?;
            Self::ensure_v2_schema(&connection)?;
            save_locked(&connection, &persistence)?;
        }

        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
            persistence: Some(persistence),
            memory_attachments: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    fn ensure_v2_schema(connection: &Connection) -> rusqlite::Result<()> {
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS sessions (
                 id TEXT PRIMARY KEY,
                 api_key TEXT UNIQUE NOT NULL,
                 role TEXT NOT NULL DEFAULT '',
                 last_read_id INTEGER NOT NULL DEFAULT 0,
                 last_seen TEXT NOT NULL,
                 wake_url TEXT NOT NULL DEFAULT '',
                 auto_wake INTEGER NOT NULL DEFAULT 0
             );
             CREATE TABLE IF NOT EXISTS rooms (
                 name TEXT PRIMARY KEY,
                 id TEXT NOT NULL DEFAULT '',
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
             CREATE TABLE IF NOT EXISTS messages (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 sender TEXT NOT NULL,
                 target TEXT NOT NULL,
                 payload TEXT NOT NULL,
                 created_at TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS idx_messages_target ON messages(target);
             CREATE TABLE IF NOT EXISTS attachments (
                 id TEXT PRIMARY KEY,
                 message_id INTEGER,
                 room TEXT NOT NULL,
                 sender TEXT NOT NULL,
                 filename TEXT NOT NULL,
                 mime_type TEXT NOT NULL,
                 size_bytes INTEGER NOT NULL,
                 created_at TEXT NOT NULL,
                 FOREIGN KEY (message_id) REFERENCES messages(id) ON DELETE CASCADE
             );
             CREATE INDEX IF NOT EXISTS idx_attachments_message_id ON attachments(message_id);
             CREATE INDEX IF NOT EXISTS idx_attachments_room ON attachments(room);",
        )?;

        let mut session_pragma_statement = connection.prepare("PRAGMA table_info(sessions)")?;
        let session_columns: Vec<String> = session_pragma_statement
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<rusqlite::Result<Vec<String>>>()?;
        if !session_columns.iter().any(|column| column == "wake_url") {
            connection.execute(
                "ALTER TABLE sessions ADD COLUMN wake_url TEXT NOT NULL DEFAULT ''",
                [],
            )?;
        }
        if !session_columns.iter().any(|column| column == "auto_wake") {
            connection.execute(
                "ALTER TABLE sessions ADD COLUMN auto_wake INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }

        let mut room_pragma_statement = connection.prepare("PRAGMA table_info(rooms)")?;
        let room_columns: Vec<String> = room_pragma_statement
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<rusqlite::Result<Vec<String>>>()?;
        if !room_columns.iter().any(|column| column == "id") {
            connection.execute(
                "ALTER TABLE rooms ADD COLUMN id TEXT NOT NULL DEFAULT ''",
                [],
            )?;
        }
        if !room_columns.iter().any(|column| column == "auto_wake") {
            connection.execute(
                "ALTER TABLE rooms ADD COLUMN auto_wake INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        if !room_columns.iter().any(|column| column == "system_prompt") {
            connection.execute(
                "ALTER TABLE rooms ADD COLUMN system_prompt TEXT NOT NULL DEFAULT ''",
                [],
            )?;
        }

        let missing_id_rooms: Vec<String> = {
            let mut missing_stmt = connection.prepare("SELECT name FROM rooms WHERE id = ''")?;
            let mapped = missing_stmt.query_map([], |row| row.get(0))?;
            mapped.collect::<rusqlite::Result<Vec<String>>>()?
        };
        for room_name in missing_id_rooms {
            let channel_id = generate_channel_id();
            connection.execute(
                "UPDATE rooms SET id = ?1 WHERE name = ?2",
                params![channel_id, room_name],
            )?;
        }
        connection.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_rooms_id ON rooms(id)",
            [],
        )?;

        let mut member_pragma_statement = connection.prepare("PRAGMA table_info(room_members)")?;
        let member_columns: Vec<String> = member_pragma_statement
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<rusqlite::Result<Vec<String>>>()?;
        if !member_columns.iter().any(|column| column == "last_read_id") {
            connection.execute(
                "ALTER TABLE room_members ADD COLUMN last_read_id INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
            connection.execute(
                "UPDATE room_members
                 SET last_read_id = COALESCE(
                     (SELECT last_read_id FROM sessions WHERE sessions.id = room_members.session_id),
                     0
                 )",
                [],
            )?;
        }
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
        let api_key = generate_api_key();

        connection.execute(
            "INSERT INTO sessions (id, api_key, role, last_read_id, last_seen)
             VALUES (?1, ?2, ?3, 0, ?4)
             ON CONFLICT(id) DO UPDATE SET role = excluded.role, last_seen = excluded.last_seen",
            params![trimmed_id, api_key, role.trim(), now],
        )?;
        self.persist_locked(&connection)?;

        Ok(self.get_session_locked(&connection, trimmed_id)?)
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
            Err(rusqlite::Error::QueryReturnedNoRows) => {
                return Err(StoreError::NotFound("agent not found".to_string()));
            }
            Err(error) => {
                return Err(StoreError::Sqlite(error));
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
            return Ok(self.get_session_locked(&connection, trimmed_current_id)?);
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
            "INSERT INTO sessions (id, api_key, role, last_read_id, last_seen, wake_url, auto_wake)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                trimmed_new_id,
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
            "UPDATE messages SET sender = ?1 WHERE sender = ?2",
            params![trimmed_new_id, trimmed_current_id],
        )?;
        transaction.execute(
            "UPDATE messages SET target = ?1 WHERE target = ?2",
            params![trimmed_new_id, trimmed_current_id],
        )?;
        transaction.execute(
            "UPDATE attachments SET sender = ?1 WHERE sender = ?2",
            params![trimmed_new_id, trimmed_current_id],
        )?;
        transaction.commit()?;
        self.persist_locked(&connection)?;

        Ok(self.get_session_locked(&connection, trimmed_new_id)?)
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

    fn get_session_locked(
        &self,
        connection: &Connection,
        session_id: &str,
    ) -> rusqlite::Result<SessionInfo> {
        let (resolved_id, api_key, role, last_read_id, last_seen, wake_url, auto_wake_int): (
            String,
            String,
            String,
            i64,
            String,
            String,
            i64,
        ) = connection.query_row(
            "SELECT id, api_key, role, last_read_id, last_seen, wake_url, auto_wake FROM sessions WHERE id = ?1",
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
                ))
            },
        )?;
        let rooms = self.session_rooms_locked(connection, &resolved_id)?;
        let room_unread = self.room_unread_map_locked(connection, &resolved_id)?;
        Ok(SessionInfo {
            id: resolved_id,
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
    ) -> rusqlite::Result<HashMap<String, i64>> {
        let cursors = self.session_room_cursors_locked(connection, session_id)?;
        let mut counts = HashMap::new();
        for (room_name, cursor_id) in cursors {
            let unread_count: i64 = connection.query_row(
                "SELECT COUNT(*) FROM messages WHERE target = ?1 AND id > ?2 AND sender != ?3",
                params![room_name, cursor_id, session_id],
                |row| row.get(0),
            )?;
            counts.insert(room_name, unread_count);
        }
        Ok(counts)
    }

    pub fn list_sessions(&self) -> StoreResult<Vec<SessionInfo>> {
        let connection = self.connection.lock().unwrap();
        let mut statement = connection.prepare(
            "SELECT id, api_key, role, last_read_id, last_seen, wake_url, auto_wake FROM sessions ORDER BY id ASC",
        )?;
        let rows = statement.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, String>(5)?,
                row.get::<_, i64>(6)?,
            ))
        })?;
        let mut sessions = Vec::new();
        for row_result in rows {
            let (id, api_key, role, last_read_id, last_seen, wake_url, auto_wake_int) = row_result?;
            let rooms = self.session_rooms_locked(&connection, &id)?;
            let room_unread = self.room_unread_map_locked(&connection, &id)?;
            sessions.push(SessionInfo {
                id,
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

    fn resolve_room_name_locked(
        &self,
        connection: &Connection,
        id_or_name: &str,
    ) -> rusqlite::Result<Option<String>> {
        let trimmed = id_or_name.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }
        let by_id: Option<String> = connection
            .query_row(
                "SELECT name FROM rooms WHERE id = ?1",
                params![trimmed],
                |row| row.get(0),
            )
            .ok();
        if by_id.is_some() {
            return Ok(by_id);
        }
        let Some(normalized) = normalize_room(trimmed) else {
            return Ok(None);
        };
        let by_name: Option<String> = connection
            .query_row(
                "SELECT name FROM rooms WHERE name = ?1",
                params![normalized],
                |row| row.get(0),
            )
            .ok();
        Ok(by_name)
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
                    "UPDATE messages SET target = ?1 WHERE target = ?2",
                    params![target_name, current_name],
                )?;
                transaction.execute(
                    "UPDATE attachments SET room = ?1 WHERE room = ?2",
                    params![target_name, current_name],
                )?;
                let rename_note = format!("renamed {} -> {}", current_name, target_name);
                let now = Utc::now().to_rfc3339();
                transaction.execute(
                    "INSERT INTO messages (sender, target, payload, created_at) VALUES (?1, ?2, ?3, ?4)",
                    params![SYSTEM_SENDER, target_name, rename_note, now],
                )?;
                transaction.commit()?;
                Ok(())
            })();
            let _ = connection.execute_batch("PRAGMA foreign_keys = ON;");
            rename_result?;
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
        let resolved_name = self
            .resolve_room_name_locked(&connection, id_or_name)?
            .or_else(|| normalize_room(id_or_name));
        let Some(name) = resolved_name else {
            return Err(StoreError::Validation(
                "channel name cannot be empty".to_string(),
            ));
        };
        connection.execute("DELETE FROM rooms WHERE name = ?1", params![name])?;
        self.persist_locked(&connection)?;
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
        let Some(room) = self.resolve_room_name_locked(&connection, raw_room)? else {
            return Err(StoreError::NotFound("channel not found".to_string()));
        };
        let inserted = connection.execute(
            "INSERT OR IGNORE INTO room_members (room_name, session_id, last_read_id)
             VALUES (?1, ?2, COALESCE((SELECT MAX(id) FROM messages WHERE target = ?1), 0))",
            params![room, trimmed_session],
        )?;
        let mut join_event_id = None;
        if inserted > 0 {
            let now = Utc::now().to_rfc3339();
            let join_payload = format!("{} joined", trimmed_session);
            connection.execute(
                "INSERT INTO messages (sender, target, payload, created_at) VALUES (?1, ?2, ?3, ?4)",
                params![SYSTEM_SENDER, room, join_payload, now],
            )?;
            let message_id = connection.last_insert_rowid();
            connection.execute(
                "UPDATE room_members SET last_read_id = ?1 WHERE room_name = ?2 AND session_id = ?3",
                params![message_id, room, trimmed_session],
            )?;
            join_event_id = Some(message_id);
        }
        self.persist_locked(&connection)?;
        Ok(join_event_id)
    }

    pub fn unassign_member(&self, raw_room: &str, session_id: &str) -> StoreResult<Option<i64>> {
        let connection = self.connection.lock().unwrap();
        let resolved_name = self
            .resolve_room_name_locked(&connection, raw_room)?
            .or_else(|| normalize_room(raw_room));
        let Some(room) = resolved_name else {
            return Err(StoreError::Validation(
                "channel name cannot be empty".to_string(),
            ));
        };
        let trimmed_session = session_id.trim();
        let removed = connection.execute(
            "DELETE FROM room_members WHERE room_name = ?1 AND session_id = ?2",
            params![room, trimmed_session],
        )?;
        let mut leave_event_id = None;
        if removed > 0 {
            let now = Utc::now().to_rfc3339();
            let leave_payload = format!("{} left", trimmed_session);
            connection.execute(
                "INSERT INTO messages (sender, target, payload, created_at) VALUES (?1, ?2, ?3, ?4)",
                params![SYSTEM_SENDER, room, leave_payload, now],
            )?;
            leave_event_id = Some(connection.last_insert_rowid());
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

        let connection = self.connection.lock().unwrap();
        let resolved_target = if let Some(found_room) = self.resolve_room_name_locked(&connection, target)? {
            found_room
        }
        else {
            target.to_string()
        };
        let now = Utc::now().to_rfc3339();
        connection.execute(
            "INSERT INTO messages (sender, target, payload, created_at) VALUES (?1, ?2, ?3, ?4)",
            params![sender, resolved_target, payload, now],
        )?;
        let id = connection.last_insert_rowid();

        let room_value = normalize_room_or_target(&resolved_target);
        for attachment_id in attachment_ids.iter().take(10) {
            let trimmed_attachment_id = attachment_id.trim();
            if !trimmed_attachment_id.is_empty() {
                connection.execute(
                    "UPDATE attachments SET message_id = ?1, room = ?2 WHERE id = ?3 AND message_id IS NULL",
                    params![id, room_value, trimmed_attachment_id],
                )?;
            }
        }

        let attachments = self.attachments_for_message_locked(&connection, id)?;
        self.persist_locked(&connection)?;
        Ok(MessageRecord {
            id,
            sender: sender.to_string(),
            target: resolved_target,
            payload: payload.to_string(),
            created_at: now,
            attachments,
        })
    }

    fn attachments_for_message_locked(
        &self,
        connection: &Connection,
        message_id: i64,
    ) -> rusqlite::Result<Vec<AttachmentInfo>> {
        let mut statement = connection.prepare(
            "SELECT id, message_id, room, sender, filename, mime_type, size_bytes, created_at
             FROM attachments WHERE message_id = ?1 ORDER BY created_at ASC, id ASC",
        )?;
        let rows = statement.query_map(params![message_id], map_attachment_row)?;
        rows.collect()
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
            let resolved_channel = self
                .resolve_room_name_locked(&connection, raw_channel)?
                .or_else(|| normalize_room(raw_channel));
            let Some(channel_name) = resolved_channel else {
                return Err(StoreError::Validation("invalid channel name".to_string()));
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

            let mut statement = connection.prepare(
                "SELECT id, sender, target, payload, created_at
                 FROM messages
                 WHERE target = ?1 AND id > ?2 AND sender != ?3
                 ORDER BY id ASC
                 LIMIT ?4",
            )?;
            let rows = statement.query_map(
                params![channel_name, cursor_id, session.id, effective_limit as i64],
                |row| {
                    Ok(MessageRecord {
                        id: row.get(0)?,
                        sender: row.get(1)?,
                        target: row.get(2)?,
                        payload: row.get(3)?,
                        created_at: row.get(4)?,
                        attachments: Vec::new(),
                    })
                },
            )?;
            let mut matched: Vec<MessageRecord> = rows.collect::<rusqlite::Result<Vec<_>>>()?;
            for record in &mut matched {
                record.attachments = self.attachments_for_message_locked(&connection, record.id)?;
            }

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

            return Ok(matched);
        }

        let room_cursor_pairs = self.session_room_cursors_locked(&connection, &session.id)?;
        let room_cursors: HashMap<String, i64> = room_cursor_pairs.into_iter().collect();
        let is_assigned = !room_cursors.is_empty();
        let dm_cursor = session.last_read_id;
        let min_cursor = room_cursors
            .values()
            .copied()
            .chain(std::iter::once(dm_cursor))
            .min()
            .unwrap_or(0);

        let mut statement = connection.prepare(
            "SELECT id, sender, target, payload, created_at
             FROM messages WHERE id > ?1 ORDER BY id ASC",
        )?;
        let rows = statement.query_map(params![min_cursor], |row| {
            Ok(MessageRecord {
                id: row.get(0)?,
                sender: row.get(1)?,
                target: row.get(2)?,
                payload: row.get(3)?,
                created_at: row.get(4)?,
                attachments: Vec::new(),
            })
        })?;

        let mut matched = Vec::new();
        let mut delivered_room_max: HashMap<String, i64> = HashMap::new();
        let mut delivered_dm_max: Option<i64> = None;

        for row_result in rows {
            let mut message = row_result?;
            let is_room = message.target.starts_with('#')
                && room_cursors
                    .get(&message.target)
                    .map(|cursor| message.id > *cursor)
                    .unwrap_or(false)
                && message.sender != session.id;
            let is_direct_message = message.target == session.id && message.id > dm_cursor;
            let is_broadcast = is_assigned
                && message.target == "*"
                && message.id > dm_cursor
                && message.sender != session.id;

            if is_room {
                message.attachments = self.attachments_for_message_locked(&connection, message.id)?;
                delivered_room_max.insert(message.target.clone(), message.id);
                matched.push(message);
                if matched.len() >= effective_limit {
                    break;
                }
            }
            else if is_direct_message || is_broadcast {
                message.attachments = self.attachments_for_message_locked(&connection, message.id)?;
                delivered_dm_max = Some(message.id);
                matched.push(message);
                if matched.len() >= effective_limit {
                    break;
                }
            }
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

        Ok(matched)
    }

    pub fn search_history(
        &self,
        session_id: &str,
        history_query: &HistoryQuery,
    ) -> StoreResult<Vec<MessageRecord>> {
        let connection = self.connection.lock().unwrap();
        let session = self.get_session_locked(&connection, session_id)?;

        let normalized_channel = match history_query.channel.as_deref().map(str::trim) {
            Some(raw_channel) if !raw_channel.is_empty() => {
                let resolved = self
                    .resolve_room_name_locked(&connection, raw_channel)?
                    .or_else(|| normalize_room(raw_channel));
                let Some(channel_name) = resolved else {
                    return Err(StoreError::Validation("invalid channel name".to_string()));
                };
                if !session.rooms.iter().any(|room| room == &channel_name) {
                    return Err(StoreError::Forbidden(format!(
                        "not assigned to channel {}",
                        channel_name
                    )));
                }
                Some(channel_name)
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
        let mut statement = connection.prepare(
            "SELECT id, sender, target, payload, created_at
             FROM messages WHERE id < ?1 ORDER BY id DESC",
        )?;
        let rows = statement.query_map(params![before_id], |row| {
            Ok(MessageRecord {
                id: row.get(0)?,
                sender: row.get(1)?,
                target: row.get(2)?,
                payload: row.get(3)?,
                created_at: row.get(4)?,
                attachments: Vec::new(),
            })
        })?;

        let mut matched = Vec::new();
        for row_result in rows {
            let mut message = row_result?;

            let visible_to_session = if let Some(ref channel_name) = normalized_channel {
                &message.target == channel_name
            }
            else {
                let is_room = message.target.starts_with('#')
                    && session.rooms.iter().any(|room| room == &message.target);
                let is_broadcast = is_assigned && message.target == "*";
                let is_direct_message = message.target == session.id
                    || (!message.target.starts_with('#')
                        && message.target != "*"
                        && message.sender == session.id);
                is_room || is_broadcast || is_direct_message
            };
            if !visible_to_session {
                continue;
            }

            if let Some(ref sender_filter) = normalized_from {
                if message.sender.to_lowercase() != *sender_filter {
                    continue;
                }
            }

            if since_bound.is_some() || until_bound.is_some() {
                let Ok(parsed_created) = DateTime::parse_from_rfc3339(&message.created_at) else {
                    continue;
                };
                let created_utc = parsed_created.with_timezone(&Utc);
                if let Some(start_time) = since_bound {
                    if created_utc < start_time {
                        continue;
                    }
                }
                if let Some(end_time) = until_bound {
                    if created_utc > end_time {
                        continue;
                    }
                }
            }

            message.attachments = self.attachments_for_message_locked(&connection, message.id)?;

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
        let connection = self.connection.lock().unwrap();
        let mut records: Vec<MessageRecord> = if after_id > 0 {
            let mut statement = connection.prepare(
                "SELECT id, sender, target, payload, created_at
                 FROM messages WHERE id > ?1 ORDER BY id ASC LIMIT ?2",
            )?;
            let rows = statement.query_map(params![after_id, limit], |row| {
                Ok(MessageRecord {
                    id: row.get(0)?,
                    sender: row.get(1)?,
                    target: row.get(2)?,
                    payload: row.get(3)?,
                    created_at: row.get(4)?,
                    attachments: Vec::new(),
                })
            })?;
            let collected: rusqlite::Result<Vec<MessageRecord>> = rows.collect();
            collected?
        }
        else {
            let mut statement = connection.prepare(
                "SELECT id, sender, target, payload, created_at
                 FROM (SELECT * FROM messages ORDER BY id DESC LIMIT ?1)
                 ORDER BY id ASC",
            )?;
            let rows = statement.query_map(params![limit], |row| {
                Ok(MessageRecord {
                    id: row.get(0)?,
                    sender: row.get(1)?,
                    target: row.get(2)?,
                    payload: row.get(3)?,
                    created_at: row.get(4)?,
                    attachments: Vec::new(),
                })
            })?;
            let collected: rusqlite::Result<Vec<MessageRecord>> = rows.collect();
            collected?
        };

        for record in &mut records {
            record.attachments = self.attachments_for_message_locked(&connection, record.id)?;
        }
        Ok(records)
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
            save_encrypted_attachment(&persistence.attachments_dir, &persistence.key, &attachment_id, data)?;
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
            load_encrypted_attachment(&persistence.attachments_dir, &persistence.key, &info.id)?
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
            let primary_path = persistence.attachments_dir.join(trimmed_id);
            if primary_path.exists() {
                let _ = fs::remove_file(primary_path);
            }
            let legacy_path = persistence.attachments_dir.join(format!("{}.lgn", trimmed_id));
            if legacy_path.exists() {
                let _ = fs::remove_file(legacy_path);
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
        let dm_count: i64 = if is_assigned {
            connection.query_row(
                "SELECT COUNT(*) FROM messages
                 WHERE id > ?1 AND ((target = ?2) OR (target = '*' AND sender != ?2))",
                params![session.last_read_id, session.id],
                |row| row.get(0),
            )?
        }
        else {
            connection.query_row(
                "SELECT COUNT(*) FROM messages WHERE id > ?1 AND target = ?2",
                params![session.last_read_id, session.id],
                |row| row.get(0),
            )?
        };
        Ok(room_total + dm_count)
    }

    pub fn count_unread_for_channel(
        &self,
        session_id: &str,
        channel_id_or_name: &str,
    ) -> StoreResult<i64> {
        let connection = self.connection.lock().unwrap();
        let Some(channel_name) = self.resolve_room_name_locked(&connection, channel_id_or_name)? else {
            return Ok(0);
        };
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
        let unread_count: i64 = connection.query_row(
            "SELECT COUNT(*) FROM messages WHERE target = ?1 AND id > ?2 AND sender != ?3",
            params![channel_name, cursor_id, session_id],
            |row| row.get(0),
        )?;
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
    attachments_dir: &Path,
    key: &[u8; 32],
    attachment_id: &str,
    plaintext: &[u8],
) -> StoreResult<()> {
    fs::create_dir_all(attachments_dir)?;
    let encrypted = encrypt_bytes_with_magic(key, ATTACHMENT_MAGIC, plaintext)?;
    let target_path = attachments_dir.join(attachment_id);
    let temp_path = attachments_dir.join(format!("{}.tmp", attachment_id));
    fs::write(&temp_path, &encrypted)?;
    fs::rename(&temp_path, &target_path)?;
    Ok(())
}

fn load_encrypted_attachment(
    attachments_dir: &Path,
    key: &[u8; 32],
    attachment_id: &str,
) -> StoreResult<Vec<u8>> {
    let primary_path = attachments_dir.join(attachment_id);
    let target_path = if primary_path.exists() {
        primary_path
    }
    else {
        let legacy_path = attachments_dir.join(format!("{}.lgn", attachment_id));
        if !legacy_path.exists() {
            return Err(StoreError::NotFound(
                "encrypted attachment file not found".to_string(),
            ));
        }
        legacy_path
    };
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

fn generate_attachment_id() -> String {
    let raw = Uuid::new_v4().simple().to_string();
    raw[..16].to_string()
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

fn generate_api_key() -> String {
    Uuid::new_v4().simple().to_string()
}

fn generate_channel_id() -> String {
    let raw = Uuid::new_v4().simple().to_string();
    raw[..16].to_string()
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

pub fn format_wire_lines(messages: &[MessageRecord]) -> String {
    if messages.is_empty() {
        return "EMPTY".to_string();
    }
    messages
        .iter()
        .map(|message| {
            let escaped = message.payload.replace('\r', "").replace('\n', "\\n");
            if message.attachments.is_empty() {
                format!("#{} {}>{}:{}", message.id, message.sender, message.target, escaped)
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
                        "#{} {}>{} [att:{}]",
                        message.id, message.sender, message.target, joined_tags
                    )
                }
                else {
                    format!(
                        "#{} {}>{}:{} [att:{}]",
                        message.id, message.sender, message.target, escaped, joined_tags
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
mod tests {
    use super::*;

    #[test]
    fn test_session_key_creation_and_resolution() {
        let store = Store::open_memory().unwrap();

        let empty_error = store.create_session("   ", "UI").unwrap_err();
        assert!(matches!(empty_error, StoreError::Validation(_)));

        let created = store.create_session("claude_ui", "UI").unwrap();
        assert_eq!(created.id, "claude_ui");
        assert_eq!(created.role, "UI");
        assert_eq!(created.api_key.len(), 32);
        assert!(!created.api_key.starts_with("lg_"));
        assert!(created.api_key.chars().all(|character| character.is_ascii_hexdigit()));
        assert!(created.rooms.is_empty());

        let system_error = store.create_session("system", "Sys").unwrap_err();
        assert!(matches!(system_error, StoreError::Validation(_)));

        let resolved = store.resolve_by_key(&created.api_key).unwrap().unwrap();
        assert_eq!(resolved.id, "claude_ui");
        assert_eq!(resolved.role, "UI");

        let missing = store.resolve_by_key("invalid_key_0000").unwrap();
        assert!(missing.is_none());

        let updated = store.create_session("claude_ui", "Frontend").unwrap();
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
            format_wire_lines(&consumed),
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
        assert_eq!(role_updated.api_key, original.api_key);
        assert_eq!(role_updated.role, "Frontend");

        let renamed = store.update_session("claude_ui", "claude_hud", "HUD").unwrap();
        assert_eq!(renamed.id, "claude_hud");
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
        let db_path = std::env::temp_dir().join(format!("legion_enc_{}.db", unique_suffix));
        let key_path = std::env::temp_dir().join(format!("legion_enc_{}.key", unique_suffix));
        let wrong_key_path =
            std::env::temp_dir().join(format!("legion_wrong_{}.key", unique_suffix));

        let db_string = db_path.to_string_lossy().to_string();
        let key_string = key_path.to_string_lossy().to_string();
        let wrong_key_string = wrong_key_path.to_string_lossy().to_string();

        {
            let store = Store::open_encrypted(&db_string, &key_string).unwrap();
            store.set_server_user("관리자").unwrap();
            store.set_server_password("initial-pass-123").unwrap();
            store.create_session("claude_ui", "UI").unwrap();
            store.create_room("#개발", "Dev room").unwrap();
            store.assign_member("#개발", "claude_ui").unwrap();
            store
                .insert_message("관리자", "#개발", "secret-message-payload")
                .unwrap();
        }

        let raw_bytes = fs::read(&db_path).unwrap();
        assert!(raw_bytes.starts_with(DB_MAGIC));
        assert!(!raw_bytes.windows(15).any(|window| window == b"SQLite format 3"));
        assert!(
            !raw_bytes
                .windows(b"secret-message-payload".len())
                .any(|window| window == b"secret-message-payload")
        );

        let wrong_key_result = Store::open_encrypted(&db_string, &wrong_key_string);
        assert!(wrong_key_result.is_err());

        let reset_password: String;
        {
            let reopened = Store::open_encrypted(&db_string, &key_string).unwrap();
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
            assert!(!reset_password.starts_with("lgpw_"));
            assert!(reset_password.chars().all(|character| character.is_ascii_hexdigit()));
            assert_ne!(reset_password, "initial-pass-123");
        }

        {
            let after_reset = Store::open_encrypted(&db_string, &key_string).unwrap();
            assert_eq!(
                after_reset.get_server_password().unwrap().as_deref(),
                Some(reset_password.as_str())
            );
            assert_eq!(after_reset.get_server_user().unwrap(), "관리자");
            assert_eq!(after_reset.recent_logs(10, 0).unwrap().len(), 2);
        }

        let _ = fs::remove_file(&db_path);
        let _ = fs::remove_file(&key_path);
        let _ = fs::remove_file(&wrong_key_path);
    }

    #[test]
    fn test_attachment_encrypted_storage_linking_wire_and_delete() {
        let unique_suffix = Uuid::new_v4().to_string();
        let db_path = std::env::temp_dir().join(format!("legion_att_{}.db", unique_suffix));
        let key_path = std::env::temp_dir().join(format!("legion_att_{}.key", unique_suffix));
        let wrong_key_path = std::env::temp_dir().join(format!("legion_att_wrong_{}.key", unique_suffix));

        let db_string = db_path.to_string_lossy().to_string();
        let key_string = key_path.to_string_lossy().to_string();
        let wrong_key_string = wrong_key_path.to_string_lossy().to_string();

        let created_id: String;
        {
            let store = Store::open_encrypted(&db_string, &key_string).unwrap();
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
            assert!(!created_id.starts_with("att_"));
            assert_eq!(created_id.len(), 16);
            assert!(created_id.chars().all(|character| matches!(character, '0'..='9' | 'a'..='f')));

            let attachment_path = PathBuf::from(format!("{}.attachments", db_string))
                .join(&created_id);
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
                format_wire_lines(&[message]),
                format!("#2 human>#ui:check image [att:{}:preview.png]", created_id)
            );

            let room_attachments = store.list_attachments(Some("#ui")).unwrap();
            assert_eq!(room_attachments.len(), 1);
            assert!(store.list_attachments(Some("#other")).unwrap().is_empty());

            let (loaded_info, loaded_bytes) = store.get_attachment_with_bytes(&created_id).unwrap();
            assert_eq!(loaded_info.id, created_id);
            assert_eq!(loaded_bytes, secret_payload);
        }

        let _wrong_store = Store::open_encrypted(&db_string, &wrong_key_string);
        let attachment_path = PathBuf::from(format!("{}.attachments", db_string))
            .join(&created_id);
        let wrong_key_bytes = decode_hex_key(fs::read_to_string(&wrong_key_path).unwrap().trim()).unwrap();
        let encrypted_on_disk = fs::read(&attachment_path).unwrap();
        assert!(decrypt_bytes_with_magic(&wrong_key_bytes, ATTACHMENT_MAGIC, &encrypted_on_disk).is_err());

        {
            let reopened = Store::open_encrypted(&db_string, &key_string).unwrap();
            let logs = reopened.recent_logs(10, 0).unwrap();
            assert_eq!(logs.len(), 2);
            assert_eq!(logs[1].attachments.len(), 1);
            assert_eq!(logs[1].attachments[0].filename, "preview.png");

            reopened.delete_attachment(&created_id).unwrap();
            assert!(!attachment_path.exists());
            assert!(reopened.list_attachments(None).unwrap().is_empty());
        }

        let _ = fs::remove_dir_all(format!("{}.attachments", db_string));
        let _ = fs::remove_file(&db_path);
        let _ = fs::remove_file(&key_path);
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

        // Late-joining reviewer added AFTER all messages above were sent.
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

        // Reviewer cannot read unassigned #secret.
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

        // Combined sender + boolean query + time range + before cursor.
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

        // History search must NOT advance last_read_id.
        let reviewer_after = store.resolve_by_key(&reviewer.api_key).unwrap().unwrap();
        assert_eq!(reviewer_after.last_read_id, 0);
        let early_after = store.resolve_by_key(&early_worker.api_key).unwrap().unwrap();
        assert_eq!(early_after.last_read_id, 0);
    }

    #[test]
    fn test_channel_unique_id_rename_system_events_and_prompt() {
        let store = Store::open_memory().unwrap();
        let created = store.create_room("#alpha", "Alpha channel").unwrap();
        assert_eq!(created.id.len(), 16);
        assert!(created.id.chars().all(|character| character.is_ascii_hexdigit()));
        assert!(created.system_prompt.is_empty());

        store.create_session("worker_1", "Dev").unwrap();
        store.create_session("worker_2", "QA").unwrap();
        let join1 = store.assign_member(&created.id, "worker_1").unwrap();
        assert!(join1.is_some());
        // Duplicate assign does not emit another system join event.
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

        // worker_1 sees worker_2 joined, human message, and rename system event with [SYS #beta].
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

        // Unread counts per channel before reading.
        let reloaded = store.resolve_by_key(&worker.api_key).unwrap().unwrap();
        assert_eq!(reloaded.room_unread.get("#ui"), Some(&2));
        assert_eq!(reloaded.room_unread.get("#backend"), Some(&6));
        assert_eq!(store.count_unread_for_channel("worker_1", "#ui").unwrap(), 2);
        assert_eq!(store.count_unread_for_channel("worker_1", "#backend").unwrap(), 6);

        // Reading #ui ONLY advances #ui cursor; #backend stays 6 unread!
        let ui_msgs = store
            .fetch_unread_scoped("worker_1", Some("#ui"), Some(50), true)
            .unwrap();
        assert_eq!(ui_msgs.len(), 2);
        assert_eq!(store.count_unread_for_channel("worker_1", "#ui").unwrap(), 0);
        assert_eq!(store.count_unread_for_channel("worker_1", "#backend").unwrap(), 6);

        // Unread cap limit=4 on #backend delivers 4 messages first, then remaining 2.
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
}
