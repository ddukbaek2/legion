use aes_gcm::aead::{Aead, AeadCore, KeyInit, OsRng};
use aes_gcm::{Aes256Gcm, Key, Nonce};
use chrono::Utc;
use rusqlite::ffi;
use rusqlite::serialize::OwnedData;
use rusqlite::{params, Connection, DatabaseName};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::ptr::NonNull;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

const DB_MAGIC: &[u8; 6] = b"LGNDB1";
const NONCE_LEN: usize = 12;

#[derive(Debug)]
pub enum StoreError {
    Validation(String),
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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoomInfo {
    pub name: String,
    pub description: String,
    pub members: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MessageRecord {
    pub id: i64,
    pub sender: String,
    pub target: String,
    pub payload: String,
    pub created_at: String,
}

#[derive(Clone)]
struct PersistenceConfig {
    db_path: PathBuf,
    key: [u8; 32],
}

#[derive(Clone)]
pub struct Store {
    connection: Arc<Mutex<Connection>>,
    persistence: Option<PersistenceConfig>,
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
        })
    }

    pub fn open_encrypted(db_path: &str, key_path: &str) -> StoreResult<Self> {
        let key_file_path = PathBuf::from(key_path);
        let db_file_path = PathBuf::from(db_path);
        let key = load_or_create_key(&key_file_path)?;
        let persistence = PersistenceConfig {
            db_path: db_file_path.clone(),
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
        })
    }

    fn ensure_v2_schema(connection: &Connection) -> rusqlite::Result<()> {
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS sessions (
                 id TEXT PRIMARY KEY,
                 api_key TEXT UNIQUE NOT NULL,
                 role TEXT NOT NULL DEFAULT '',
                 last_read_id INTEGER NOT NULL DEFAULT 0,
                 last_seen TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS rooms (
                 name TEXT PRIMARY KEY,
                 description TEXT NOT NULL DEFAULT '',
                 created_at TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS room_members (
                 room_name TEXT NOT NULL,
                 session_id TEXT NOT NULL,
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
             CREATE INDEX IF NOT EXISTS idx_messages_target ON messages(target);",
        )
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

    pub fn update_session(
        &self,
        current_id: &str,
        new_raw_id: &str,
        new_role: &str,
    ) -> StoreResult<SessionInfo> {
        let trimmed_current_id = current_id.trim();
        let trimmed_new_id = new_raw_id.trim();
        let trimmed_role = new_role.trim();
        if trimmed_new_id.is_empty() {
            return Err(StoreError::Validation(
                "session id cannot be empty".to_string(),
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

        if trimmed_new_id == trimmed_current_id {
            let now = Utc::now().to_rfc3339();
            connection.execute(
                "UPDATE sessions SET role = ?1, last_seen = ?2 WHERE id = ?3",
                params![trimmed_role, now, trimmed_current_id],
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

        let transaction = connection.transaction()?;
        transaction.execute(
            "DELETE FROM sessions WHERE id = ?1",
            params![trimmed_current_id],
        )?;
        transaction.execute(
            "INSERT INTO sessions (id, api_key, role, last_read_id, last_seen)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                trimmed_new_id,
                existing.api_key,
                trimmed_role,
                existing.last_read_id,
                existing.last_seen
            ],
        )?;
        for room_name in &existing.rooms {
            transaction.execute(
                "INSERT OR IGNORE INTO room_members (room_name, session_id) VALUES (?1, ?2)",
                params![room_name, trimmed_new_id],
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
        let (resolved_id, api_key, role, last_read_id, last_seen): (
            String,
            String,
            String,
            i64,
            String,
        ) = connection.query_row(
            "SELECT id, api_key, role, last_read_id, last_seen FROM sessions WHERE id = ?1",
            params![session_id],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )?;
        let rooms = self.session_rooms_locked(connection, &resolved_id)?;
        Ok(SessionInfo {
            id: resolved_id,
            api_key,
            role,
            rooms,
            last_read_id,
            last_seen,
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

    pub fn list_sessions(&self) -> StoreResult<Vec<SessionInfo>> {
        let connection = self.connection.lock().unwrap();
        let mut statement = connection.prepare(
            "SELECT id, api_key, role, last_read_id, last_seen FROM sessions ORDER BY id ASC",
        )?;
        let rows = statement.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, String>(4)?,
            ))
        })?;
        let mut sessions = Vec::new();
        for row_result in rows {
            let (id, api_key, role, last_read_id, last_seen) = row_result?;
            let rooms = self.session_rooms_locked(&connection, &id)?;
            sessions.push(SessionInfo {
                id,
                api_key,
                role,
                rooms,
                last_read_id,
                last_seen,
            });
        }
        Ok(sessions)
    }

    pub fn create_room(&self, raw_name: &str, description: &str) -> StoreResult<RoomInfo> {
        let Some(name) = normalize_room(raw_name) else {
            return Err(StoreError::Validation(
                "room name cannot be empty".to_string(),
            ));
        };
        let connection = self.connection.lock().unwrap();
        let now = Utc::now().to_rfc3339();
        connection.execute(
            "INSERT INTO rooms (name, description, created_at) VALUES (?1, ?2, ?3)
             ON CONFLICT(name) DO UPDATE SET description = excluded.description",
            params![name, description.trim(), now],
        )?;
        self.persist_locked(&connection)?;
        Ok(self.get_room_locked(&connection, &name)?)
    }

    pub fn delete_room(&self, raw_name: &str) -> StoreResult<()> {
        let Some(name) = normalize_room(raw_name) else {
            return Err(StoreError::Validation(
                "room name cannot be empty".to_string(),
            ));
        };
        let connection = self.connection.lock().unwrap();
        connection.execute("DELETE FROM rooms WHERE name = ?1", params![name])?;
        self.persist_locked(&connection)?;
        Ok(())
    }

    fn get_room_locked(&self, connection: &Connection, name: &str) -> rusqlite::Result<RoomInfo> {
        let (room_name, description): (String, String) = connection.query_row(
            "SELECT name, description FROM rooms WHERE name = ?1",
            params![name],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let mut statement = connection.prepare(
            "SELECT session_id FROM room_members WHERE room_name = ?1 ORDER BY session_id ASC",
        )?;
        let members: rusqlite::Result<Vec<String>> =
            statement.query_map(params![room_name], |row| row.get(0))?.collect();
        Ok(RoomInfo {
            name: room_name,
            description,
            members: members?,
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

    pub fn assign_member(&self, raw_room: &str, session_id: &str) -> StoreResult<()> {
        let Some(room) = normalize_room(raw_room) else {
            return Err(StoreError::Validation(
                "room name cannot be empty".to_string(),
            ));
        };
        let trimmed_session = session_id.trim();
        if trimmed_session.is_empty() {
            return Err(StoreError::Validation(
                "session id cannot be empty".to_string(),
            ));
        }
        let connection = self.connection.lock().unwrap();
        connection.execute(
            "INSERT OR IGNORE INTO room_members (room_name, session_id) VALUES (?1, ?2)",
            params![room, trimmed_session],
        )?;
        self.persist_locked(&connection)?;
        Ok(())
    }

    pub fn unassign_member(&self, raw_room: &str, session_id: &str) -> StoreResult<()> {
        let Some(room) = normalize_room(raw_room) else {
            return Err(StoreError::Validation(
                "room name cannot be empty".to_string(),
            ));
        };
        let connection = self.connection.lock().unwrap();
        connection.execute(
            "DELETE FROM room_members WHERE room_name = ?1 AND session_id = ?2",
            params![room, session_id.trim()],
        )?;
        self.persist_locked(&connection)?;
        Ok(())
    }

    pub fn insert_message(
        &self,
        sender: &str,
        target: &str,
        payload: &str,
    ) -> StoreResult<MessageRecord> {
        let connection = self.connection.lock().unwrap();
        let now = Utc::now().to_rfc3339();
        connection.execute(
            "INSERT INTO messages (sender, target, payload, created_at) VALUES (?1, ?2, ?3, ?4)",
            params![sender, target, payload, now],
        )?;
        let id = connection.last_insert_rowid();
        self.persist_locked(&connection)?;
        Ok(MessageRecord {
            id,
            sender: sender.to_string(),
            target: target.to_string(),
            payload: payload.to_string(),
            created_at: now,
        })
    }

    /// Strict server-side room isolation:
    /// Only returns DM to `session_id`, messages in rooms assigned by human, or `*` broadcast
    /// when the session is assigned to at least one room (excluding own echo).
    pub fn fetch_unread(
        &self,
        session_id: &str,
        advance_cursor: bool,
    ) -> StoreResult<Vec<MessageRecord>> {
        let connection = self.connection.lock().unwrap();
        let session = self.get_session_locked(&connection, session_id)?;

        let mut statement = connection.prepare(
            "SELECT id, sender, target, payload, created_at
             FROM messages WHERE id > ?1 ORDER BY id ASC",
        )?;
        let rows = statement.query_map(params![session.last_read_id], |row| {
            Ok(MessageRecord {
                id: row.get(0)?,
                sender: row.get(1)?,
                target: row.get(2)?,
                payload: row.get(3)?,
                created_at: row.get(4)?,
            })
        })?;

        let mut matched = Vec::new();
        let mut max_seen_id = session.last_read_id;

        for row_result in rows {
            let message = row_result?;
            if message.id > max_seen_id {
                max_seen_id = message.id;
            }
            let is_assigned = !session.rooms.is_empty();
            let is_direct_message = message.target == session.id;
            let is_room = message.target.starts_with('#')
                && session.rooms.iter().any(|room| room == &message.target)
                && message.sender != session.id;
            let is_broadcast =
                is_assigned && message.target == "*" && message.sender != session.id;

            if is_direct_message || is_room || is_broadcast {
                matched.push(message);
            }
        }

        if advance_cursor && max_seen_id > session.last_read_id {
            let now = Utc::now().to_rfc3339();
            connection.execute(
                "UPDATE sessions SET last_read_id = ?1, last_seen = ?2 WHERE id = ?3",
                params![max_seen_id, now, session_id],
            )?;
            self.persist_locked(&connection)?;
        }

        Ok(matched)
    }

    pub fn recent_logs(&self, limit: i64, after_id: i64) -> StoreResult<Vec<MessageRecord>> {
        let connection = self.connection.lock().unwrap();
        if after_id > 0 {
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
                })
            })?;
            let collected: rusqlite::Result<Vec<MessageRecord>> = rows.collect();
            return Ok(collected?);
        }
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
            })
        })?;
        let collected: rusqlite::Result<Vec<MessageRecord>> = rows.collect();
        Ok(collected?)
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
        let temporary_password = format!("lgpw_{}", &hex_suffix[..12]);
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
    let raw = Uuid::new_v4().simple().to_string();
    format!("lg_{}", &raw[..16])
}

pub fn normalize_room(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let stripped = trimmed.trim_start_matches('#').trim();
    if stripped.is_empty() {
        return None;
    }
    Some(format!("#{}", stripped))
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
            format!("#{} {}>{}:{}", message.id, message.sender, message.target, escaped)
        })
        .collect::<Vec<_>>()
        .join("\n")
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
        assert!(created.api_key.starts_with("lg_"));
        assert!(created.rooms.is_empty());

        let resolved = store.resolve_by_key(&created.api_key).unwrap().unwrap();
        assert_eq!(resolved.id, "claude_ui");
        assert_eq!(resolved.role, "UI");

        let missing = store.resolve_by_key("lg_invalid_key").unwrap();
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
            "#1 human>#all:msg1\n#2 human>#all:msg2\n#3 human>#all:msg3"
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
        assert_eq!(logs[0].sender, "claude_hud");
        assert_eq!(logs[1].target, "claude_hud");
    }

    #[test]
    fn test_server_user_setting() {
        let store = Store::open_memory().unwrap();
        assert_eq!(store.get_server_user().unwrap(), "human");

        assert!(matches!(
            store.set_server_user("   ").unwrap_err(),
            StoreError::Validation(_)
        ));

        let updated = store.set_server_user("  바닐라펀치  ").unwrap();
        assert_eq!(updated, "바닐라펀치");
        assert_eq!(store.get_server_user().unwrap(), "바닐라펀치");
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
            store.set_server_user("바닐라펀치").unwrap();
            store.set_server_password("initial-pass-123").unwrap();
            store.create_session("claude_ui", "UI").unwrap();
            store.create_room("#개발", "Dev room").unwrap();
            store.assign_member("#개발", "claude_ui").unwrap();
            store
                .insert_message("바닐라펀치", "#개발", "secret-message-payload")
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
            assert_eq!(reopened.get_server_user().unwrap(), "바닐라펀치");
            assert_eq!(
                reopened.get_server_password().unwrap().as_deref(),
                Some("initial-pass-123")
            );
            let sessions = reopened.list_sessions().unwrap();
            assert_eq!(sessions.len(), 1);
            assert_eq!(sessions[0].rooms, vec!["#개발".to_string()]);
            let logs = reopened.recent_logs(10, 0).unwrap();
            assert_eq!(logs.len(), 1);
            assert_eq!(logs[0].payload, "secret-message-payload");

            reset_password = reopened.reset_server_password_random().unwrap();
            assert!(reset_password.starts_with("lgpw_"));
            assert_ne!(reset_password, "initial-pass-123");
        }

        {
            let after_reset = Store::open_encrypted(&db_string, &key_string).unwrap();
            assert_eq!(
                after_reset.get_server_password().unwrap().as_deref(),
                Some(reset_password.as_str())
            );
            assert_eq!(after_reset.get_server_user().unwrap(), "바닐라펀치");
            assert_eq!(after_reset.recent_logs(10, 0).unwrap().len(), 1);
        }

        let _ = fs::remove_file(&db_path);
        let _ = fs::remove_file(&key_path);
        let _ = fs::remove_file(&wrong_key_path);
    }
}
