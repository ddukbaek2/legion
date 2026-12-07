use chrono::Utc;
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

#[derive(Debug)]
pub enum StoreError {
    Validation(String),
    NotFound(String),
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
pub struct Store {
    connection: Arc<Mutex<Connection>>,
}

impl Store {
    pub fn open(path: &str) -> StoreResult<Self> {
        let mut connection = Connection::open(path)?;
        connection.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA busy_timeout = 5000;
             PRAGMA foreign_keys = ON;",
        )?;

        if Self::needs_v1_migration(&connection)? {
            Self::migrate_v1_to_v2(&mut connection)?;
        }
        else {
            Self::ensure_v2_schema(&connection)?;
        }

        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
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

    fn needs_v1_migration(connection: &Connection) -> rusqlite::Result<bool> {
        let mut statement = connection.prepare("PRAGMA table_info(sessions)")?;
        let column_rows = statement.query_map([], |row| row.get::<_, String>(1))?;
        let mut columns = Vec::new();
        for row_result in column_rows {
            columns.push(row_result?);
        }
        if columns.is_empty() {
            return Ok(false);
        }
        let has_api_key = columns.iter().any(|column| column == "api_key");
        Ok(!has_api_key)
    }

    fn migrate_v1_to_v2(connection: &mut Connection) -> rusqlite::Result<()> {
        struct LegacySession {
            id: String,
            role: String,
            groups_csv: String,
            last_read_id: i64,
            last_seen: String,
        }

        let legacy_sessions: Vec<LegacySession> = {
            let mut statement = connection.prepare(
                "SELECT id, role, groups, last_read_id, last_seen FROM sessions",
            )?;
            let rows = statement.query_map([], |row| {
                Ok(LegacySession {
                    id: row.get(0)?,
                    role: row.get(1)?,
                    groups_csv: row.get(2)?,
                    last_read_id: row.get(3)?,
                    last_seen: row.get(4)?,
                })
            })?;
            let mut collected = Vec::new();
            for row_result in rows {
                collected.push(row_result?);
            }
            collected
        };

        let now = Utc::now().to_rfc3339();
        let transaction = connection.transaction()?;
        transaction.execute_batch(
            "DROP TABLE sessions;
             CREATE TABLE sessions (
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
        )?;

        transaction.execute(
            "INSERT OR IGNORE INTO rooms (name, description, created_at) VALUES ('#all', '전체 공용 방', ?1)",
            params![now],
        )?;

        for legacy in legacy_sessions {
            let generated_key = generate_api_key();
            transaction.execute(
                "INSERT INTO sessions (id, api_key, role, last_read_id, last_seen)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    legacy.id,
                    generated_key,
                    legacy.role,
                    legacy.last_read_id,
                    legacy.last_seen
                ],
            )?;
            transaction.execute(
                "INSERT OR IGNORE INTO room_members (room_name, session_id) VALUES ('#all', ?1)",
                params![legacy.id],
            )?;

            for raw_group in legacy.groups_csv.split(',') {
                if let Some(normalized_room) = normalize_room(raw_group) {
                    transaction.execute(
                        "INSERT OR IGNORE INTO rooms (name, description, created_at) VALUES (?1, '', ?2)",
                        params![normalized_room, now],
                    )?;
                    transaction.execute(
                        "INSERT OR IGNORE INTO room_members (room_name, session_id) VALUES (?1, ?2)",
                        params![normalized_room, legacy.id],
                    )?;
                }
            }
        }

        transaction.commit()?;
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

        Ok(self.get_session_locked(&connection, trimmed_new_id)?)
    }

    pub fn delete_session(&self, session_id: &str) -> StoreResult<()> {
        let connection = self.connection.lock().unwrap();
        connection.execute("DELETE FROM sessions WHERE id = ?1", params![session_id])?;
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
        Ok(MessageRecord {
            id,
            sender: sender.to_string(),
            target: target.to_string(),
            payload: payload.to_string(),
            created_at: now,
        })
    }

    /// Strict server-side room isolation:
    /// Only returns DM to `session_id`, messages in rooms assigned by human, or `*` broadcast (excluding own echo).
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
        Ok(trimmed_user.to_string())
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
        let store = Store::open(":memory:").unwrap();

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

        assert_eq!(
            format_session_line(&updated),
            "claude_ui(Frontend)[]"
        );

        let no_role = store.create_session("worker_1", "").unwrap();
        assert_eq!(format_session_line(&no_role), "worker_1[]");
    }

    #[test]
    fn test_room_isolation_assign_and_unassign() {
        let store = Store::open(":memory:").unwrap();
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
        let store = Store::open(":memory:").unwrap();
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
        assert_eq!(format_wire_lines(&consumed), "#1 human>#all:msg1\n#2 human>#all:msg2\n#3 human>#all:msg3");

        let empty_after = store.fetch_unread("gemini_plan", true).unwrap();
        assert!(empty_after.is_empty());
        assert_eq!(format_wire_lines(&empty_after), "EMPTY");
    }

    #[test]
    fn test_v1_to_v2_schema_migration() {
        let temp_path = std::env::temp_dir().join(format!("legion_v1_mig_{}.db", Uuid::new_v4()));
        let path_string = temp_path.to_string_lossy().to_string();

        {
            let legacy_connection = Connection::open(&path_string).unwrap();
            legacy_connection
                .execute_batch(
                    "CREATE TABLE sessions (
                         id TEXT PRIMARY KEY,
                         role TEXT NOT NULL DEFAULT '',
                         groups TEXT NOT NULL DEFAULT '#all',
                         last_read_id INTEGER NOT NULL DEFAULT 0,
                         last_seen TEXT NOT NULL
                     );
                     CREATE TABLE messages (
                         id INTEGER PRIMARY KEY AUTOINCREMENT,
                         sender TEXT NOT NULL,
                         target TEXT NOT NULL,
                         payload TEXT NOT NULL,
                         created_at TEXT NOT NULL
                     );",
                )
                .unwrap();
            legacy_connection
                .execute(
                    "INSERT INTO sessions (id, role, groups, last_read_id, last_seen)
                     VALUES ('claude_ui', 'UI', '#all,#ui', 1, '2026-01-01T00:00:00Z')",
                    [],
                )
                .unwrap();
            legacy_connection
                .execute(
                    "INSERT INTO messages (sender, target, payload, created_at)
                     VALUES ('human', '#all', 'old msg', '2026-01-01T00:00:00Z'),
                            ('human', '#ui', 'new ui msg', '2026-01-01T00:01:00Z')",
                    [],
                )
                .unwrap();
        }

        let store = Store::open(&path_string).unwrap();
        let sessions = store.list_sessions().unwrap();
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].id, "claude_ui");
        assert!(sessions[0].api_key.starts_with("lg_"));
        assert_eq!(sessions[0].last_read_id, 1);
        assert_eq!(
            sessions[0].rooms,
            vec!["#all".to_string(), "#ui".to_string()]
        );

        let unread = store.fetch_unread("claude_ui", true).unwrap();
        assert_eq!(unread.len(), 1);
        assert_eq!(unread[0].payload, "new ui msg");

        drop(store);
        let _ = std::fs::remove_file(&temp_path);
        let _ = std::fs::remove_file(format!("{}-wal", path_string));
        let _ = std::fs::remove_file(format!("{}-shm", path_string));
    }

    #[test]
    fn test_update_session_rename_and_role_preserves_key_and_rooms() {
        let store = Store::open(":memory:").unwrap();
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
        let store = Store::open(":memory:").unwrap();
        assert_eq!(store.get_server_user().unwrap(), "human");

        assert!(matches!(
            store.set_server_user("   ").unwrap_err(),
            StoreError::Validation(_)
        ));

        let updated = store.set_server_user("  바닐라펀치  ").unwrap();
        assert_eq!(updated, "바닐라펀치");
        assert_eq!(store.get_server_user().unwrap(), "바닐라펀치");
    }
}
