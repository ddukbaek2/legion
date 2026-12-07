use chrono::Utc;
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionInfo {
    pub id: String,
    pub role: String,
    pub groups: Vec<String>,
    pub last_read_id: i64,
    pub last_seen: String,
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
    conn: Arc<Mutex<Connection>>,
}

impl Store {
    pub fn open(path: &str) -> rusqlite::Result<Self> {
        let conn = Connection::open(path)?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE IF NOT EXISTS sessions (
                 id TEXT PRIMARY KEY,
                 role TEXT NOT NULL DEFAULT '',
                 groups TEXT NOT NULL DEFAULT '#all',
                 last_read_id INTEGER NOT NULL DEFAULT 0,
                 last_seen TEXT NOT NULL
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
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    pub fn register_session(&self, id: &str, role: &str, groups: &[String]) -> rusqlite::Result<SessionInfo> {
        let conn = self.conn.lock().unwrap();
        let now = Utc::now().to_rfc3339();
        let normalized = normalize_groups(groups);
        let groups_csv = normalized.join(",");

        let existing: Option<i64> = conn
            .query_row(
                "SELECT last_read_id FROM sessions WHERE id = ?1",
                params![id],
                |r| r.get(0),
            )
            .ok();

        let last_read_id = existing.unwrap_or(0);

        conn.execute(
            "INSERT INTO sessions (id, role, groups, last_read_id, last_seen)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(id) DO UPDATE SET
               role = CASE WHEN excluded.role != '' THEN excluded.role ELSE sessions.role END,
               groups = CASE WHEN excluded.groups != '' THEN excluded.groups ELSE sessions.groups END,
               last_seen = excluded.last_seen",
            params![id, role, groups_csv, last_read_id, now],
        )?;

        self.get_session_locked(&conn, id)
    }

    fn get_session_locked(&self, conn: &Connection, id: &str) -> rusqlite::Result<SessionInfo> {
        conn.query_row(
            "SELECT id, role, groups, last_read_id, last_seen FROM sessions WHERE id = ?1",
            params![id],
            |row| {
                let g_str: String = row.get(2)?;
                Ok(SessionInfo {
                    id: row.get(0)?,
                    role: row.get(1)?,
                    groups: parse_groups(&g_str),
                    last_read_id: row.get(3)?,
                    last_seen: row.get(4)?,
                })
            },
        )
    }

    pub fn ensure_session(&self, id: &str) -> rusqlite::Result<SessionInfo> {
        let conn = self.conn.lock().unwrap();
        if let Ok(info) = self.get_session_locked(&conn, id) {
            let now = Utc::now().to_rfc3339();
            let _ = conn.execute(
                "UPDATE sessions SET last_seen = ?1 WHERE id = ?2",
                params![now, id],
            );
            return Ok(info);
        }
        drop(conn);
        self.register_session(id, "", &["#all".to_string()])
    }

    pub fn list_sessions(&self) -> rusqlite::Result<Vec<SessionInfo>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT id, role, groups, last_read_id, last_seen FROM sessions ORDER BY id ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            let g_str: String = row.get(2)?;
            Ok(SessionInfo {
                id: row.get(0)?,
                role: row.get(1)?,
                groups: parse_groups(&g_str),
                last_read_id: row.get(3)?,
                last_seen: row.get(4)?,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn insert_message(&self, sender: &str, target: &str, payload: &str) -> rusqlite::Result<MessageRecord> {
        let _ = self.ensure_session(sender);
        let conn = self.conn.lock().unwrap();
        let now = Utc::now().to_rfc3339();
        conn.execute(
            "INSERT INTO messages (sender, target, payload, created_at) VALUES (?1, ?2, ?3, ?4)",
            params![sender, target, payload, now],
        )?;
        let id = conn.last_insert_rowid();
        Ok(MessageRecord {
            id,
            sender: sender.to_string(),
            target: target.to_string(),
            payload: payload.to_string(),
            created_at: now,
        })
    }

    /// Fetch unread messages strictly isolated to:
    /// 1) Direct messages targeted to `session_id`
    /// 2) Group messages (`#group`) where `session_id` is a member (excluding own echo)
    /// 3) Global broadcast (`*`) (excluding own echo)
    pub fn fetch_unread(&self, session_id: &str, advance_cursor: bool) -> rusqlite::Result<Vec<MessageRecord>> {
        let session = self.ensure_session(session_id)?;
        let conn = self.conn.lock().unwrap();

        let mut stmt = conn.prepare(
            "SELECT id, sender, target, payload, created_at
             FROM messages
             WHERE id > ?1
             ORDER BY id ASC",
        )?;
        let rows = stmt.query_map(params![session.last_read_id], |row| {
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

        for r in rows {
            let msg = r?;
            if msg.id > max_seen_id {
                max_seen_id = msg.id;
            }
            let is_dm = msg.target == session.id;
            let is_group = msg.target.starts_with('#')
                && session.groups.iter().any(|g| g == &msg.target)
                && msg.sender != session.id;
            let is_broadcast = msg.target == "*" && msg.sender != session.id;

            if is_dm || is_group || is_broadcast {
                matched.push(msg);
            }
        }

        if advance_cursor && max_seen_id > session.last_read_id {
            let now = Utc::now().to_rfc3339();
            conn.execute(
                "UPDATE sessions SET last_read_id = ?1, last_seen = ?2 WHERE id = ?3",
                params![max_seen_id, now, session_id],
            )?;
        }

        Ok(matched)
    }

    pub fn ack_cursor(&self, session_id: &str, cursor_id: i64) -> rusqlite::Result<()> {
        let conn = self.conn.lock().unwrap();
        let now = Utc::now().to_rfc3339();
        conn.execute(
            "UPDATE sessions SET last_read_id = MAX(last_read_id, ?1), last_seen = ?2 WHERE id = ?3",
            params![cursor_id, now, session_id],
        )?;
        Ok(())
    }

    pub fn recent_logs(&self, limit: i64, after_id: i64) -> rusqlite::Result<Vec<MessageRecord>> {
        let conn = self.conn.lock().unwrap();
        if after_id > 0 {
            let mut stmt = conn.prepare(
                "SELECT id, sender, target, payload, created_at
                 FROM messages WHERE id > ?1 ORDER BY id ASC LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![after_id, limit], |row| {
                Ok(MessageRecord {
                    id: row.get(0)?,
                    sender: row.get(1)?,
                    target: row.get(2)?,
                    payload: row.get(3)?,
                    created_at: row.get(4)?,
                })
            })?;
            return rows.collect();
        }
        let mut stmt = conn.prepare(
            "SELECT id, sender, target, payload, created_at
             FROM (SELECT * FROM messages ORDER BY id DESC LIMIT ?1)
             ORDER BY id ASC",
        )?;
        let rows = stmt.query_map(params![limit], |row| {
            Ok(MessageRecord {
                id: row.get(0)?,
                sender: row.get(1)?,
                target: row.get(2)?,
                payload: row.get(3)?,
                created_at: row.get(4)?,
            })
        })?;
        rows.collect()
    }
}

pub fn format_wire_lines(msgs: &[MessageRecord]) -> String {
    if msgs.is_empty() {
        return "EMPTY".to_string();
    }
    msgs.iter()
        .map(|m| {
            let escaped = m.payload.replace('\r', "").replace('\n', "\\n");
            format!("#{} {}>{}:{}", m.id, m.sender, m.target, escaped)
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
        .map(|s| {
            let role = if s.role.is_empty() { "" } else { &s.role };
            let grps = s.groups.join(",");
            if role.is_empty() {
                format!("{}[{}]", s.id, grps)
            } else {
                format!("{}({})[{}]", s.id, role, grps)
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn normalize_groups(groups: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    for g in groups {
        let trimmed = g.trim();
        if trimmed.is_empty() {
            continue;
        }
        let val = if trimmed.starts_with('#') {
            trimmed.to_string()
        } else {
            format!("#{}", trimmed)
        };
        if !out.contains(&val) {
            out.push(val);
        }
    }
    if out.is_empty() {
        out.push("#all".to_string());
    }
    out
}

fn parse_groups(csv: &str) -> Vec<String> {
    let parts: Vec<String> = csv
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    normalize_groups(&parts)
}
