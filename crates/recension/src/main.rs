use aes_gcm::aead::{Aead, AeadCore, KeyInit, OsRng};
use aes_gcm::{Aes256Gcm, Key, Nonce};
use chrono::{Local, Utc};
use clap::Parser;
use rusqlite::ffi;
use rusqlite::serialize::OwnedData;
use rusqlite::{params, Connection, DatabaseName};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::ptr::NonNull;
use uuid::Uuid;

const DB_MAGIC: &[u8; 6] = b"LGNDB1";
const SEGMENT_MAGIC: &[u8; 6] = b"LGNLG1";
const SQLITE_HEADER_MAGIC: &[u8; 16] = b"SQLite format 3\0";
const NONCE_LEN: usize = 12;
const AES_GCM_TAG_LEN: usize = 16;
const TARGET_SCHEMA_VERSION: &str = env!("CARGO_PKG_VERSION");
const TARGET_GENERATION: u32 = 7;

/// Explicit mapping from every released version up to `0.3.7` to its SQLite schema generation.
const VERSION_GENERATIONS: &[(&str, u32)] = &[
    ("0.0.1", 1),
    ("0.1.0", 2),
    ("0.2.0", 3),
    ("0.2.1", 3),
    ("0.3.0", 4),
    ("0.3.1", 4),
    ("0.3.2", 4),
    ("0.3.3", 4),
    ("0.3.4", 5),
    ("0.3.5", 6),
    ("0.3.6", 7),
    ("0.3.7", 7),
    ("0.3.8", 7),
    ("0.3.9", 7),
    ("0.3.10", 7),
    ("0.3.11", 7),
    ("0.3.12", 7),
    ("0.3.13", 7),
    ("0.3.14", 7),
];

#[derive(Parser)]
#[command(
    name = "recension",
    version,
    about = "Standalone schema migrator for encrypted Legion databases"
)]
struct MigratorCli {
    /// Encrypted Legion data directory path
    #[arg(long = "data-dir", env = "LEGION_DATA_DIR", default_value = "data")]
    data_dir: String,

    /// Separate 256-bit DB encryption key file path (defaults to <data-dir>/legion.key)
    #[arg(long = "key-file", env = "LEGION_KEY_FILE")]
    key_file: Option<String>,

    /// Inspect detected database generation and planned migration steps without modifying disk
    #[arg(long, default_value_t = false)]
    check: bool,

    /// Override target schema version (supports explicit downgrades such as 0.3.5 or 0.3.4)
    #[arg(long = "target-version")]
    target_version: Option<String>,

    /// Automatically accept the downgrade data-loss warning without interactive confirmation
    #[arg(short = 'y', long = "yes", default_value_t = false)]
    yes: bool,
}

#[derive(Debug)]
enum MigratorError {
    Message(String),
    Io(std::io::Error),
    Sqlite(rusqlite::Error),
}

impl fmt::Display for MigratorError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Message(text) => write!(formatter, "{}", text),
            Self::Io(error) => write!(formatter, "IO error: {}", error),
            Self::Sqlite(error) => write!(formatter, "SQLite error: {}", error),
        }
    }
}

impl std::error::Error for MigratorError {}

impl From<std::io::Error> for MigratorError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<rusqlite::Error> for MigratorError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sqlite(error)
    }
}

type MigratorResult<T> = Result<T, MigratorError>;

fn is_false(value: &bool) -> bool {
    !*value
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredMessage {
    pub id: i64,
    pub sender: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_id: Option<String>,
    pub target: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_id: Option<String>,
    pub payload: String,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub file_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<i64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub call_targets: Vec<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub call_all: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub no_reply: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct MigrationReport {
    detected_generation: u32,
    detected_label: String,
    target_generation: u32,
    target_version: String,
    backup_path: Option<PathBuf>,
    migrated: bool,
    downgraded: bool,
}

fn parse_semver(raw: &str) -> Option<(u64, u64, u64)> {
    let trimmed = raw.trim().trim_start_matches(['v', 'V']);
    let core = trimmed.split(['-', '+']).next().unwrap_or("");
    let parts: Vec<&str> = core.split('.').collect();
    if parts.len() != 3 {
        return None;
    }
    Some((
        parts[0].parse().ok()?,
        parts[1].parse().ok()?,
        parts[2].parse().ok()?,
    ))
}

fn generation_for_version(version: &str) -> Option<u32> {
    let normalized = version.trim().trim_start_matches(['v', 'V']);
    VERSION_GENERATIONS
        .iter()
        .find(|(candidate, _)| *candidate == normalized)
        .map(|(_, gen)| *gen)
}

fn bytes_to_hex(bytes: &[u8]) -> String {
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push_str(&format!("{:02x}", byte));
    }
    output
}

fn decode_hex_key(raw: &str) -> MigratorResult<[u8; 32]> {
    let trimmed = raw.trim();
    if trimmed.len() != 64 {
        return Err(MigratorError::Message(
            "encryption key must be 64 hex characters (256-bit)".to_string(),
        ));
    }
    let mut key = [0u8; 32];
    for index in 0..32 {
        let pair = &trimmed[index * 2..index * 2 + 2];
        key[index] = u8::from_str_radix(pair, 16)
            .map_err(|_| MigratorError::Message("invalid hex character in key file".to_string()))?;
    }
    Ok(key)
}

fn load_existing_key(key_path: &Path) -> MigratorResult<[u8; 32]> {
    if !key_path.exists() {
        return Err(MigratorError::Message(format!(
            "encryption key file not found: {}",
            key_path.display()
        )));
    }
    let key_text = fs::read_to_string(key_path)?;
    decode_hex_key(&key_text)
}

fn load_or_create_key(key_path: &Path) -> MigratorResult<[u8; 32]> {
    if key_path.exists() {
        return load_existing_key(key_path);
    }
    let generated_key = Aes256Gcm::generate_key(&mut OsRng);
    let mut key_bytes = [0u8; 32];
    key_bytes.copy_from_slice(generated_key.as_slice());
    if let Some(parent) = key_path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    fs::write(key_path, format!("{}\n", bytes_to_hex(&key_bytes)))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(key_path, fs::Permissions::from_mode(0o600));
    }
    Ok(key_bytes)
}

fn decrypt_database_bytes(key: &[u8; 32], encrypted_bytes: &[u8]) -> MigratorResult<Vec<u8>> {
    let header_length = DB_MAGIC.len() + NONCE_LEN;
    if encrypted_bytes.len() < header_length {
        return Err(MigratorError::Message(
            "database file is too small or corrupted".to_string(),
        ));
    }
    if &encrypted_bytes[..DB_MAGIC.len()] != DB_MAGIC {
        return Err(MigratorError::Message(
            "unrecognized database format (expected LGNDB1 header)".to_string(),
        ));
    }
    let nonce = Nonce::from_slice(&encrypted_bytes[DB_MAGIC.len()..header_length]);
    let ciphertext = &encrypted_bytes[header_length..];
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
    cipher.decrypt(nonce, ciphertext).map_err(|_| {
        MigratorError::Message("failed to decrypt database (wrong key or tampered file)".to_string())
    })
}

fn encrypt_database_bytes(key: &[u8; 32], plaintext: &[u8]) -> MigratorResult<Vec<u8>> {
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
    let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
    let ciphertext = cipher
        .encrypt(&nonce, plaintext)
        .map_err(|_| MigratorError::Message("failed to encrypt database".to_string()))?;
    let mut output = Vec::with_capacity(DB_MAGIC.len() + NONCE_LEN + ciphertext.len());
    output.extend_from_slice(DB_MAGIC);
    output.extend_from_slice(nonce.as_slice());
    output.extend_from_slice(&ciphertext);
    Ok(output)
}

fn deserialize_sqlite_bytes(plaintext: &[u8]) -> MigratorResult<Connection> {
    let mut connection = Connection::open_in_memory()?;
    if !plaintext.is_empty() {
        let byte_length = plaintext.len();
        let raw_pointer = unsafe { ffi::sqlite3_malloc64(byte_length as u64) } as *mut u8;
        let Some(non_null_pointer) = NonNull::new(raw_pointer) else {
            return Err(MigratorError::Message(
                "failed to allocate sqlite memory buffer".to_string(),
            ));
        };
        unsafe {
            std::ptr::copy_nonoverlapping(plaintext.as_ptr(), raw_pointer, byte_length);
        }
        let owned_data = unsafe { OwnedData::from_raw_nonnull(non_null_pointer, byte_length) };
        connection.deserialize(DatabaseName::Main, owned_data, false)?;
    }
    Ok(connection)
}

fn table_exists(connection: &Connection, table_name: &str) -> MigratorResult<bool> {
    let count: i64 = connection.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
        params![table_name],
        |row| row.get(0),
    )?;
    Ok(count > 0)
}

fn table_columns(connection: &Connection, table_name: &str) -> MigratorResult<HashSet<String>> {
    let mut statement = connection.prepare(&format!("PRAGMA table_info(\"{}\")", table_name))?;
    let rows = statement.query_map([], |row| row.get::<_, String>(1))?;
    let mut cols = HashSet::new();
    for row in rows {
        cols.insert(row?);
    }
    Ok(cols)
}

fn has_gen5_columns(connection: &Connection) -> MigratorResult<bool> {
    let agent_cols = table_columns(connection, "agents")?;
    let channel_cols = table_columns(connection, "channels")?;
    let member_cols = table_columns(connection, "channel_members")?;
    Ok(agent_cols.contains("ai_type")
        && channel_cols.contains("max_messages")
        && member_cols.contains("can_wake"))
}

fn has_gen6_columns(connection: &Connection) -> MigratorResult<bool> {
    let agent_cols = table_columns(connection, "agents")?;
    let channel_cols = table_columns(connection, "channels")?;
    let member_cols = table_columns(connection, "channel_members")?;
    Ok(agent_cols.contains("ai_type")
        && agent_cols.contains("is_active")
        && agent_cols.contains("color")
        && agent_cols.contains("scope")
        && channel_cols.contains("max_messages")
        && channel_cols.contains("color")
        && channel_cols.contains("topic")
        && channel_cols.contains("memo")
        && channel_cols.contains("avatar_updated_at")
        && member_cols.contains("can_wake")
        && member_cols.contains("is_active"))
}

fn has_gen7_columns(connection: &Connection) -> MigratorResult<bool> {
    if !table_exists(connection, "workspaces")? || !has_gen6_columns(connection)? {
        return Ok(false);
    }
    let agent_cols = table_columns(connection, "agents")?;
    let channel_cols = table_columns(connection, "channels")?;
    let file_cols = table_columns(connection, "files")?;
    Ok(agent_cols.contains("workspace_id")
        && agent_cols.contains("client_version")
        && channel_cols.contains("workspace_id")
        && file_cols.contains("workspace_id"))
}

fn detect_generation(
    connection: &Connection,
    target_version: &str,
    target_gen: u32,
) -> MigratorResult<(u32, String, Option<String>)> {
    if table_exists(connection, "settings")? {
        let schema_version: Option<String> = connection
            .query_row(
                "SELECT value FROM settings WHERE key = 'schema_version'",
                [],
                |row| row.get(0),
            )
            .ok();
        if let Some(version_str) = schema_version {
            let trimmed_ver = version_str.trim().trim_start_matches(['v', 'V']).to_string();
            if let (Some(found_ver), Some(target_ver)) =
                (parse_semver(&trimmed_ver), parse_semver(target_version))
            {
                if found_ver > target_ver {
                    let found_gen = generation_for_version(&trimmed_ver)
                        .unwrap_or_else(|| {
                            if table_exists(connection, "workspaces").unwrap_or(false) {
                                TARGET_GENERATION + 1
                            }
                            else if has_gen7_columns(connection).unwrap_or(false) {
                                TARGET_GENERATION
                            }
                            else {
                                TARGET_GENERATION + 1
                            }
                        });
                    return Ok((found_gen, format!("v{}", trimmed_ver), Some(trimmed_ver)));
                }
            }
            if let Some(mapped_gen) = generation_for_version(&trimmed_ver) {
                if mapped_gen >= TARGET_GENERATION && has_gen7_columns(connection)? {
                    return Ok((TARGET_GENERATION, format!("v{}", trimmed_ver), Some(trimmed_ver)));
                }
                else if mapped_gen < TARGET_GENERATION {
                    return Ok((mapped_gen, format!("v{}", trimmed_ver), Some(trimmed_ver)));
                }
            }
        }
    }

    if table_exists(connection, "agents")? {
        if has_gen7_columns(connection)? {
            return Ok((TARGET_GENERATION, "v0.3.6..v0.3.7 (untagged)".to_string(), None));
        }
        if has_gen6_columns(connection)? {
            return Ok((6, "v0.3.5 (untagged)".to_string(), None));
        }
        if has_gen5_columns(connection)? {
            return Ok((5, "v0.3.4 (untagged)".to_string(), None));
        }
        return Ok((4, "v0.3.0..v0.3.3".to_string(), None));
    }

    if table_exists(connection, "sessions")? {
        let session_cols = table_columns(connection, "sessions")?;
        if table_exists(connection, "attachments")? || session_cols.contains("uid") {
            return Ok((3, "v0.2.0..v0.2.1".to_string(), None));
        }
        if table_exists(connection, "rooms")? {
            return Ok((2, "v0.1.0".to_string(), None));
        }
        return Ok((1, "v0.0.1".to_string(), None));
    }

    let _ = target_gen;
    Err(MigratorError::Message(
        "unrecognized Legion SQLite schema (no known tables found)".to_string(),
    ))
}

fn normalize_channel_name(raw: &str) -> String {
    let trimmed = raw.trim().trim_start_matches('#');
    if trimmed.is_empty() {
        String::new()
    }
    else {
        format!("#{}", trimmed.to_lowercase())
    }
}

fn generate_hex_id() -> String {
    Uuid::new_v4().simple().to_string()
}

fn encode_segment_frame(key: &[u8; 32], message: &StoredMessage) -> MigratorResult<Vec<u8>> {
    let plaintext = serde_json::to_vec(message)
        .map_err(|error| MigratorError::Message(format!("serialize segment error: {}", error)))?;
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
    let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
    let ciphertext = cipher
        .encrypt(&nonce, plaintext.as_slice())
        .map_err(|_| MigratorError::Message("failed to encrypt segment frame".to_string()))?;
    let frame_body_len = NONCE_LEN + ciphertext.len();
    let frame_len_u32 = u32::try_from(frame_body_len)
        .map_err(|_| MigratorError::Message("segment frame exceeds u32".to_string()))?;
    let mut frame = Vec::with_capacity(4 + frame_body_len);
    frame.extend_from_slice(&frame_len_u32.to_le_bytes());
    frame.extend_from_slice(nonce.as_slice());
    frame.extend_from_slice(&ciphertext);
    Ok(frame)
}

fn read_segment_file(path: &Path, key: &[u8; 32]) -> MigratorResult<Vec<StoredMessage>> {
    let data = fs::read(path)?;
    if data.len() < SEGMENT_MAGIC.len() || &data[..SEGMENT_MAGIC.len()] != SEGMENT_MAGIC {
        return Err(MigratorError::Message(format!(
            "invalid segment header in {}",
            path.display()
        )));
    }
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
    let mut records = Vec::new();
    let mut offset = SEGMENT_MAGIC.len();
    while offset + 4 <= data.len() {
        let len_bytes = [
            data[offset],
            data[offset + 1],
            data[offset + 2],
            data[offset + 3],
        ];
        let frame_len = u32::from_le_bytes(len_bytes) as usize;
        let start = offset + 4;
        if frame_len < NONCE_LEN + AES_GCM_TAG_LEN || start + frame_len > data.len() {
            break;
        }
        let nonce = Nonce::from_slice(&data[start..start + NONCE_LEN]);
        let ciphertext = &data[start + NONCE_LEN..start + frame_len];
        let plaintext = cipher
            .decrypt(nonce, ciphertext)
            .map_err(|_| MigratorError::Message("failed to decrypt segment frame".to_string()))?;
        let message: StoredMessage = serde_json::from_slice(&plaintext).map_err(|error| {
            MigratorError::Message(format!("invalid segment JSON payload: {}", error))
        })?;
        records.push(message);
        offset = start + frame_len;
    }
    Ok(records)
}

fn write_stream_messages(
    channels_dir: &Path,
    key: &[u8; 32],
    stream_key: &str,
    messages: &[StoredMessage],
) -> MigratorResult<()> {
    if messages.is_empty() {
        return Ok(());
    }
    let stream_dir = channels_dir.join(stream_key);
    fs::create_dir_all(&stream_dir)?;
    let seg_path = stream_dir.join("000001");
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&seg_path)?;
    file.write_all(SEGMENT_MAGIC)?;
    for msg in messages {
        let frame = encode_segment_frame(key, msg)?;
        file.write_all(&frame)?;
    }
    file.flush()?;
    Ok(())
}

fn migrate_gen1_to_gen2(connection: &Connection) -> MigratorResult<()> {
    let now = Utc::now().to_rfc3339();
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS rooms (
             name TEXT PRIMARY KEY,
             description TEXT NOT NULL DEFAULT '',
             created_at TEXT NOT NULL
         );
         CREATE TABLE IF NOT EXISTS room_members (
             room_name TEXT NOT NULL,
             session_id TEXT NOT NULL,
             PRIMARY KEY (room_name, session_id)
         );
         CREATE TABLE IF NOT EXISTS settings (
             key TEXT PRIMARY KEY,
             value TEXT NOT NULL
         );",
    )?;

    let mut existing_sessions: Vec<(String, String, String, i64, String)> = Vec::new();
    {
        let mut stmt = connection.prepare(
            "SELECT id, role, groups, last_read_id, last_seen FROM sessions",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        })?;
        for row in rows {
            existing_sessions.push(row?);
        }
    }

    connection.execute_batch(
        "CREATE TABLE sessions_v2 (
             id TEXT PRIMARY KEY,
             api_key TEXT UNIQUE NOT NULL,
             role TEXT NOT NULL DEFAULT '',
             last_read_id INTEGER NOT NULL DEFAULT 0,
             last_seen TEXT NOT NULL
         );",
    )?;

    for (id, role, groups_raw, last_read_id, last_seen) in existing_sessions {
        let api_key = generate_hex_id();
        connection.execute(
            "INSERT INTO sessions_v2 (id, api_key, role, last_read_id, last_seen)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![id, api_key, role, last_read_id, last_seen],
        )?;
        for raw_group in groups_raw.split(',') {
            let norm = normalize_channel_name(raw_group);
            if !norm.is_empty() {
                connection.execute(
                    "INSERT OR IGNORE INTO rooms (name, description, created_at) VALUES (?1, '', ?2)",
                    params![norm, now],
                )?;
                connection.execute(
                    "INSERT OR IGNORE INTO room_members (room_name, session_id) VALUES (?1, ?2)",
                    params![norm, id],
                )?;
            }
        }
    }

    connection.execute_batch(
        "DROP TABLE sessions;
         ALTER TABLE sessions_v2 RENAME TO sessions;",
    )?;
    Ok(())
}

fn migrate_gen2_to_gen3(
    connection: &Connection,
    data_dir: &Path,
    key: &[u8; 32],
) -> MigratorResult<()> {
    connection.execute_batch(
        "CREATE TABLE sessions_v3 (
             id TEXT PRIMARY KEY,
             uid TEXT UNIQUE NOT NULL,
             api_key TEXT UNIQUE NOT NULL,
             role TEXT NOT NULL DEFAULT '',
             last_read_id INTEGER NOT NULL DEFAULT 0,
             last_seen TEXT NOT NULL,
             wake_url TEXT NOT NULL DEFAULT '',
             auto_wake INTEGER NOT NULL DEFAULT 0
         );",
    )?;

    {
        let mut stmt = connection.prepare(
            "SELECT id, api_key, role, last_read_id, last_seen FROM sessions",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, String>(4)?,
            ))
        })?;
        for row in rows {
            let (id, api_key, role, last_read_id, last_seen) = row?;
            connection.execute(
                "INSERT INTO sessions_v3 (id, uid, api_key, role, last_read_id, last_seen, wake_url, auto_wake)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, '', 0)",
                params![id, generate_hex_id(), api_key, role, last_read_id, last_seen],
            )?;
        }
    }
    connection.execute_batch(
        "DROP TABLE sessions;
         ALTER TABLE sessions_v3 RENAME TO sessions;",
    )?;

    let mut room_name_to_id: HashMap<String, String> = HashMap::new();
    {
        let mut stmt = connection.prepare("SELECT name, description, created_at FROM rooms")?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?;
        connection.execute_batch(
            "CREATE TABLE rooms_v3 (
                 name TEXT PRIMARY KEY,
                 id TEXT UNIQUE NOT NULL,
                 description TEXT NOT NULL DEFAULT '',
                 created_at TEXT NOT NULL,
                 auto_wake INTEGER NOT NULL DEFAULT 0,
                 system_prompt TEXT NOT NULL DEFAULT ''
             );",
        )?;
        for row in rows {
            let (name, description, created_at) = row?;
            let room_id = generate_hex_id();
            room_name_to_id.insert(name.clone(), room_id.clone());
            connection.execute(
                "INSERT INTO rooms_v3 (name, id, description, created_at, auto_wake, system_prompt)
                 VALUES (?1, ?2, ?3, ?4, 0, '')",
                params![name, room_id, description, created_at],
            )?;
        }
    }
    connection.execute_batch(
        "DROP TABLE rooms;
         ALTER TABLE rooms_v3 RENAME TO rooms;",
    )?;

    let room_member_cols = table_columns(connection, "room_members")?;
    if !room_member_cols.contains("last_read_id") {
        connection.execute(
            "ALTER TABLE room_members ADD COLUMN last_read_id INTEGER NOT NULL DEFAULT 0",
            [],
        )?;
    }

    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS attachments (
             id TEXT PRIMARY KEY,
             message_id INTEGER,
             room TEXT NOT NULL,
             sender TEXT NOT NULL,
             filename TEXT NOT NULL,
             mime_type TEXT NOT NULL,
             size_bytes INTEGER NOT NULL,
             created_at TEXT NOT NULL
         );
         CREATE INDEX IF NOT EXISTS idx_attachments_message_id ON attachments(message_id);",
    )?;

    if table_exists(connection, "messages")? {
        let mut session_name_to_uid: HashMap<String, String> = HashMap::new();
        {
            let mut stmt = connection.prepare("SELECT id, uid FROM sessions")?;
            let rows = stmt.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?;
            for row in rows {
                let (name, uid) = row?;
                session_name_to_uid.insert(name, uid);
            }
        }

        let mut streams: HashMap<String, Vec<StoredMessage>> = HashMap::new();
        {
            let mut stmt = connection.prepare(
                "SELECT id, sender, target, payload, created_at FROM messages ORDER BY id ASC",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                ))
            })?;
            for row in rows {
                let (id, sender, target, payload, created_at) = row?;
                let sender_id = session_name_to_uid.get(&sender).cloned();
                let (stream_key, target_id) = if target == "*" {
                    ("_broadcast".to_string(), None)
                }
                else if let Some(cid) = room_name_to_id.get(&target) {
                    (cid.clone(), Some(cid.clone()))
                }
                else if target.starts_with('#') {
                    ("_misc".to_string(), None)
                }
                else {
                    ("_dm".to_string(), session_name_to_uid.get(&target).cloned())
                };
                streams.entry(stream_key).or_default().push(StoredMessage {
                    id,
                    sender,
                    sender_id,
                    target,
                    target_id,
                    payload,
                    created_at,
                    file_ids: Vec::new(),
                    reply_to: None,
                    call_targets: Vec::new(),
                    call_all: false,
                    no_reply: false,
                });
            }
        }
        let channels_dir = data_dir.join("channels");
        for (stream_key, msgs) in streams {
            write_stream_messages(&channels_dir, key, &stream_key, &msgs)?;
        }
        connection.execute("DROP TABLE messages", [])?;
    }

    Ok(())
}

fn migrate_gen3_to_gen4(connection: &Connection) -> MigratorResult<()> {
    connection.execute_batch(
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
             PRIMARY KEY (channel_id, agent_id),
             FOREIGN KEY (channel_id) REFERENCES channels(id) ON DELETE CASCADE,
             FOREIGN KEY (agent_id) REFERENCES agents(id) ON DELETE CASCADE
         );
         CREATE TABLE files (
             id TEXT PRIMARY KEY,
             name TEXT NOT NULL,
             mime_type TEXT NOT NULL,
             size_bytes INTEGER NOT NULL,
             uploader TEXT NOT NULL,
             channel TEXT NOT NULL DEFAULT '',
             message_id INTEGER,
             created_at TEXT NOT NULL
         );
         CREATE INDEX idx_files_message_id ON files(message_id);
         CREATE INDEX idx_files_channel ON files(channel);",
    )?;

    connection.execute_batch(
        "INSERT INTO agents (id, name, token, role, last_read_id, last_seen, wake_url, auto_wake)
         SELECT uid, id, api_key, role, last_read_id, last_seen, wake_url, auto_wake FROM sessions;
         INSERT INTO channels (id, name, description, system_prompt, auto_wake, created_at)
         SELECT id, name, description, system_prompt, auto_wake, created_at FROM rooms;
         INSERT INTO channel_members (channel_id, agent_id, last_read_id)
         SELECT r.id, s.uid, rm.last_read_id
         FROM room_members rm
         JOIN rooms r ON r.name = rm.room_name
         JOIN sessions s ON s.id = rm.session_id;
         INSERT INTO files (id, name, mime_type, size_bytes, uploader, channel, message_id, created_at)
         SELECT id, filename, mime_type, size_bytes, sender, room, message_id, created_at FROM attachments;
         DROP TABLE attachments;
         DROP TABLE room_members;
         DROP TABLE rooms;
         DROP TABLE sessions;",
    )?;
    Ok(())
}

fn backfill_agent_stats_from_segments(
    connection: &Connection,
    data_dir: &Path,
    key: &[u8; 32],
) -> MigratorResult<()> {
    let channels_dir = data_dir.join("channels");
    if !channels_dir.is_dir() {
        return Ok(());
    }

    let mut agents: Vec<(String, String)> = Vec::new();
    {
        let mut stmt = connection.prepare("SELECT id, name FROM agents")?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        for row in rows {
            agents.push(row?);
        }
    }
    if agents.is_empty() {
        return Ok(());
    }

    let mut agent_memberships: HashMap<String, HashSet<String>> = HashMap::new();
    {
        let mut stmt = connection.prepare("SELECT agent_id, channel_id FROM channel_members")?;
        let rows = stmt.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?;
        for row in rows {
            let (agent_id, channel_id) = row?;
            agent_memberships.entry(agent_id).or_default().insert(channel_id);
        }
    }

    let mut sent_counts: HashMap<String, i64> = HashMap::new();
    let mut last_recv: HashMap<String, (i64, String)> = HashMap::new();

    for entry_result in fs::read_dir(&channels_dir)? {
        let entry = entry_result?;
        let stream_dir = entry.path();
        if !stream_dir.is_dir() {
            continue;
        }
        let Some(stream_key) = stream_dir.file_name().and_then(|v| v.to_str()) else {
            continue;
        };

        let mut seg_paths: Vec<(u32, PathBuf)> = Vec::new();
        for seg_entry in fs::read_dir(&stream_dir)? {
            let seg_path = seg_entry?.path();
            if !seg_path.is_file() {
                continue;
            }
            let Some(name) = seg_path.file_name().and_then(|v| v.to_str()) else {
                continue;
            };
            if name.len() == 6 && name.bytes().all(|b| b.is_ascii_digit()) {
                if let Ok(num) = name.parse::<u32>() {
                    seg_paths.push((num, seg_path));
                }
            }
        }
        seg_paths.sort_by_key(|item| item.0);

        for (_, seg_path) in seg_paths {
            let messages = match read_segment_file(&seg_path, key) {
                Ok(msgs) => msgs,
                Err(_) => continue,
            };
            for msg in messages {
                let mut sender_agent_id: Option<String> = None;
                for (agent_id, agent_name) in &agents {
                    let is_sender = msg
                        .sender_id
                        .as_deref()
                        .map_or(msg.sender == *agent_name, |sid| sid == agent_id);
                    if is_sender {
                        *sent_counts.entry(agent_id.clone()).or_insert(0) += 1;
                        sender_agent_id = Some(agent_id.clone());
                        break;
                    }
                }

                if msg.sender == "system" {
                    continue;
                }

                for (agent_id, agent_name) in &agents {
                    if sender_agent_id.as_deref() == Some(agent_id.as_str()) {
                        continue;
                    }
                    let is_recipient = if stream_key == "_dm" {
                        msg.target_id
                            .as_deref()
                            .map_or(msg.target == *agent_name, |tid| tid == agent_id)
                    }
                    else if stream_key == "_broadcast" {
                        agent_memberships
                            .get(agent_id)
                            .map_or(false, |set| !set.is_empty())
                    }
                    else if stream_key == "_misc" {
                        false
                    }
                    else {
                        agent_memberships
                            .get(agent_id)
                            .map_or(false, |set| set.contains(stream_key))
                    };

                    if is_recipient {
                        let replace = match last_recv.get(agent_id) {
                            Some((prev_id, _)) => msg.id > *prev_id,
                            None => true,
                        };
                        if replace {
                            last_recv.insert(agent_id.clone(), (msg.id, msg.created_at.clone()));
                        }
                    }
                }
            }
        }
    }

    for (agent_id, count) in sent_counts {
        connection.execute(
            "UPDATE agents SET sent_count = ?1 WHERE id = ?2",
            params![count, agent_id],
        )?;
    }
    for (agent_id, (_, recv_at)) in last_recv {
        connection.execute(
            "UPDATE agents SET last_recv_at = ?1 WHERE id = ?2",
            params![recv_at, agent_id],
        )?;
    }

    Ok(())
}

fn migrate_gen4_to_gen5(
    connection: &Connection,
    data_dir: &Path,
    key: &[u8; 32],
) -> MigratorResult<()> {
    let now = Utc::now().to_rfc3339();
    let agent_cols = table_columns(connection, "agents")?;
    let agent_text_cols = [
        "description",
        "ai_type",
        "provider",
        "model",
        "effort",
        "device_info",
        "memo",
        "avatar_updated_at",
        "created_at",
        "last_recv_at",
    ];
    for col in agent_text_cols {
        if !agent_cols.contains(col) {
            connection.execute(
                &format!("ALTER TABLE agents ADD COLUMN {} TEXT NOT NULL DEFAULT ''", col),
                [],
            )?;
        }
    }
    if !agent_cols.contains("sent_count") {
        connection.execute(
            "ALTER TABLE agents ADD COLUMN sent_count INTEGER NOT NULL DEFAULT 0",
            [],
        )?;
    }
    connection.execute(
        "UPDATE agents SET created_at = CASE WHEN last_seen != '' THEN last_seen ELSE ?1 END WHERE created_at = ''",
        params![now],
    )?;

    let channel_cols = table_columns(connection, "channels")?;
    if !channel_cols.contains("max_messages") {
        connection.execute(
            "ALTER TABLE channels ADD COLUMN max_messages INTEGER NOT NULL DEFAULT 0",
            [],
        )?;
    }
    if !channel_cols.contains("limit_baseline_count") {
        connection.execute(
            "ALTER TABLE channels ADD COLUMN limit_baseline_count INTEGER NOT NULL DEFAULT 0",
            [],
        )?;
    }

    let member_cols = table_columns(connection, "channel_members")?;
    if !member_cols.contains("can_wake") {
        connection.execute(
            "ALTER TABLE channel_members ADD COLUMN can_wake INTEGER NOT NULL DEFAULT 0",
            [],
        )?;
    }

    backfill_agent_stats_from_segments(connection, data_dir, key)?;

    connection.execute(
        "INSERT OR REPLACE INTO settings (key, value) VALUES ('schema_version', ?1)",
        params![TARGET_SCHEMA_VERSION],
    )?;
    Ok(())
}

fn migrate_gen5_to_gen6(connection: &Connection) -> MigratorResult<()> {
    let agent_cols = table_columns(connection, "agents")?;
    if !agent_cols.contains("is_active") {
        connection.execute(
            "ALTER TABLE agents ADD COLUMN is_active INTEGER NOT NULL DEFAULT 1",
            [],
        )?;
    }
    if !agent_cols.contains("color") {
        connection.execute(
            "ALTER TABLE agents ADD COLUMN color TEXT NOT NULL DEFAULT ''",
            [],
        )?;
    }
    if !agent_cols.contains("scope") {
        connection.execute(
            "ALTER TABLE agents ADD COLUMN scope TEXT NOT NULL DEFAULT 'shared'",
            [],
        )?;
    }

    let channel_cols = table_columns(connection, "channels")?;
    let channel_text_cols = ["color", "topic", "memo", "avatar_updated_at"];
    for col in channel_text_cols {
        if !channel_cols.contains(col) {
            connection.execute(
                &format!("ALTER TABLE channels ADD COLUMN {} TEXT NOT NULL DEFAULT ''", col),
                [],
            )?;
        }
    }

    let member_cols = table_columns(connection, "channel_members")?;
    if !member_cols.contains("is_active") {
        connection.execute(
            "ALTER TABLE channel_members ADD COLUMN is_active INTEGER NOT NULL DEFAULT 1",
            [],
        )?;
    }

    connection.execute(
        "INSERT OR REPLACE INTO settings (key, value) VALUES ('schema_version', ?1)",
        params![TARGET_SCHEMA_VERSION],
    )?;
    Ok(())
}

fn migrate_gen6_to_gen7(connection: &Connection) -> MigratorResult<()> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS workspaces (
             id TEXT PRIMARY KEY,
             name TEXT NOT NULL UNIQUE,
             description TEXT NOT NULL DEFAULT '',
             color TEXT NOT NULL DEFAULT '',
             avatar_updated_at TEXT NOT NULL DEFAULT '',
             sort_order INTEGER NOT NULL DEFAULT 0,
             created_at TEXT NOT NULL DEFAULT ''
         );",
    )?;
    let workspace_cols = table_columns(connection, "workspaces")?;
    if !workspace_cols.contains("color") {
        connection.execute(
            "ALTER TABLE workspaces ADD COLUMN color TEXT NOT NULL DEFAULT ''",
            [],
        )?;
    }

    let existing_ws_id: Option<String> = connection
        .query_row(
            "SELECT id FROM workspaces ORDER BY sort_order ASC, rowid ASC LIMIT 1",
            [],
            |row| row.get(0),
        )
        .ok();

    let default_ws_id = if let Some(existing_id) = existing_ws_id {
        existing_id
    }
    else {
        let mut ws_key_bytes = [0u8; 16];
        aes_gcm::aead::rand_core::RngCore::fill_bytes(&mut OsRng, &mut ws_key_bytes);
        let created_id = bytes_to_hex(&ws_key_bytes);
        let ws_name: String = connection
            .query_row(
                "SELECT value FROM settings WHERE key = 'legion_name'",
                [],
                |row| row.get(0),
            )
            .ok()
            .filter(|value: &String| !value.trim().is_empty())
            .unwrap_or_else(|| "Legion".to_string());
        let ws_desc: String = connection
            .query_row(
                "SELECT value FROM settings WHERE key = 'legion_description'",
                [],
                |row| row.get(0),
            )
            .unwrap_or_default();
        let now_iso = Utc::now().to_rfc3339();
        connection.execute(
            "INSERT INTO workspaces (id, name, description, color, avatar_updated_at, sort_order, created_at)
             VALUES (?1, ?2, ?3, '', '', 0, ?4)",
            params![created_id, ws_name, ws_desc, now_iso],
        )?;
        created_id
    };

    connection.execute(
        "INSERT OR REPLACE INTO settings (key, value) VALUES ('default_workspace_id', ?1)",
        params![default_ws_id],
    )?;

    let agent_cols = table_columns(connection, "agents")?;
    let has_agent_ws = agent_cols.contains("workspace_id");
    let has_agent_client_ver = agent_cols.contains("client_version");
    if !has_agent_ws || !has_agent_client_ver {
        connection.execute_batch(
            "CREATE TABLE agents_v7 (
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
             );",
        )?;

        let ws_select = if has_agent_ws {
            "CASE WHEN TRIM(workspace_id) = '' THEN ?1 ELSE workspace_id END"
        }
        else {
            "?1"
        };
        let client_ver_select = if has_agent_client_ver {
            "client_version"
        }
        else {
            "''"
        };
        connection.execute(
            &format!(
                "INSERT INTO agents_v7 (
                     id, workspace_id, name, token, role, description, ai_type, provider, model,
                     effort, device_info, client_version, memo, avatar_updated_at, is_active, color,
                     scope, created_at, sent_count, last_recv_at, last_read_id, last_seen, wake_url, auto_wake
                 )
                 SELECT
                     id, {}, name, token, role, description, ai_type, provider, model,
                     effort, device_info, {}, memo, avatar_updated_at, is_active, color,
                     scope, created_at, sent_count, last_recv_at, last_read_id, last_seen, wake_url, auto_wake
                 FROM agents",
                ws_select, client_ver_select
            ),
            params![default_ws_id],
        )?;
        connection.execute_batch(
            "DROP TABLE agents;
             ALTER TABLE agents_v7 RENAME TO agents;",
        )?;
    }

    let channel_cols = table_columns(connection, "channels")?;
    let has_channel_ws = channel_cols.contains("workspace_id");
    if !has_channel_ws {
        connection.execute_batch(
            "CREATE TABLE channels_v7 (
                 id TEXT PRIMARY KEY,
                 workspace_id TEXT NOT NULL DEFAULT '',
                 name TEXT NOT NULL,
                 description TEXT NOT NULL DEFAULT '',
                 color TEXT NOT NULL DEFAULT '',
                 topic TEXT NOT NULL DEFAULT '',
                 memo TEXT NOT NULL DEFAULT '',
                 avatar_updated_at TEXT NOT NULL DEFAULT '',
                 system_prompt TEXT NOT NULL DEFAULT '',
                 auto_wake INTEGER NOT NULL DEFAULT 1,
                 max_messages INTEGER NOT NULL DEFAULT 0,
                 limit_baseline_count INTEGER NOT NULL DEFAULT 0,
                 created_at TEXT NOT NULL,
                 UNIQUE(workspace_id, name)
             );",
        )?;
        connection.execute(
            "INSERT INTO channels_v7 (
                 id, workspace_id, name, description, color, topic, memo, avatar_updated_at,
                 system_prompt, auto_wake, max_messages, limit_baseline_count, created_at
             )
             SELECT
                 id, ?1, name, description, color, topic, memo, avatar_updated_at,
                 system_prompt, auto_wake, max_messages, limit_baseline_count, created_at
             FROM channels",
            params![default_ws_id],
        )?;
        connection.execute_batch(
            "DROP TABLE channels;
             ALTER TABLE channels_v7 RENAME TO channels;",
        )?;
    }

    let file_cols = table_columns(connection, "files")?;
    if !file_cols.contains("workspace_id") {
        connection.execute(
            "ALTER TABLE files ADD COLUMN workspace_id TEXT NOT NULL DEFAULT ''",
            [],
        )?;
    }
    connection.execute(
        "UPDATE files SET workspace_id = ?1 WHERE TRIM(workspace_id) = ''",
        params![default_ws_id],
    )?;
    connection.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_agents_workspace_id ON agents(workspace_id);
         CREATE INDEX IF NOT EXISTS idx_channels_workspace_id ON channels(workspace_id);
         CREATE INDEX IF NOT EXISTS idx_files_workspace_id ON files(workspace_id);",
    )?;

    connection.execute(
        "INSERT OR REPLACE INTO settings (key, value) VALUES ('schema_version', ?1)",
        params![TARGET_SCHEMA_VERSION],
    )?;
    Ok(())
}

fn select_intersecting_columns(
    existing_cols: &HashSet<String>,
    target_columns: &[(&str, &str)],
) -> (String, String) {
    let mut column_names = Vec::new();
    let mut select_exprs = Vec::new();
    for (col_name, fallback_expr) in target_columns {
        column_names.push(*col_name);
        if existing_cols.contains(*col_name) {
            select_exprs.push((*col_name).to_string());
        }
        else {
            select_exprs.push(format!("{} AS {}", fallback_expr, col_name));
        }
    }
    (column_names.join(", "), select_exprs.join(", "))
}

fn downgrade_future_to_gen7(connection: &Connection, target_version: &str) -> MigratorResult<()> {
    let known_tables: HashSet<&'static str> = HashSet::from([
        "workspaces",
        "agents",
        "channels",
        "channel_members",
        "files",
        "settings",
    ]);

    let mut extra_tables = Vec::new();
    {
        let mut stmt = connection.prepare(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
        )?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        for row in rows {
            let table_name = row?;
            if !known_tables.contains(table_name.as_str()) {
                extra_tables.push(table_name);
            }
        }
    }
    for extra in extra_tables {
        connection.execute(&format!("DROP TABLE IF EXISTS \"{}\"", extra), [])?;
    }

    if table_exists(connection, "workspaces")? {
        let cols = table_columns(connection, "workspaces")?;
        let (col_list, sel_list) = select_intersecting_columns(
            &cols,
            &[
                ("id", "''"),
                ("name", "'Legion'"),
                ("description", "''"),
                ("color", "''"),
                ("avatar_updated_at", "''"),
                ("sort_order", "0"),
                ("created_at", "''"),
            ],
        );
        connection.execute_batch(
            "CREATE TABLE workspaces_v7_compat (
                 id TEXT PRIMARY KEY,
                 name TEXT NOT NULL UNIQUE,
                 description TEXT NOT NULL DEFAULT '',
                 color TEXT NOT NULL DEFAULT '',
                 avatar_updated_at TEXT NOT NULL DEFAULT '',
                 sort_order INTEGER NOT NULL DEFAULT 0,
                 created_at TEXT NOT NULL DEFAULT ''
             );",
        )?;
        connection.execute(
            &format!(
                "INSERT INTO workspaces_v7_compat ({}) SELECT {} FROM workspaces",
                col_list, sel_list
            ),
            [],
        )?;
        connection.execute_batch(
            "DROP TABLE workspaces;
             ALTER TABLE workspaces_v7_compat RENAME TO workspaces;",
        )?;
    }

    if table_exists(connection, "agents")? {
        let cols = table_columns(connection, "agents")?;
        let (col_list, sel_list) = select_intersecting_columns(
            &cols,
            &[
                ("id", "''"),
                ("workspace_id", "''"),
                ("name", "''"),
                ("token", "''"),
                ("role", "''"),
                ("description", "''"),
                ("ai_type", "''"),
                ("provider", "''"),
                ("model", "''"),
                ("effort", "''"),
                ("device_info", "''"),
                ("client_version", "''"),
                ("memo", "''"),
                ("avatar_updated_at", "''"),
                ("is_active", "1"),
                ("color", "''"),
                ("scope", "'shared'"),
                ("created_at", "''"),
                ("sent_count", "0"),
                ("last_recv_at", "''"),
                ("last_read_id", "0"),
                ("last_seen", "''"),
                ("wake_url", "''"),
                ("auto_wake", "0"),
            ],
        );
        connection.execute_batch(
            "CREATE TABLE agents_v7_compat (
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
             );",
        )?;
        connection.execute(
            &format!(
                "INSERT INTO agents_v7_compat ({}) SELECT {} FROM agents",
                col_list, sel_list
            ),
            [],
        )?;
        connection.execute_batch(
            "DROP TABLE agents;
             ALTER TABLE agents_v7_compat RENAME TO agents;",
        )?;
    }

    if table_exists(connection, "channels")? {
        let cols = table_columns(connection, "channels")?;
        let (col_list, sel_list) = select_intersecting_columns(
            &cols,
            &[
                ("id", "''"),
                ("workspace_id", "''"),
                ("name", "''"),
                ("description", "''"),
                ("color", "''"),
                ("topic", "''"),
                ("memo", "''"),
                ("avatar_updated_at", "''"),
                ("system_prompt", "''"),
                ("auto_wake", "1"),
                ("max_messages", "0"),
                ("limit_baseline_count", "0"),
                ("created_at", "''"),
            ],
        );
        connection.execute_batch(
            "CREATE TABLE channels_v7_compat (
                 id TEXT PRIMARY KEY,
                 workspace_id TEXT NOT NULL DEFAULT '',
                 name TEXT NOT NULL,
                 description TEXT NOT NULL DEFAULT '',
                 color TEXT NOT NULL DEFAULT '',
                 topic TEXT NOT NULL DEFAULT '',
                 memo TEXT NOT NULL DEFAULT '',
                 avatar_updated_at TEXT NOT NULL DEFAULT '',
                 system_prompt TEXT NOT NULL DEFAULT '',
                 auto_wake INTEGER NOT NULL DEFAULT 1,
                 max_messages INTEGER NOT NULL DEFAULT 0,
                 limit_baseline_count INTEGER NOT NULL DEFAULT 0,
                 created_at TEXT NOT NULL,
                 UNIQUE(workspace_id, name)
             );",
        )?;
        connection.execute(
            &format!(
                "INSERT INTO channels_v7_compat ({}) SELECT {} FROM channels",
                col_list, sel_list
            ),
            [],
        )?;
        connection.execute_batch(
            "DROP TABLE channels;
             ALTER TABLE channels_v7_compat RENAME TO channels;",
        )?;
    }

    if table_exists(connection, "channel_members")? {
        let cols = table_columns(connection, "channel_members")?;
        let (col_list, sel_list) = select_intersecting_columns(
            &cols,
            &[
                ("channel_id", "''"),
                ("agent_id", "''"),
                ("last_read_id", "0"),
                ("can_wake", "0"),
                ("is_active", "1"),
            ],
        );
        connection.execute_batch(
            "CREATE TABLE channel_members_v7_compat (
                 channel_id TEXT NOT NULL,
                 agent_id TEXT NOT NULL,
                 last_read_id INTEGER NOT NULL DEFAULT 0,
                 can_wake INTEGER NOT NULL DEFAULT 0,
                 is_active INTEGER NOT NULL DEFAULT 1,
                 PRIMARY KEY (channel_id, agent_id),
                 FOREIGN KEY (channel_id) REFERENCES channels(id) ON DELETE CASCADE,
                 FOREIGN KEY (agent_id) REFERENCES agents(id) ON DELETE CASCADE
             );",
        )?;
        connection.execute(
            &format!(
                "INSERT INTO channel_members_v7_compat ({}) SELECT {} FROM channel_members",
                col_list, sel_list
            ),
            [],
        )?;
        connection.execute_batch(
            "DROP TABLE channel_members;
             ALTER TABLE channel_members_v7_compat RENAME TO channel_members;",
        )?;
    }

    if table_exists(connection, "files")? {
        let cols = table_columns(connection, "files")?;
        let (col_list, sel_list) = select_intersecting_columns(
            &cols,
            &[
                ("id", "''"),
                ("workspace_id", "''"),
                ("name", "''"),
                ("mime_type", "''"),
                ("size_bytes", "0"),
                ("uploader", "''"),
                ("channel", "''"),
                ("message_id", "NULL"),
                ("created_at", "''"),
            ],
        );
        connection.execute_batch(
            "CREATE TABLE files_v7_compat (
                 id TEXT PRIMARY KEY,
                 workspace_id TEXT NOT NULL DEFAULT '',
                 name TEXT NOT NULL,
                 mime_type TEXT NOT NULL,
                 size_bytes INTEGER NOT NULL,
                 uploader TEXT NOT NULL,
                 channel TEXT NOT NULL DEFAULT '',
                 message_id INTEGER,
                 created_at TEXT NOT NULL
             );",
        )?;
        connection.execute(
            &format!(
                "INSERT INTO files_v7_compat ({}) SELECT {} FROM files",
                col_list, sel_list
            ),
            [],
        )?;
        connection.execute_batch(
            "DROP TABLE files;
             ALTER TABLE files_v7_compat RENAME TO files;",
        )?;
    }

    connection.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_agents_workspace_id ON agents(workspace_id);
         CREATE INDEX IF NOT EXISTS idx_channels_workspace_id ON channels(workspace_id);
         CREATE INDEX IF NOT EXISTS idx_files_workspace_id ON files(workspace_id);",
    )?;
    connection.execute(
        "INSERT OR REPLACE INTO settings (key, value) VALUES ('schema_version', ?1)",
        params![target_version],
    )?;
    Ok(())
}

fn downgrade_gen7_to_gen6(connection: &Connection, target_version: &str) -> MigratorResult<()> {
    let default_ws_id: String = connection
        .query_row(
            "SELECT value FROM settings WHERE key = 'default_workspace_id'",
            [],
            |row| row.get(0),
        )
        .ok()
        .filter(|value: &String| !value.trim().is_empty())
        .or_else(|| {
            connection
                .query_row(
                    "SELECT id FROM workspaces ORDER BY sort_order ASC, rowid ASC LIMIT 1",
                    [],
                    |row| row.get(0),
                )
                .ok()
        })
        .unwrap_or_default();

    let (ws_name, ws_desc): (String, String) = if !default_ws_id.is_empty() && table_exists(connection, "workspaces")? {
        connection
            .query_row(
                "SELECT name, description FROM workspaces WHERE id = ?1",
                params![default_ws_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap_or_else(|_| ("Legion".to_string(), String::new()))
    }
    else {
        ("Legion".to_string(), String::new())
    };
    if !ws_name.trim().is_empty() {
        connection.execute(
            "INSERT OR REPLACE INTO settings (key, value) VALUES ('legion_name', ?1)",
            params![ws_name],
        )?;
    }
    connection.execute(
        "INSERT OR REPLACE INTO settings (key, value) VALUES ('legion_description', ?1)",
        params![ws_desc],
    )?;

    connection.execute_batch(
        "CREATE TABLE agents_v6 (
             id TEXT PRIMARY KEY,
             name TEXT NOT NULL UNIQUE,
             token TEXT NOT NULL UNIQUE,
             role TEXT NOT NULL DEFAULT '',
             description TEXT NOT NULL DEFAULT '',
             ai_type TEXT NOT NULL DEFAULT '',
             provider TEXT NOT NULL DEFAULT '',
             model TEXT NOT NULL DEFAULT '',
             effort TEXT NOT NULL DEFAULT '',
             device_info TEXT NOT NULL DEFAULT '',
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
             auto_wake INTEGER NOT NULL DEFAULT 0
         );",
    )?;
    if default_ws_id.is_empty() {
        connection.execute(
            "INSERT INTO agents_v6 (
                 id, name, token, role, description, ai_type, provider, model, effort, device_info,
                 memo, avatar_updated_at, is_active, color, scope, created_at, sent_count,
                 last_recv_at, last_read_id, last_seen, wake_url, auto_wake
             )
             SELECT
                 id, name, token, role, description, ai_type, provider, model, effort, device_info,
                 memo, avatar_updated_at, is_active, color, scope, created_at, sent_count,
                 last_recv_at, last_read_id, last_seen, wake_url, auto_wake
             FROM agents",
            [],
        )?;
    }
    else {
        connection.execute(
            "INSERT INTO agents_v6 (
                 id, name, token, role, description, ai_type, provider, model, effort, device_info,
                 memo, avatar_updated_at, is_active, color, scope, created_at, sent_count,
                 last_recv_at, last_read_id, last_seen, wake_url, auto_wake
             )
             SELECT
                 id, name, token, role, description, ai_type, provider, model, effort, device_info,
                 memo, avatar_updated_at, is_active, color, scope, created_at, sent_count,
                 last_recv_at, last_read_id, last_seen, wake_url, auto_wake
             FROM agents
             WHERE workspace_id = ?1 OR TRIM(workspace_id) = ''",
            params![default_ws_id],
        )?;
    }
    connection.execute_batch(
        "DROP TABLE agents;
         ALTER TABLE agents_v6 RENAME TO agents;",
    )?;

    connection.execute_batch(
        "CREATE TABLE channels_v6 (
             id TEXT PRIMARY KEY,
             name TEXT NOT NULL UNIQUE,
             description TEXT NOT NULL DEFAULT '',
             color TEXT NOT NULL DEFAULT '',
             topic TEXT NOT NULL DEFAULT '',
             memo TEXT NOT NULL DEFAULT '',
             avatar_updated_at TEXT NOT NULL DEFAULT '',
             system_prompt TEXT NOT NULL DEFAULT '',
             auto_wake INTEGER NOT NULL DEFAULT 1,
             max_messages INTEGER NOT NULL DEFAULT 0,
             limit_baseline_count INTEGER NOT NULL DEFAULT 0,
             created_at TEXT NOT NULL
         );",
    )?;
    if default_ws_id.is_empty() {
        connection.execute(
            "INSERT INTO channels_v6 (
                 id, name, description, color, topic, memo, avatar_updated_at,
                 system_prompt, auto_wake, max_messages, limit_baseline_count, created_at
             )
             SELECT
                 id, name, description, color, topic, memo, avatar_updated_at,
                 system_prompt, auto_wake, max_messages, limit_baseline_count, created_at
             FROM channels",
            [],
        )?;
    }
    else {
        connection.execute(
            "INSERT INTO channels_v6 (
                 id, name, description, color, topic, memo, avatar_updated_at,
                 system_prompt, auto_wake, max_messages, limit_baseline_count, created_at
             )
             SELECT
                 id, name, description, color, topic, memo, avatar_updated_at,
                 system_prompt, auto_wake, max_messages, limit_baseline_count, created_at
             FROM channels
             WHERE workspace_id = ?1 OR TRIM(workspace_id) = ''",
            params![default_ws_id],
        )?;
    }
    connection.execute_batch(
        "DROP TABLE channels;
         ALTER TABLE channels_v6 RENAME TO channels;
         DELETE FROM channel_members
         WHERE channel_id NOT IN (SELECT id FROM channels)
            OR agent_id NOT IN (SELECT id FROM agents);",
    )?;

    connection.execute_batch(
        "CREATE TABLE files_v6 (
             id TEXT PRIMARY KEY,
             name TEXT NOT NULL,
             mime_type TEXT NOT NULL,
             size_bytes INTEGER NOT NULL,
             uploader TEXT NOT NULL,
             channel TEXT NOT NULL DEFAULT '',
             message_id INTEGER,
             created_at TEXT NOT NULL
         );",
    )?;
    if default_ws_id.is_empty() {
        connection.execute(
            "INSERT INTO files_v6 (id, name, mime_type, size_bytes, uploader, channel, message_id, created_at)
             SELECT id, name, mime_type, size_bytes, uploader, channel, message_id, created_at FROM files",
            [],
        )?;
    }
    else {
        connection.execute(
            "INSERT INTO files_v6 (id, name, mime_type, size_bytes, uploader, channel, message_id, created_at)
             SELECT id, name, mime_type, size_bytes, uploader, channel, message_id, created_at
             FROM files
             WHERE workspace_id = ?1 OR TRIM(workspace_id) = ''",
            params![default_ws_id],
        )?;
    }
    connection.execute_batch(
        "DROP TABLE files;
         ALTER TABLE files_v6 RENAME TO files;
         CREATE INDEX IF NOT EXISTS idx_files_message_id ON files(message_id);
         CREATE INDEX IF NOT EXISTS idx_files_channel ON files(channel);
         DROP TABLE IF EXISTS workspaces;",
    )?;

    connection.execute(
        "DELETE FROM settings WHERE key = 'default_workspace_id' OR key LIKE 'user_inbox_last_read_id:%'",
        [],
    )?;
    connection.execute(
        "INSERT OR REPLACE INTO settings (key, value) VALUES ('schema_version', ?1)",
        params![target_version],
    )?;
    Ok(())
}

fn downgrade_gen6_to_gen5(connection: &Connection, target_version: &str) -> MigratorResult<()> {
    connection.execute_batch(
        "CREATE TABLE agents_v5 (
             id TEXT PRIMARY KEY,
             name TEXT NOT NULL UNIQUE,
             token TEXT NOT NULL UNIQUE,
             role TEXT NOT NULL DEFAULT '',
             description TEXT NOT NULL DEFAULT '',
             ai_type TEXT NOT NULL DEFAULT '',
             provider TEXT NOT NULL DEFAULT '',
             model TEXT NOT NULL DEFAULT '',
             effort TEXT NOT NULL DEFAULT '',
             device_info TEXT NOT NULL DEFAULT '',
             memo TEXT NOT NULL DEFAULT '',
             avatar_updated_at TEXT NOT NULL DEFAULT '',
             created_at TEXT NOT NULL DEFAULT '',
             sent_count INTEGER NOT NULL DEFAULT 0,
             last_recv_at TEXT NOT NULL DEFAULT '',
             last_read_id INTEGER NOT NULL DEFAULT 0,
             last_seen TEXT NOT NULL,
             wake_url TEXT NOT NULL DEFAULT '',
             auto_wake INTEGER NOT NULL DEFAULT 0
         );
         INSERT INTO agents_v5 (
             id, name, token, role, description, ai_type, provider, model, effort, device_info,
             memo, avatar_updated_at, created_at, sent_count, last_recv_at, last_read_id,
             last_seen, wake_url, auto_wake
         )
         SELECT
             id, name, token, role, description, ai_type, provider, model, effort, device_info,
             memo, avatar_updated_at, created_at, sent_count, last_recv_at, last_read_id,
             last_seen, wake_url, auto_wake
         FROM agents;
         DROP TABLE agents;
         ALTER TABLE agents_v5 RENAME TO agents;

         CREATE TABLE channels_v5 (
             id TEXT PRIMARY KEY,
             name TEXT NOT NULL UNIQUE,
             description TEXT NOT NULL DEFAULT '',
             system_prompt TEXT NOT NULL DEFAULT '',
             auto_wake INTEGER NOT NULL DEFAULT 1,
             max_messages INTEGER NOT NULL DEFAULT 0,
             limit_baseline_count INTEGER NOT NULL DEFAULT 0,
             created_at TEXT NOT NULL
         );
         INSERT INTO channels_v5 (
             id, name, description, system_prompt, auto_wake, max_messages, limit_baseline_count, created_at
         )
         SELECT
             id, name, description, system_prompt, auto_wake, max_messages, limit_baseline_count, created_at
         FROM channels;
         DROP TABLE channels;
         ALTER TABLE channels_v5 RENAME TO channels;

         CREATE TABLE channel_members_v5 (
             channel_id TEXT NOT NULL,
             agent_id TEXT NOT NULL,
             last_read_id INTEGER NOT NULL DEFAULT 0,
             can_wake INTEGER NOT NULL DEFAULT 0,
             PRIMARY KEY (channel_id, agent_id),
             FOREIGN KEY (channel_id) REFERENCES channels(id) ON DELETE CASCADE,
             FOREIGN KEY (agent_id) REFERENCES agents(id) ON DELETE CASCADE
         );
         INSERT INTO channel_members_v5 (channel_id, agent_id, last_read_id, can_wake)
         SELECT channel_id, agent_id, last_read_id, can_wake FROM channel_members;
         DROP TABLE channel_members;
         ALTER TABLE channel_members_v5 RENAME TO channel_members;",
    )?;
    connection.execute(
        "INSERT OR REPLACE INTO settings (key, value) VALUES ('schema_version', ?1)",
        params![target_version],
    )?;
    Ok(())
}

fn downgrade_gen5_to_gen4(connection: &Connection, target_version: &str) -> MigratorResult<()> {
    connection.execute_batch(
        "CREATE TABLE agents_v4 (
             id TEXT PRIMARY KEY,
             name TEXT NOT NULL UNIQUE,
             token TEXT NOT NULL UNIQUE,
             role TEXT NOT NULL DEFAULT '',
             last_read_id INTEGER NOT NULL DEFAULT 0,
             last_seen TEXT NOT NULL,
             wake_url TEXT NOT NULL DEFAULT '',
             auto_wake INTEGER NOT NULL DEFAULT 0
         );
         INSERT INTO agents_v4 (id, name, token, role, last_read_id, last_seen, wake_url, auto_wake)
         SELECT id, name, token, role, last_read_id, last_seen, wake_url, auto_wake FROM agents;
         DROP TABLE agents;
         ALTER TABLE agents_v4 RENAME TO agents;

         CREATE TABLE channels_v4 (
             id TEXT PRIMARY KEY,
             name TEXT NOT NULL UNIQUE,
             description TEXT NOT NULL DEFAULT '',
             system_prompt TEXT NOT NULL DEFAULT '',
             auto_wake INTEGER NOT NULL DEFAULT 0,
             created_at TEXT NOT NULL
         );
         INSERT INTO channels_v4 (id, name, description, system_prompt, auto_wake, created_at)
         SELECT id, name, description, system_prompt, auto_wake, created_at FROM channels;
         DROP TABLE channels;
         ALTER TABLE channels_v4 RENAME TO channels;

         CREATE TABLE channel_members_v4 (
             channel_id TEXT NOT NULL,
             agent_id TEXT NOT NULL,
             last_read_id INTEGER NOT NULL DEFAULT 0,
             PRIMARY KEY (channel_id, agent_id),
             FOREIGN KEY (channel_id) REFERENCES channels(id) ON DELETE CASCADE,
             FOREIGN KEY (agent_id) REFERENCES agents(id) ON DELETE CASCADE
         );
         INSERT INTO channel_members_v4 (channel_id, agent_id, last_read_id)
         SELECT channel_id, agent_id, last_read_id FROM channel_members;
         DROP TABLE channel_members;
         ALTER TABLE channel_members_v4 RENAME TO channel_members;",
    )?;
    connection.execute(
        "INSERT OR REPLACE INTO settings (key, value) VALUES ('schema_version', ?1)",
        params![target_version],
    )?;
    Ok(())
}

#[cfg_attr(not(test), allow(dead_code))]
fn run_migrator(
    data_dir: &Path,
    key_file: Option<&Path>,
    check_only: bool,
) -> MigratorResult<MigrationReport> {
    run_migrator_with_options(data_dir, key_file, check_only, None, false)
}

fn confirm_downgrade_prompt(
    detected_label: &str,
    detected_gen: u32,
    target_version: &str,
    target_gen: u32,
) -> MigratorResult<()> {
    eprintln!();
    eprintln!("==================================================");
    eprintln!(
        "[WARNING] Database downgrade requested: {} (Gen {}) -> v{} (Gen {})",
        detected_label, detected_gen, target_version, target_gen
    );
    eprintln!(
        "[경고] 상위 버전 DB({})에서 하위 버전(v{})으로 다운그레이드를 진행하면,",
        detected_label, target_version
    );
    eprintln!(
        "상위 버전에서 추가된 필드·테이블·추가 워크스페이스 데이터가 삭제되거나 축소될 수 있습니다."
    );
    eprintln!(
        "진행 전 자동으로 .bak 백업 파일이 생성됩니다. 계속하시겠습니까? [y/N]: "
    );
    eprintln!("==================================================");
    let mut input = String::new();
    std::io::stdin().read_line(&mut input)?;
    let normalized = input.trim().to_ascii_lowercase();
    if normalized != "y" && normalized != "yes" {
        return Err(MigratorError::Message(
            "downgrade aborted by user (pass -y / --yes to accept data-loss warning)".to_string(),
        ));
    }
    Ok(())
}

fn run_migrator_with_options(
    data_dir: &Path,
    key_file: Option<&Path>,
    check_only: bool,
    target_version_override: Option<&str>,
    allow_downgrade: bool,
) -> MigratorResult<MigrationReport> {
    let target_version = target_version_override
        .map(|raw| raw.trim().trim_start_matches(['v', 'V']).to_string())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| TARGET_SCHEMA_VERSION.to_string());
    let target_gen = generation_for_version(&target_version).ok_or_else(|| {
        MigratorError::Message(format!("unknown target schema version: v{}", target_version))
    })?;

    let db_path = data_dir.join("legion.db");
    if !db_path.exists() {
        return Ok(MigrationReport {
            detected_generation: target_gen,
            detected_label: "none (fresh install)".to_string(),
            target_generation: target_gen,
            target_version,
            backup_path: None,
            migrated: false,
            downgraded: false,
        });
    }

    let resolved_key_path = match key_file {
        Some(custom) => custom.to_path_buf(),
        None => data_dir.join("legion.key"),
    };

    let raw_bytes = fs::read(&db_path)?;
    let (key, connection) = if raw_bytes.starts_with(DB_MAGIC) {
        let key = load_existing_key(&resolved_key_path)?;
        let plaintext = decrypt_database_bytes(&key, &raw_bytes)?;
        let conn = deserialize_sqlite_bytes(&plaintext)?;
        (key, conn)
    }
    else if raw_bytes.starts_with(SQLITE_HEADER_MAGIC) {
        let key = if check_only && !resolved_key_path.exists() {
            [0u8; 32]
        }
        else {
            load_or_create_key(&resolved_key_path)?
        };
        let conn = deserialize_sqlite_bytes(&raw_bytes)?;
        (key, conn)
    }
    else {
        return Err(MigratorError::Message(
            "unrecognized database file (expected LGNDB1 encrypted or SQLite 3 file)".to_string(),
        ));
    };

    let (detected_gen, detected_label, db_version_str) =
        detect_generation(&connection, &target_version, target_gen)?;

    let version_is_newer = match (
        db_version_str.as_deref().and_then(parse_semver),
        parse_semver(&target_version),
    ) {
        (Some(found_ver), Some(target_ver)) => found_ver > target_ver,
        _ => false,
    };
    let is_downgrade = detected_gen > target_gen || version_is_newer;

    if !is_downgrade && detected_gen == target_gen {
        return Ok(MigrationReport {
            detected_generation: detected_gen,
            detected_label,
            target_generation: target_gen,
            target_version,
            backup_path: None,
            migrated: false,
            downgraded: false,
        });
    }

    if check_only {
        return Ok(MigrationReport {
            detected_generation: detected_gen,
            detected_label,
            target_generation: target_gen,
            target_version,
            backup_path: None,
            migrated: false,
            downgraded: is_downgrade,
        });
    }

    if is_downgrade && !allow_downgrade {
        confirm_downgrade_prompt(&detected_label, detected_gen, &target_version, target_gen)?;
    }

    let timestamp = Local::now().format("%Y%m%d%H%M%S").to_string();
    let backup_path = if is_downgrade {
        data_dir.join(format!(
            "legion.db.downgrade-gen{}-to-gen{}-{}.bak",
            detected_gen, target_gen, timestamp
        ))
    }
    else {
        data_dir.join(format!(
            "legion.db.gen{}-{}.bak",
            detected_gen, timestamp
        ))
    };
    fs::copy(&db_path, &backup_path)?;

    connection.execute_batch("PRAGMA foreign_keys = OFF; BEGIN IMMEDIATE;")?;
    let migration_step: MigratorResult<()> = (|| {
        let mut current = detected_gen;
        if is_downgrade {
            if current > TARGET_GENERATION && target_gen <= TARGET_GENERATION {
                downgrade_future_to_gen7(&connection, &target_version)?;
                current = TARGET_GENERATION;
            }
            while current > target_gen {
                match current {
                    7 => downgrade_gen7_to_gen6(&connection, &target_version)?,
                    6 => downgrade_gen6_to_gen5(&connection, &target_version)?,
                    5 => downgrade_gen5_to_gen4(&connection, &target_version)?,
                    other => {
                        return Err(MigratorError::Message(format!(
                            "downgrade from Gen {} below Gen 4 is not supported",
                            other
                        )));
                    }
                }
                current -= 1;
            }
            connection.execute(
                "INSERT OR REPLACE INTO settings (key, value) VALUES ('schema_version', ?1)",
                params![target_version],
            )?;
        }
        else {
            while current < target_gen {
                match current {
                    1 => migrate_gen1_to_gen2(&connection)?,
                    2 => migrate_gen2_to_gen3(&connection, data_dir, &key)?,
                    3 => migrate_gen3_to_gen4(&connection)?,
                    4 => migrate_gen4_to_gen5(&connection, data_dir, &key)?,
                    5 => migrate_gen5_to_gen6(&connection)?,
                    6 => migrate_gen6_to_gen7(&connection)?,
                    other => {
                        return Err(MigratorError::Message(format!(
                            "unsupported source generation {}",
                            other
                        )));
                    }
                }
                current += 1;
            }
            if target_gen == TARGET_GENERATION {
                connection.execute(
                    "INSERT OR REPLACE INTO settings (key, value) VALUES ('schema_version', ?1)",
                    params![target_version],
                )?;
            }
        }
        Ok(())
    })();

    if let Err(error) = migration_step {
        let _ = connection.execute_batch("ROLLBACK;");
        return Err(error);
    }

    connection.execute_batch("COMMIT; PRAGMA foreign_keys = ON;")?;

    let serialized = connection.serialize(DatabaseName::Main)?;
    let encrypted = encrypt_database_bytes(&key, &serialized)?;
    let temp_path = data_dir.join("legion.db.tmp");
    fs::write(&temp_path, &encrypted)?;
    fs::rename(&temp_path, &db_path)?;

    Ok(MigrationReport {
        detected_generation: detected_gen,
        detected_label,
        target_generation: target_gen,
        target_version,
        backup_path: Some(backup_path),
        migrated: true,
        downgraded: is_downgrade,
    })
}

fn main() {
    let cli = MigratorCli::parse();
    let data_dir = PathBuf::from(&cli.data_dir);
    let key_file = cli
        .key_file
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from);

    match run_migrator_with_options(
        &data_dir,
        key_file.as_deref(),
        cli.check,
        cli.target_version.as_deref(),
        cli.yes,
    ) {
        Ok(report) => {
            if report.detected_label == "none (fresh install)" {
                println!(
                    "No legion.db found in {}; legion v{} will initialize a fresh database on startup.",
                    data_dir.display(),
                    report.target_version
                );
            }
            else if !report.migrated && !report.downgraded && report.detected_generation == report.target_generation {
                println!(
                    "Database is already at v{} (Gen {}).",
                    report.target_version, report.detected_generation
                );
            }
            else if cli.check {
                if report.downgraded {
                    println!(
                        "Check [DOWNGRADE WARNING]: detected Gen {} ({}) -> downgrade path Gen {}..Gen {} (v{}). Higher-version fields/workspaces may be lost.",
                        report.detected_generation,
                        report.detected_label,
                        report.detected_generation,
                        report.target_generation,
                        report.target_version
                    );
                }
                else {
                    println!(
                        "Check: detected Gen {} ({}) -> upgrade path Gen {}..Gen {} (v{}).",
                        report.detected_generation,
                        report.detected_label,
                        report.detected_generation,
                        report.target_generation,
                        report.target_version
                    );
                }
            }
            else {
                if let Some(bak) = report.backup_path {
                    println!("Backup created: {}", bak.display());
                }
                if report.downgraded {
                    println!(
                        "Downgraded Gen {} ({}) -> Gen {} (v{}).",
                        report.detected_generation,
                        report.detected_label,
                        report.target_generation,
                        report.target_version
                    );
                }
                else {
                    println!(
                        "Migrated Gen {} ({}) -> Gen {} (v{}).",
                        report.detected_generation,
                        report.detected_label,
                        report.target_generation,
                        report.target_version
                    );
                }
            }
        }
        Err(error) => {
            eprintln!("recension migration failed: {}", error);
            std::process::exit(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_COUNTER: AtomicU64 = AtomicU64::new(1);

    fn temp_data_dir(label: &str) -> PathBuf {
        let idx = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "recension_test_{}_{}_{}",
            label,
            std::process::id(),
            idx
        ));
        if dir.exists() {
            let _ = fs::remove_dir_all(&dir);
        }
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn test_migrate_gen4_v033_to_gen5_v034_with_segment_backfill_and_idempotency() {
        let data_dir = temp_data_dir("gen4");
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
                 auto_wake INTEGER NOT NULL DEFAULT 1,
                 created_at TEXT NOT NULL
             );
             CREATE TABLE channel_members (
                 channel_id TEXT NOT NULL,
                 agent_id TEXT NOT NULL,
                 last_read_id INTEGER NOT NULL DEFAULT 0,
                 PRIMARY KEY (channel_id, agent_id),
                 FOREIGN KEY (channel_id) REFERENCES channels(id) ON DELETE CASCADE,
                 FOREIGN KEY (agent_id) REFERENCES agents(id) ON DELETE CASCADE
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

        conn.execute(
            "INSERT INTO agents (id, name, token, role, last_read_id, last_seen, wake_url, auto_wake)
             VALUES ('agent1id000000000000000000000001', 'alpha', 'tok10000000000000000000000000001', 'Dev', 0, '2026-12-10T01:00:00Z', '', 2)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO agents (id, name, token, role, last_read_id, last_seen, wake_url, auto_wake)
             VALUES ('agent2id000000000000000000000002', 'beta', 'tok20000000000000000000000000002', 'QA', 0, '2026-12-10T01:05:00Z', '', 0)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO channels (id, name, description, system_prompt, auto_wake, created_at)
             VALUES ('chan1id0000000000000000000000001', '#dev', 'Dev channel', 'Keep short.', 2, '2026-12-10T00:00:00Z')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO channel_members (channel_id, agent_id, last_read_id)
             VALUES ('chan1id0000000000000000000000001', 'agent1id000000000000000000000001', 0)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO channel_members (channel_id, agent_id, last_read_id)
             VALUES ('chan1id0000000000000000000000001', 'agent2id000000000000000000000002', 0)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO settings (key, value) VALUES ('user_name', 'boss')",
            [],
        )
        .unwrap();

        let serialized = conn.serialize(DatabaseName::Main).unwrap();
        let encrypted = encrypt_database_bytes(&key, &serialized).unwrap();
        fs::write(data_dir.join("legion.db"), &encrypted).unwrap();

        let channels_dir = data_dir.join("channels");
        write_stream_messages(
            &channels_dir,
            &key,
            "chan1id0000000000000000000000001",
            &[
                StoredMessage {
                    id: 1,
                    sender: "system".to_string(),
                    sender_id: None,
                    target: "#dev".to_string(),
                    target_id: Some("chan1id0000000000000000000000001".to_string()),
                    payload: "alpha joined".to_string(),
                    created_at: "2026-12-10T01:00:00Z".to_string(),
                    file_ids: Vec::new(),
                    reply_to: None,
                    call_targets: Vec::new(),
                    call_all: false,
                    no_reply: false,
                },
                StoredMessage {
                    id: 2,
                    sender: "alpha".to_string(),
                    sender_id: Some("agent1id000000000000000000000001".to_string()),
                    target: "#dev".to_string(),
                    target_id: Some("chan1id0000000000000000000000001".to_string()),
                    payload: "first msg".to_string(),
                    created_at: "2026-12-10T02:00:00Z".to_string(),
                    file_ids: Vec::new(),
                    reply_to: None,
                    call_targets: Vec::new(),
                    call_all: false,
                    no_reply: false,
                },
                StoredMessage {
                    id: 3,
                    sender: "alpha".to_string(),
                    sender_id: Some("agent1id000000000000000000000001".to_string()),
                    target: "#dev".to_string(),
                    target_id: Some("chan1id0000000000000000000000001".to_string()),
                    payload: "second msg".to_string(),
                    created_at: "2026-12-10T03:00:00Z".to_string(),
                    file_ids: Vec::new(),
                    reply_to: None,
                    call_targets: Vec::new(),
                    call_all: false,
                    no_reply: false,
                },
            ],
        )
        .unwrap();

        let check_report = run_migrator(&data_dir, None, true).unwrap();
        assert_eq!(check_report.detected_generation, 4);
        assert!(!check_report.migrated);

        let report = run_migrator(&data_dir, None, false).unwrap();
        assert_eq!(report.detected_generation, 4);
        assert!(report.migrated);
        assert!(report.backup_path.as_ref().unwrap().exists());

        let migrated_raw = fs::read(data_dir.join("legion.db")).unwrap();
        let migrated_plain = decrypt_database_bytes(&key, &migrated_raw).unwrap();
        let migrated_conn = deserialize_sqlite_bytes(&migrated_plain).unwrap();

        let schema_ver: String = migrated_conn
            .query_row(
                "SELECT value FROM settings WHERE key = 'schema_version'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(schema_ver, TARGET_SCHEMA_VERSION);

        let (alpha_sent, alpha_created, alpha_recv): (i64, String, String) = migrated_conn
            .query_row(
                "SELECT sent_count, created_at, last_recv_at FROM agents WHERE name = 'alpha'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(alpha_sent, 2);
        assert_eq!(alpha_created, "2026-12-10T01:00:00Z");
        assert_eq!(alpha_recv, "");

        let (beta_sent, beta_recv): (i64, String) = migrated_conn
            .query_row(
                "SELECT sent_count, last_recv_at FROM agents WHERE name = 'beta'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(beta_sent, 0);
        assert_eq!(beta_recv, "2026-12-10T03:00:00Z");

        // Re-running must be a safe no-op.
        let second = run_migrator(&data_dir, None, false).unwrap();
        assert_eq!(second.detected_generation, TARGET_GENERATION);
        assert!(!second.migrated);
        assert!(second.backup_path.is_none());

        let _ = fs::remove_dir_all(&data_dir);
    }

    #[test]
    fn test_migrate_gen1_v001_through_gen5() {
        let data_dir = temp_data_dir("gen1");
        let db_path = data_dir.join("legion.db");

        {
            let file_conn = Connection::open(&db_path).unwrap();
            file_conn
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
                     );
                     INSERT INTO sessions (id, role, groups, last_read_id, last_seen)
                     VALUES ('worker_1', 'Dev', '#all,#dev', 1, '2026-12-07T10:00:00Z');
                     INSERT INTO messages (sender, target, payload, created_at)
                     VALUES ('human', '#dev', 'hello v001', '2026-12-07T10:01:00Z');",
                )
                .unwrap();
        }

        let report = run_migrator(&data_dir, None, false).unwrap();
        assert_eq!(report.detected_generation, 1);
        assert!(report.migrated);
        assert!(data_dir.join("legion.key").exists());

        let key = load_existing_key(&data_dir.join("legion.key")).unwrap();
        let raw = fs::read(&db_path).unwrap();
        assert!(raw.starts_with(DB_MAGIC));
        let conn = deserialize_sqlite_bytes(&decrypt_database_bytes(&key, &raw).unwrap()).unwrap();

        let schema_ver: String = conn
            .query_row(
                "SELECT value FROM settings WHERE key = 'schema_version'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(schema_ver, TARGET_SCHEMA_VERSION);

        let agent_count: i64 = conn
            .query_row("SELECT COUNT(*) FROM agents WHERE name = 'worker_1'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(agent_count, 1);

        let channel_count: i64 = conn
            .query_row("SELECT COUNT(*) FROM channels WHERE name = '#dev'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(channel_count, 1);

        let recv_at: String = conn
            .query_row(
                "SELECT last_recv_at FROM agents WHERE name = 'worker_1'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(recv_at, "2026-12-07T10:01:00Z");

        let _ = fs::remove_dir_all(&data_dir);
    }

    #[test]
    fn test_migrate_gen5_v034_to_gen6_and_idempotency() {
        let data_dir = temp_data_dir("gen5");
        let key_path = data_dir.join("legion.key");
        let key = load_or_create_key(&key_path).unwrap();

        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE agents (
                 id TEXT PRIMARY KEY,
                 name TEXT NOT NULL UNIQUE,
                 token TEXT NOT NULL UNIQUE,
                 role TEXT NOT NULL DEFAULT '',
                 description TEXT NOT NULL DEFAULT '',
                 ai_type TEXT NOT NULL DEFAULT '',
                 provider TEXT NOT NULL DEFAULT '',
                 model TEXT NOT NULL DEFAULT '',
                 effort TEXT NOT NULL DEFAULT '',
                 device_info TEXT NOT NULL DEFAULT '',
                 memo TEXT NOT NULL DEFAULT '',
                 avatar_updated_at TEXT NOT NULL DEFAULT '',
                 created_at TEXT NOT NULL DEFAULT '',
                 sent_count INTEGER NOT NULL DEFAULT 0,
                 last_recv_at TEXT NOT NULL DEFAULT '',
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
                 auto_wake INTEGER NOT NULL DEFAULT 1,
                 max_messages INTEGER NOT NULL DEFAULT 0,
                 limit_baseline_count INTEGER NOT NULL DEFAULT 0,
                 created_at TEXT NOT NULL
             );
             CREATE TABLE channel_members (
                 channel_id TEXT NOT NULL,
                 agent_id TEXT NOT NULL,
                 last_read_id INTEGER NOT NULL DEFAULT 0,
                 can_wake INTEGER NOT NULL DEFAULT 0,
                 PRIMARY KEY (channel_id, agent_id),
                 FOREIGN KEY (channel_id) REFERENCES channels(id) ON DELETE CASCADE,
                 FOREIGN KEY (agent_id) REFERENCES agents(id) ON DELETE CASCADE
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
             );
             INSERT INTO settings (key, value) VALUES ('schema_version', '0.3.4');
             INSERT INTO agents (id, name, token, role, last_seen, wake_url, auto_wake)
             VALUES ('agent500000000000000000000000001', 'alpha', 'tok50000000000000000000000000001', 'Dev', '2026-12-12T00:00:00Z', '', 1);
             INSERT INTO channels (id, name, description, auto_wake, created_at)
             VALUES ('chan5000000000000000000000000001', '#general', 'General', 1, '2026-12-12T00:00:00Z');
             INSERT INTO channel_members (channel_id, agent_id, last_read_id, can_wake)
             VALUES ('chan5000000000000000000000000001', 'agent500000000000000000000000001', 0, 1);",
        )
        .unwrap();

        let serialized = conn.serialize(DatabaseName::Main).unwrap();
        let encrypted = encrypt_database_bytes(&key, &serialized).unwrap();
        fs::write(data_dir.join("legion.db"), &encrypted).unwrap();

        let check_report = run_migrator(&data_dir, None, true).unwrap();
        assert_eq!(check_report.detected_generation, 5);
        assert!(!check_report.migrated);

        let report = run_migrator(&data_dir, None, false).unwrap();
        assert_eq!(report.detected_generation, 5);
        assert!(report.migrated);
        assert!(report.backup_path.as_ref().unwrap().exists());

        let migrated_raw = fs::read(data_dir.join("legion.db")).unwrap();
        let migrated_plain = decrypt_database_bytes(&key, &migrated_raw).unwrap();
        let migrated_conn = deserialize_sqlite_bytes(&migrated_plain).unwrap();

        assert!(has_gen6_columns(&migrated_conn).unwrap());
        let (is_active, scope, color): (i64, String, String) = migrated_conn
            .query_row(
                "SELECT is_active, scope, color FROM agents WHERE name = 'alpha'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(is_active, 1);
        assert_eq!(scope, "shared");
        assert_eq!(color, "");

        let member_active: i64 = migrated_conn
            .query_row(
                "SELECT is_active FROM channel_members WHERE agent_id = 'agent500000000000000000000000001'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(member_active, 1);

        let second = run_migrator(&data_dir, None, false).unwrap();
        assert_eq!(second.detected_generation, TARGET_GENERATION);
        assert!(!second.migrated);
        assert!(second.backup_path.is_none());

        let _ = fs::remove_dir_all(&data_dir);
    }

    #[test]
    fn test_migrate_gen6_v035_to_gen7_and_idempotency() {
        let data_dir = temp_data_dir("gen6");
        let key_path = data_dir.join("legion.key");
        let key = load_or_create_key(&key_path).unwrap();

        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE agents (
                 id TEXT PRIMARY KEY,
                 name TEXT NOT NULL UNIQUE,
                 token TEXT NOT NULL UNIQUE,
                 role TEXT NOT NULL DEFAULT '',
                 description TEXT NOT NULL DEFAULT '',
                 ai_type TEXT NOT NULL DEFAULT '',
                 provider TEXT NOT NULL DEFAULT '',
                 model TEXT NOT NULL DEFAULT '',
                 effort TEXT NOT NULL DEFAULT '',
                 device_info TEXT NOT NULL DEFAULT '',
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
                 auto_wake INTEGER NOT NULL DEFAULT 0
             );
             CREATE TABLE channels (
                 id TEXT PRIMARY KEY,
                 name TEXT NOT NULL UNIQUE,
                 description TEXT NOT NULL DEFAULT '',
                 color TEXT NOT NULL DEFAULT '',
                 topic TEXT NOT NULL DEFAULT '',
                 memo TEXT NOT NULL DEFAULT '',
                 avatar_updated_at TEXT NOT NULL DEFAULT '',
                 system_prompt TEXT NOT NULL DEFAULT '',
                 auto_wake INTEGER NOT NULL DEFAULT 1,
                 max_messages INTEGER NOT NULL DEFAULT 0,
                 limit_baseline_count INTEGER NOT NULL DEFAULT 0,
                 created_at TEXT NOT NULL
             );
             CREATE TABLE channel_members (
                 channel_id TEXT NOT NULL,
                 agent_id TEXT NOT NULL,
                 last_read_id INTEGER NOT NULL DEFAULT 0,
                 can_wake INTEGER NOT NULL DEFAULT 0,
                 is_active INTEGER NOT NULL DEFAULT 1,
                 PRIMARY KEY (channel_id, agent_id),
                 FOREIGN KEY (channel_id) REFERENCES channels(id) ON DELETE CASCADE,
                 FOREIGN KEY (agent_id) REFERENCES agents(id) ON DELETE CASCADE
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
             );
             INSERT INTO settings (key, value) VALUES ('schema_version', '0.3.5');
             INSERT INTO settings (key, value) VALUES ('legion_name', 'SampleStudio');
             INSERT INTO settings (key, value) VALUES ('legion_description', 'Game Studio');
             INSERT INTO agents (id, name, token, role, last_seen, wake_url, auto_wake)
             VALUES ('agent600000000000000000000000001', 'alpha', 'tok60000000000000000000000000001', 'Dev', '2026-12-15T00:00:00Z', '', 1);
             INSERT INTO channels (id, name, description, auto_wake, created_at)
             VALUES ('chan6000000000000000000000000001', '#general', 'General', 1, '2026-12-15T00:00:00Z');
             INSERT INTO channel_members (channel_id, agent_id, last_read_id, can_wake, is_active)
             VALUES ('chan6000000000000000000000000001', 'agent600000000000000000000000001', 0, 1, 1);
             INSERT INTO files (id, name, mime_type, size_bytes, uploader, channel, message_id, created_at)
             VALUES ('file6000000000000000000000000001', 'shot.png', 'image/png', 123, 'human', '#general', 1, '2026-12-15T00:00:00Z');",
        )
        .unwrap();

        let serialized = conn.serialize(DatabaseName::Main).unwrap();
        let encrypted = encrypt_database_bytes(&key, &serialized).unwrap();
        fs::write(data_dir.join("legion.db"), &encrypted).unwrap();

        let check_report = run_migrator(&data_dir, None, true).unwrap();
        assert_eq!(check_report.detected_generation, 6);
        assert!(!check_report.migrated);

        let report = run_migrator(&data_dir, None, false).unwrap();
        assert_eq!(report.detected_generation, 6);
        assert!(report.migrated);
        assert!(report.backup_path.as_ref().unwrap().exists());

        let migrated_raw = fs::read(data_dir.join("legion.db")).unwrap();
        let migrated_plain = decrypt_database_bytes(&key, &migrated_raw).unwrap();
        let migrated_conn = deserialize_sqlite_bytes(&migrated_plain).unwrap();

        assert!(has_gen7_columns(&migrated_conn).unwrap());
        let (ws_id, ws_name, ws_desc): (String, String, String) = migrated_conn
            .query_row(
                "SELECT id, name, description FROM workspaces LIMIT 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(ws_name, "SampleStudio");
        assert_eq!(ws_desc, "Game Studio");

        let default_ws_setting: String = migrated_conn
            .query_row(
                "SELECT value FROM settings WHERE key = 'default_workspace_id'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(default_ws_setting, ws_id);

        let (agent_ws, client_ver): (String, String) = migrated_conn
            .query_row(
                "SELECT workspace_id, client_version FROM agents WHERE id = 'agent600000000000000000000000001'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(agent_ws, ws_id);
        assert_eq!(client_ver, "");

        let channel_ws: String = migrated_conn
            .query_row(
                "SELECT workspace_id FROM channels WHERE id = 'chan6000000000000000000000000001'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(channel_ws, ws_id);

        let file_ws: String = migrated_conn
            .query_row(
                "SELECT workspace_id FROM files WHERE id = 'file6000000000000000000000000001'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(file_ws, ws_id);

        let member_count: i64 = migrated_conn
            .query_row("SELECT COUNT(*) FROM channel_members", [], |row| row.get(0))
            .unwrap();
        assert_eq!(member_count, 1);

        // Second workspace can reuse exact same agent and channel names under UNIQUE(workspace_id, name).
        migrated_conn
            .execute(
                "INSERT INTO workspaces (id, name, description, avatar_updated_at, sort_order, created_at)
                 VALUES ('ws200000000000000000000000000002', 'Second', '', '', 1, '2026-12-15T01:00:00Z')",
                [],
            )
            .unwrap();
        migrated_conn
            .execute(
                "INSERT INTO agents (id, workspace_id, name, token, role, last_seen, wake_url, auto_wake)
                 VALUES ('agent600000000000000000000000002', 'ws200000000000000000000000000002', 'alpha', 'tok60000000000000000000000000002', 'Dev', '2026-12-15T01:00:00Z', '', 1)",
                [],
            )
            .unwrap();
        migrated_conn
            .execute(
                "INSERT INTO channels (id, workspace_id, name, description, auto_wake, created_at)
                 VALUES ('chan6000000000000000000000000002', 'ws200000000000000000000000000002', '#general', 'General 2', 1, '2026-12-15T01:00:00Z')",
                [],
            )
            .unwrap();

        let second = run_migrator(&data_dir, None, false).unwrap();
        assert_eq!(second.detected_generation, TARGET_GENERATION);
        assert!(!second.migrated);
        assert!(second.backup_path.is_none());

        let _ = fs::remove_dir_all(&data_dir);
    }

    #[test]
    fn test_migrate_gen2_v010_through_gen7_full_chain() {
        let data_dir = temp_data_dir("gen2_v010");
        let db_path = data_dir.join("legion.db");

        {
            let file_conn = Connection::open(&db_path).unwrap();
            file_conn
                .execute_batch(
                    "CREATE TABLE sessions (
                         id TEXT PRIMARY KEY,
                         api_key TEXT UNIQUE NOT NULL,
                         role TEXT NOT NULL DEFAULT '',
                         last_read_id INTEGER NOT NULL DEFAULT 0,
                         last_seen TEXT NOT NULL
                     );
                     CREATE TABLE rooms (
                         name TEXT PRIMARY KEY,
                         description TEXT NOT NULL DEFAULT '',
                         created_at TEXT NOT NULL
                     );
                     CREATE TABLE room_members (
                         room_name TEXT NOT NULL,
                         session_id TEXT NOT NULL,
                         PRIMARY KEY (room_name, session_id)
                     );
                     CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                     CREATE TABLE messages (
                         id INTEGER PRIMARY KEY AUTOINCREMENT,
                         sender TEXT NOT NULL,
                         target TEXT NOT NULL,
                         payload TEXT NOT NULL,
                         created_at TEXT NOT NULL
                     );
                     INSERT INTO settings (key, value) VALUES ('user_name', 'ddukbaek');
                     INSERT INTO sessions (id, api_key, role, last_read_id, last_seen)
                     VALUES ('agent_v010', 'legacy_key_010', 'Dev', 1, '2026-12-08T10:00:00Z');
                     INSERT INTO rooms (name, description, created_at)
                     VALUES ('#legacy', 'v0.1.0 room', '2026-12-08T09:00:00Z');
                     INSERT INTO room_members (room_name, session_id)
                     VALUES ('#legacy', 'agent_v010');
                     INSERT INTO messages (sender, target, payload, created_at)
                     VALUES ('ddukbaek', '#legacy', 'hello from v0.1.0', '2026-12-08T10:05:00Z');",
                )
                .unwrap();
        }

        let report = run_migrator(&data_dir, None, false).unwrap();
        assert_eq!(report.detected_generation, 2);
        assert_eq!(report.target_generation, TARGET_GENERATION);
        assert!(report.migrated);
        assert!(!report.downgraded);
        assert!(report.backup_path.as_ref().unwrap().exists());

        let key = load_existing_key(&data_dir.join("legion.key")).unwrap();
        let raw = fs::read(&db_path).unwrap();
        let conn = deserialize_sqlite_bytes(&decrypt_database_bytes(&key, &raw).unwrap()).unwrap();
        assert!(has_gen7_columns(&conn).unwrap());

        let ws_count: i64 = conn
            .query_row("SELECT COUNT(*) FROM workspaces", [], |row| row.get(0))
            .unwrap();
        assert_eq!(ws_count, 1);

        let default_ws_id: String = conn
            .query_row(
                "SELECT value FROM settings WHERE key = 'default_workspace_id'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let schema_ver: String = conn
            .query_row(
                "SELECT value FROM settings WHERE key = 'schema_version'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(schema_ver, TARGET_SCHEMA_VERSION);

        let (agent_token, agent_ws): (String, String) = conn
            .query_row(
                "SELECT token, workspace_id FROM agents WHERE name = 'agent_v010'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(agent_token, "legacy_key_010");
        assert_eq!(agent_ws, default_ws_id);

        let (chan_id, chan_ws): (String, String) = conn
            .query_row(
                "SELECT id, workspace_id FROM channels WHERE name = '#legacy'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(chan_ws, default_ws_id);

        let seg_path = data_dir.join("channels").join(&chan_id).join("000001");
        assert!(seg_path.exists());
        let msgs = read_segment_file(&seg_path, &key).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].payload, "hello from v0.1.0");

        let second = run_migrator(&data_dir, None, false).unwrap();
        assert_eq!(second.detected_generation, TARGET_GENERATION);
        assert!(!second.migrated);

        let _ = fs::remove_dir_all(&data_dir);
    }

    #[test]
    fn test_migrate_gen3_v020_through_gen7_full_chain() {
        let data_dir = temp_data_dir("gen3_v020");
        let db_path = data_dir.join("legion.db");

        {
            let file_conn = Connection::open(&db_path).unwrap();
            file_conn
                .execute_batch(
                    "CREATE TABLE sessions (
                         id TEXT PRIMARY KEY,
                         uid TEXT UNIQUE NOT NULL,
                         api_key TEXT UNIQUE NOT NULL,
                         role TEXT NOT NULL DEFAULT '',
                         last_read_id INTEGER NOT NULL DEFAULT 0,
                         last_seen TEXT NOT NULL,
                         wake_url TEXT NOT NULL DEFAULT '',
                         auto_wake INTEGER NOT NULL DEFAULT 0
                     );
                     CREATE TABLE rooms (
                         name TEXT PRIMARY KEY,
                         id TEXT UNIQUE NOT NULL,
                         description TEXT NOT NULL DEFAULT '',
                         created_at TEXT NOT NULL,
                         auto_wake INTEGER NOT NULL DEFAULT 0,
                         system_prompt TEXT NOT NULL DEFAULT ''
                     );
                     CREATE TABLE room_members (
                         room_name TEXT NOT NULL,
                         session_id TEXT NOT NULL,
                         last_read_id INTEGER NOT NULL DEFAULT 0,
                         PRIMARY KEY (room_name, session_id)
                     );
                     CREATE TABLE attachments (
                         id TEXT PRIMARY KEY,
                         message_id INTEGER,
                         room TEXT NOT NULL,
                         sender TEXT NOT NULL,
                         filename TEXT NOT NULL,
                         mime_type TEXT NOT NULL,
                         size_bytes INTEGER NOT NULL,
                         created_at TEXT NOT NULL
                     );
                     CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                     INSERT INTO sessions (id, uid, api_key, role, last_read_id, last_seen, wake_url, auto_wake)
                     VALUES ('coder', 'uid02000000000000000000000000001', 'tok020', 'Coder', 0, '2026-12-09T00:00:00Z', '', 1);
                     INSERT INTO rooms (name, id, description, created_at, auto_wake, system_prompt)
                     VALUES ('#dev', 'chan0200000000000000000000000001', 'Dev', '2026-12-09T00:00:00Z', 1, 'Be concise');
                     INSERT INTO room_members (room_name, session_id, last_read_id)
                     VALUES ('#dev', 'coder', 0);
                     INSERT INTO attachments (id, message_id, room, sender, filename, mime_type, size_bytes, created_at)
                     VALUES ('att020', 5, '#dev', 'coder', 'spec.md', 'text/markdown', 42, '2026-12-09T00:01:00Z');",
                )
                .unwrap();
        }

        let report = run_migrator(&data_dir, None, false).unwrap();
        assert_eq!(report.detected_generation, 3);
        assert!(report.migrated);

        let key = load_existing_key(&data_dir.join("legion.key")).unwrap();
        let raw = fs::read(&db_path).unwrap();
        let conn = deserialize_sqlite_bytes(&decrypt_database_bytes(&key, &raw).unwrap()).unwrap();
        assert!(has_gen7_columns(&conn).unwrap());
        let file_name: String = conn
            .query_row("SELECT name FROM files WHERE id = 'att020'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(file_name, "spec.md");

        let _ = fs::remove_dir_all(&data_dir);
    }

    #[test]
    fn test_downgrade_gen7_to_gen6_requires_confirmation_and_preserves_default_workspace() {
        let data_dir = temp_data_dir("downgrade_gen7_to_gen6");
        let key = load_or_create_key(&data_dir.join("legion.key")).unwrap();
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE workspaces (
                 id TEXT PRIMARY KEY,
                 name TEXT NOT NULL UNIQUE,
                 description TEXT NOT NULL DEFAULT '',
                 color TEXT NOT NULL DEFAULT '',
                 avatar_updated_at TEXT NOT NULL DEFAULT '',
                 sort_order INTEGER NOT NULL DEFAULT 0,
                 created_at TEXT NOT NULL DEFAULT ''
             );
             CREATE TABLE agents (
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
             CREATE TABLE channels (
                 id TEXT PRIMARY KEY,
                 workspace_id TEXT NOT NULL DEFAULT '',
                 name TEXT NOT NULL,
                 description TEXT NOT NULL DEFAULT '',
                 color TEXT NOT NULL DEFAULT '',
                 topic TEXT NOT NULL DEFAULT '',
                 memo TEXT NOT NULL DEFAULT '',
                 avatar_updated_at TEXT NOT NULL DEFAULT '',
                 system_prompt TEXT NOT NULL DEFAULT '',
                 auto_wake INTEGER NOT NULL DEFAULT 1,
                 max_messages INTEGER NOT NULL DEFAULT 0,
                 limit_baseline_count INTEGER NOT NULL DEFAULT 0,
                 created_at TEXT NOT NULL,
                 UNIQUE(workspace_id, name)
             );
             CREATE TABLE channel_members (
                 channel_id TEXT NOT NULL,
                 agent_id TEXT NOT NULL,
                 last_read_id INTEGER NOT NULL DEFAULT 0,
                 can_wake INTEGER NOT NULL DEFAULT 0,
                 is_active INTEGER NOT NULL DEFAULT 1,
                 PRIMARY KEY (channel_id, agent_id),
                 FOREIGN KEY (channel_id) REFERENCES channels(id) ON DELETE CASCADE,
                 FOREIGN KEY (agent_id) REFERENCES agents(id) ON DELETE CASCADE
             );
             CREATE TABLE files (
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
             CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
             INSERT INTO workspaces (id, name, description, sort_order, created_at)
             VALUES ('ws1', 'Primary', 'Main WS', 0, '2026-12-16T00:00:00Z'),
                    ('ws2', 'Secondary', 'Extra WS', 1, '2026-12-16T00:00:00Z');
             INSERT INTO settings (key, value) VALUES ('schema_version', '0.3.7'), ('default_workspace_id', 'ws1');
             INSERT INTO agents (id, workspace_id, name, token, role, client_version, last_seen)
             VALUES ('a1', 'ws1', 'alpha', 't1', 'Dev', '0.3.7', '2026-12-16T00:00:00Z'),
                    ('a2', 'ws2', 'alpha', 't2', 'Extra', '0.3.7', '2026-12-16T00:00:00Z');
             INSERT INTO channels (id, workspace_id, name, description, created_at)
             VALUES ('c1', 'ws1', '#general', 'Primary chan', '2026-12-16T00:00:00Z'),
                    ('c2', 'ws2', '#general', 'Extra chan', '2026-12-16T00:00:00Z');
             INSERT INTO channel_members (channel_id, agent_id) VALUES ('c1', 'a1'), ('c2', 'a2');
             INSERT INTO files (id, workspace_id, name, mime_type, size_bytes, uploader, channel, created_at)
             VALUES ('f1', 'ws1', 'keep.txt', 'text/plain', 10, 'alpha', '#general', '2026-12-16T00:00:00Z'),
                    ('f2', 'ws2', 'drop.txt', 'text/plain', 10, 'alpha', '#general', '2026-12-16T00:00:00Z');",
        )
        .unwrap();
        let serialized = conn.serialize(DatabaseName::Main).unwrap();
        let db_path = data_dir.join("legion.db");
        fs::write(&db_path, &encrypt_database_bytes(&key, &serialized).unwrap()).unwrap();

        // Check-only reports downgrade without altering DB.
        let check_report = run_migrator_with_options(&data_dir, None, true, Some("0.3.5"), false).unwrap();
        assert!(check_report.downgraded);
        assert!(!check_report.migrated);

        // Confirmed downgrade executes and saves .bak backup.
        let down_report = run_migrator_with_options(&data_dir, None, false, Some("0.3.5"), true).unwrap();
        assert!(down_report.downgraded);
        assert!(down_report.migrated);
        assert!(down_report.backup_path.as_ref().unwrap().exists());

        let after_raw = fs::read(&db_path).unwrap();
        let after_conn = deserialize_sqlite_bytes(&decrypt_database_bytes(&key, &after_raw).unwrap()).unwrap();
        assert!(!table_exists(&after_conn, "workspaces").unwrap());
        assert!(has_gen6_columns(&after_conn).unwrap());
        assert!(!table_columns(&after_conn, "agents").unwrap().contains("workspace_id"));
        let schema_ver: String = after_conn
            .query_row("SELECT value FROM settings WHERE key = 'schema_version'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(schema_ver, "0.3.5");
        let agent_count: i64 = after_conn
            .query_row("SELECT COUNT(*) FROM agents", [], |r| r.get(0))
            .unwrap();
        let file_count: i64 = after_conn
            .query_row("SELECT COUNT(*) FROM files", [], |r| r.get(0))
            .unwrap();
        assert_eq!(agent_count, 1);
        assert_eq!(file_count, 1);

        let _ = fs::remove_dir_all(&data_dir);
    }

    #[test]
    fn test_downgrade_future_schema_v090_to_gen7_reconciles_columns() {
        let data_dir = temp_data_dir("downgrade_v090");
        let key = load_or_create_key(&data_dir.join("legion.key")).unwrap();
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE workspaces (
                 id TEXT PRIMARY KEY,
                 name TEXT NOT NULL UNIQUE,
                 description TEXT NOT NULL DEFAULT '',
                 color TEXT NOT NULL DEFAULT '',
                 avatar_updated_at TEXT NOT NULL DEFAULT '',
                 sort_order INTEGER NOT NULL DEFAULT 0,
                 created_at TEXT NOT NULL DEFAULT '',
                 future_col TEXT NOT NULL DEFAULT 'x'
             );
             CREATE TABLE agents (
                 id TEXT PRIMARY KEY,
                 workspace_id TEXT NOT NULL DEFAULT '',
                 name TEXT NOT NULL,
                 token TEXT NOT NULL UNIQUE,
                 role TEXT NOT NULL DEFAULT '',
                 last_seen TEXT NOT NULL,
                 future_agent_col INTEGER NOT NULL DEFAULT 7,
                 UNIQUE(workspace_id, name)
             );
             CREATE TABLE channels (
                 id TEXT PRIMARY KEY,
                 workspace_id TEXT NOT NULL DEFAULT '',
                 name TEXT NOT NULL,
                 description TEXT NOT NULL DEFAULT '',
                 created_at TEXT NOT NULL,
                 UNIQUE(workspace_id, name)
             );
             CREATE TABLE channel_members (
                 channel_id TEXT NOT NULL,
                 agent_id TEXT NOT NULL,
                 last_read_id INTEGER NOT NULL DEFAULT 0,
                 PRIMARY KEY (channel_id, agent_id)
             );
             CREATE TABLE files (
                 id TEXT PRIMARY KEY,
                 workspace_id TEXT NOT NULL DEFAULT '',
                 name TEXT NOT NULL,
                 mime_type TEXT NOT NULL,
                 size_bytes INTEGER NOT NULL,
                 uploader TEXT NOT NULL,
                 channel TEXT NOT NULL DEFAULT '',
                 created_at TEXT NOT NULL
             );
             CREATE TABLE future_only_table (id TEXT PRIMARY KEY);
             CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
             INSERT INTO settings (key, value) VALUES ('schema_version', '0.9.0'), ('default_workspace_id', 'ws1');
             INSERT INTO workspaces (id, name, created_at, future_col) VALUES ('ws1', 'FutureWS', '2026-12-16T00:00:00Z', 'val');
             INSERT INTO agents (id, workspace_id, name, token, role, last_seen, future_agent_col)
             VALUES ('a1', 'ws1', 'future_agent', 'tok9', 'QA', '2026-12-16T00:00:00Z', 9);
             INSERT INTO channels (id, workspace_id, name, description, created_at)
             VALUES ('c1', 'ws1', '#general', 'Future', '2026-12-16T00:00:00Z');",
        )
        .unwrap();
        let serialized = conn.serialize(DatabaseName::Main).unwrap();
        let db_path = data_dir.join("legion.db");
        fs::write(&db_path, &encrypt_database_bytes(&key, &serialized).unwrap()).unwrap();

        let report = run_migrator_with_options(&data_dir, None, false, None, true).unwrap();
        assert!(report.downgraded);
        assert!(report.migrated);

        let after_raw = fs::read(&db_path).unwrap();
        let after_conn = deserialize_sqlite_bytes(&decrypt_database_bytes(&key, &after_raw).unwrap()).unwrap();
        assert!(!table_exists(&after_conn, "future_only_table").unwrap());
        assert!(!table_columns(&after_conn, "workspaces").unwrap().contains("future_col"));
        assert!(!table_columns(&after_conn, "agents").unwrap().contains("future_agent_col"));
        assert!(has_gen7_columns(&after_conn).unwrap());
        let name: String = after_conn
            .query_row("SELECT name FROM agents WHERE id = 'a1'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(name, "future_agent");

        let _ = fs::remove_dir_all(&data_dir);
    }
}
