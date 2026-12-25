use crate::db::{StoreError, StoreResult};
use aes_gcm::aead::{Aead, AeadCore, KeyInit, OsRng};
use aes_gcm::{Aes256Gcm, Key, Nonce};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Mutex;

pub const SEGMENT_MAGIC: &[u8; 6] = b"LGNLG1";
pub const DEFAULT_SEGMENT_MAX_BYTES: u64 = 16 * 1024 * 1024;
const NONCE_LEN: usize = 12;
const AES_GCM_TAG_LEN: usize = 16;
const TAIL_CACHE_LIMIT: usize = 500;

fn is_false(value: &bool) -> bool {
    !*value
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredMessage {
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

#[derive(Debug, Clone)]
pub struct MessageIndexEntry {
    pub id: i64,
    pub sender_id: Option<String>,
    pub sender: String,
    pub target_id: Option<String>,
    pub target: String,
    pub at_mention_excerpt: Option<String>,
}

fn build_at_mention_excerpt(payload: &str) -> Option<String> {
    if !payload.contains('@') {
        return None;
    }
    let mut excerpt = String::new();
    for (at_byte_index, _) in payload.match_indices('@') {
        let start_byte_index = payload[..at_byte_index]
            .char_indices()
            .next_back()
            .map(|(byte_pos, _)| byte_pos)
            .unwrap_or(0);
        let after_at_slice = &payload[at_byte_index..];
        let end_offset = after_at_slice
            .char_indices()
            .nth(80)
            .map(|(byte_pos, _)| byte_pos)
            .unwrap_or(after_at_slice.len());
        if !excerpt.is_empty() {
            excerpt.push(' ');
        }
        excerpt.push_str(&payload[start_byte_index..at_byte_index + end_offset]);
    }
    Some(excerpt.to_lowercase())
}

impl MessageIndexEntry {
    pub fn from_message(message: &StoredMessage) -> Self {
        Self {
            id: message.id,
            sender_id: message.sender_id.clone(),
            sender: message.sender.clone(),
            target_id: message.target_id.clone(),
            target: message.target.clone(),
            at_mention_excerpt: build_at_mention_excerpt(&message.payload),
        }
    }
}

#[derive(Debug, Clone)]
struct SegmentMeta {
    number: u32,
    path: PathBuf,
    size_bytes: u64,
    count: usize,
}

#[derive(Debug, Clone, Default)]
struct StreamState {
    segments: Vec<SegmentMeta>,
    tail_cache: VecDeque<StoredMessage>,
    index: Vec<MessageIndexEntry>,
    has_older_segments: bool,
    max_id: i64,
    conv_count: usize,
}

fn is_channel_stream_key(stream_key: &str) -> bool {
    !matches!(stream_key, "_broadcast" | "_dm" | "_misc")
}

fn fill_missing_channel_target_id(stream_key: &str, message: &mut StoredMessage) {
    if is_channel_stream_key(stream_key) && message.target_id.is_none() {
        message.target_id = Some(stream_key.to_string());
    }
}

#[derive(Debug, Clone)]
struct DiskConfig {
    channels_dir: PathBuf,
    key: [u8; 32],
    max_segment_bytes: u64,
}

pub struct SegmentStore {
    disk: Option<DiskConfig>,
    streams: Mutex<HashMap<String, StreamState>>,
    next_message_id: AtomicI64,
}

impl SegmentStore {
    fn lock_streams(&self) -> std::sync::MutexGuard<'_, HashMap<String, StreamState>> {
        match self.streams.lock() {
            Ok(guard) => guard,
            Err(poisoned) => {
                eprintln!("[legion] WARNING: recovered poisoned mutex (segment.streams)");
                poisoned.into_inner()
            }
        }
    }

    /// Creates an in-memory segment store for unit tests.
    #[cfg(test)]
    pub fn open_memory() -> Self {
        Self {
            disk: None,
            streams: Mutex::new(HashMap::new()),
            next_message_id: AtomicI64::new(1),
        }
    }

    /// Opens an existing encrypted segment directory or initializes an empty one on disk.
    pub fn open_disk(
        channels_dir: PathBuf,
        key: [u8; 32],
        max_segment_bytes: u64,
    ) -> StoreResult<Self> {
        let mut loaded_streams: HashMap<String, StreamState> = HashMap::new();
        let mut global_max_id: i64 = 0;

        if channels_dir.is_dir() {
            let mut entries: Vec<(String, PathBuf)> = Vec::new();
            for entry_result in fs::read_dir(&channels_dir)? {
                let entry = entry_result?;
                let entry_path = entry.path();
                if entry_path.is_dir() {
                    if let Some(directory_name) = entry_path.file_name().and_then(|value| value.to_str()) {
                        entries.push((directory_name.to_string(), entry_path));
                    }
                }
            }
            entries.sort_by(|left, right| left.0.cmp(&right.0));

            for (stream_key, stream_directory) in entries {
                let state = load_stream_state(&stream_key, &stream_directory, &key)?;
                if state.max_id > global_max_id {
                    global_max_id = state.max_id;
                }
                loaded_streams.insert(stream_key, state);
            }
        }

        let effective_max_bytes = max_segment_bytes.max(1);
        Ok(Self {
            disk: Some(DiskConfig {
                channels_dir,
                key,
                max_segment_bytes: effective_max_bytes,
            }),
            streams: Mutex::new(loaded_streams),
            next_message_id: AtomicI64::new(global_max_id + 1),
        })
    }

    /// Assigns the next global message ID and appends a message frame to the stream's active segment.
    pub fn append(&self, stream_key: &str, mut message: StoredMessage) -> StoreResult<StoredMessage> {
        let mut streams_guard = self.lock_streams();
        let assigned_id = self.next_message_id.fetch_add(1, Ordering::SeqCst);
        message.id = assigned_id;

        let state = streams_guard.entry(stream_key.to_string()).or_default();

        if let Some(ref disk_config) = self.disk {
            let frame_bytes = encode_message_frame(&disk_config.key, &message)?;
            let stream_directory = disk_config.channels_dir.join(stream_key);
            fs::create_dir_all(&stream_directory)?;

            let need_new_segment = match state.segments.last() {
                None => true,
                Some(active) => {
                    active.count > 0 && active.size_bytes >= disk_config.max_segment_bytes
                }
            };

            if need_new_segment {
                let next_number = state
                    .segments
                    .last()
                    .map(|segment| segment.number + 1)
                    .unwrap_or(1);
                let segment_path = stream_directory.join(format_segment_filename(next_number));
                fs::write(&segment_path, SEGMENT_MAGIC)?;
                state.segments.push(SegmentMeta {
                    number: next_number,
                    path: segment_path,
                    size_bytes: SEGMENT_MAGIC.len() as u64,
                    count: 0,
                });
            }

            let active_segment = state.segments.last_mut().ok_or_else(|| {
                StoreError::Io(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    "missing active segment after initialization",
                ))
            })?;

            let mut file = OpenOptions::new()
                .append(true)
                .open(&active_segment.path)?;
            file.write_all(&frame_bytes)?;
            file.flush()?;

            active_segment.size_bytes += frame_bytes.len() as u64;
            active_segment.count += 1;
        }

        state.index.push(MessageIndexEntry::from_message(&message));
        state.tail_cache.push_back(message.clone());
        if self.disk.is_some() && state.tail_cache.len() > TAIL_CACHE_LIMIT {
            state.tail_cache.pop_front();
            state.has_older_segments = true;
        }
        if assigned_id > state.max_id {
            state.max_id = assigned_id;
        }
        if message.sender != "system" {
            state.conv_count += 1;
        }

        Ok(message)
    }

    /// Returns the count of non-system conversation messages in the given stream.
    pub fn stream_conversation_count(&self, stream_key: &str) -> i64 {
        let streams_guard = self.lock_streams();
        streams_guard
            .get(stream_key)
            .map(|state| state.conv_count as i64)
            .unwrap_or(0)
    }

    /// Returns the highest message ID stored in the given stream, or 0 if empty.
    pub fn stream_max_id(&self, stream_key: &str) -> i64 {
        let streams_guard = self.lock_streams();
        streams_guard
            .get(stream_key)
            .map(|state| state.max_id)
            .unwrap_or(0)
    }

    /// Visits every indexed message entry strictly after `after_id` in ascending ID order without touching disk.
    pub fn visit_stream_index_after<F>(&self, stream_key: &str, after_id: i64, mut visitor: F)
    where
        F: FnMut(&MessageIndexEntry),
    {
        let streams_guard = self.lock_streams();
        let Some(state) = streams_guard.get(stream_key) else {
            return;
        };
        if state.max_id <= after_id || state.index.is_empty() {
            return;
        }
        let start_index = state.index.partition_point(|entry| entry.id <= after_id);
        for entry in &state.index[start_index..] {
            visitor(entry);
        }
    }

    /// Reads messages strictly after `after_id` from one stream in ascending ID order.
    pub fn read_stream_after(
        &self,
        stream_key: &str,
        after_id: i64,
        limit: Option<usize>,
    ) -> StoreResult<Vec<StoredMessage>> {
        let snapshot = {
            let streams_guard = self.lock_streams();
            streams_guard.get(stream_key).cloned()
        };
        let Some(state) = snapshot else {
            return Ok(Vec::new());
        };
        if state.max_id <= after_id {
            return Ok(Vec::new());
        }

        let can_serve_from_cache = if self.disk.is_none() || !state.has_older_segments {
            true
        }
        else if let Some(first_cached) = state.tail_cache.front() {
            first_cached.id <= after_id
        }
        else {
            false
        };

        if can_serve_from_cache {
            let mut matched = Vec::new();
            for message in &state.tail_cache {
                if message.id > after_id {
                    matched.push(message.clone());
                    if let Some(max_items) = limit {
                        if matched.len() >= max_items {
                            break;
                        }
                    }
                }
            }
            return Ok(matched);
        }

        let Some(ref disk_config) = self.disk else {
            return Ok(Vec::new());
        };

        let mut collected = Vec::new();
        for segment in &state.segments {
            let (records, _) = read_segment_file(&segment.path, &disk_config.key, false)?;
            for mut record in records {
                fill_missing_channel_target_id(stream_key, &mut record);
                if record.id > after_id {
                    collected.push(record);
                    if let Some(max_items) = limit {
                        if collected.len() >= max_items {
                            return Ok(collected);
                        }
                    }
                }
            }
        }
        Ok(collected)
    }

    /// Reads every message from a single stream in ascending ID order.
    pub fn read_stream_all(&self, stream_key: &str) -> StoreResult<Vec<StoredMessage>> {
        let snapshot = {
            let streams_guard = self.lock_streams();
            streams_guard.get(stream_key).cloned()
        };
        let Some(state) = snapshot else {
            return Ok(Vec::new());
        };

        if self.disk.is_none() || !state.has_older_segments {
            return Ok(state.tail_cache.into_iter().collect());
        }

        let Some(ref disk_config) = self.disk else {
            return Ok(Vec::new());
        };

        let mut all_records = Vec::new();
        for segment in &state.segments {
            let (mut records, _) = read_segment_file(&segment.path, &disk_config.key, false)?;
            for record in &mut records {
                fill_missing_channel_target_id(stream_key, record);
            }
            all_records.extend(records);
        }
        Ok(all_records)
    }

    /// Reads up to `limit` most recent messages from a single stream in ascending ID order.
    pub fn read_stream_tail(&self, stream_key: &str, limit: usize) -> StoreResult<Vec<StoredMessage>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let snapshot = {
            let streams_guard = self.lock_streams();
            streams_guard.get(stream_key).cloned()
        };
        let Some(state) = snapshot else {
            return Ok(Vec::new());
        };

        if self.disk.is_none() || !state.has_older_segments || state.tail_cache.len() >= limit {
            let start_index = state.tail_cache.len().saturating_sub(limit);
            return Ok(state.tail_cache.into_iter().skip(start_index).collect());
        }

        let Some(ref disk_config) = self.disk else {
            return Ok(Vec::new());
        };

        let mut chunks: Vec<Vec<StoredMessage>> = Vec::new();
        let mut accumulated_count: usize = 0;
        for segment in state.segments.iter().rev() {
            let (mut records, _) = read_segment_file(&segment.path, &disk_config.key, false)?;
            for record in &mut records {
                fill_missing_channel_target_id(stream_key, record);
            }
            accumulated_count += records.len();
            chunks.push(records);
            if accumulated_count >= limit {
                break;
            }
        }
        chunks.reverse();
        let mut combined = Vec::with_capacity(accumulated_count);
        for chunk in chunks {
            combined.extend(chunk);
        }
        let start_index = combined.len().saturating_sub(limit);
        Ok(combined.split_off(start_index))
    }

    /// Reads up to `limit` messages strictly after `after_id` merged across all streams.
    pub fn read_all_streams_after(
        &self,
        after_id: i64,
        limit: usize,
    ) -> StoreResult<Vec<StoredMessage>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let keys = self.stream_keys();
        let mut merged = Vec::new();
        for stream_key in keys {
            let items = self.read_stream_after(&stream_key, after_id, None)?;
            merged.extend(items);
        }
        merged.sort_by_key(|message| message.id);
        merged.truncate(limit);
        Ok(merged)
    }

    /// Reads the `limit` most recent messages merged across all streams in ascending ID order.
    pub fn read_all_streams_recent(&self, limit: usize) -> StoreResult<Vec<StoredMessage>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let keys = self.stream_keys();
        let mut merged = Vec::new();
        for stream_key in keys {
            let items = self.read_stream_tail(&stream_key, limit)?;
            merged.extend(items);
        }
        merged.sort_by_key(|message| message.id);
        let start_index = merged.len().saturating_sub(limit);
        Ok(merged.split_off(start_index))
    }

    /// Deletes a stream's in-memory cache and on-disk segment directory.
    pub fn delete_stream(&self, stream_key: &str) -> StoreResult<()> {
        {
            let mut streams_guard = self.lock_streams();
            streams_guard.remove(stream_key);
        }
        if let Some(ref disk_config) = self.disk {
            let stream_directory = disk_config.channels_dir.join(stream_key);
            if stream_directory.exists() {
                fs::remove_dir_all(stream_directory)?;
            }
        }
        Ok(())
    }

    /// Looks up a single message by ID across all streams (tail cache first, then older segments on disk).
    pub fn find_message_by_id(&self, message_id: i64) -> StoreResult<Option<(String, StoredMessage)>> {
        if message_id <= 0 {
            return Ok(None);
        }
        let mut older_streams_to_scan: Vec<(String, Vec<SegmentMeta>)> = Vec::new();
        {
            let streams_guard = self.lock_streams();
            for (stream_key, stream_state) in streams_guard.iter() {
                if stream_state.max_id < message_id {
                    continue;
                }
                for message in &stream_state.tail_cache {
                    if message.id == message_id {
                        return Ok(Some((stream_key.clone(), message.clone())));
                    }
                }
                if stream_state.has_older_segments {
                    older_streams_to_scan.push((stream_key.clone(), stream_state.segments.clone()));
                }
            }
        }

        let Some(ref disk_config) = self.disk else {
            return Ok(None);
        };

        for (stream_key, segments) in older_streams_to_scan {
            for segment in segments {
                let (records, _) = read_segment_file(&segment.path, &disk_config.key, false)?;
                for mut record in records {
                    if record.id == message_id {
                        fill_missing_channel_target_id(&stream_key, &mut record);
                        return Ok(Some((stream_key, record)));
                    }
                }
            }
        }

        Ok(None)
    }

    /// Finds multiple messages by ID in one pass (RAM tail_cache first, then reverse disk scan).
    pub fn find_messages_by_ids(
        &self,
        message_ids: &HashSet<i64>,
    ) -> StoreResult<HashMap<i64, StoredMessage>> {
        let mut remaining: HashSet<i64> = message_ids
            .iter()
            .copied()
            .filter(|id| *id > 0)
            .collect();
        let mut found: HashMap<i64, StoredMessage> = HashMap::new();
        if remaining.is_empty() {
            return Ok(found);
        }

        let min_target_id = *remaining.iter().min().unwrap_or(&0);
        let mut older_streams_to_scan: Vec<(String, Vec<SegmentMeta>)> = Vec::new();
        {
            let streams_guard = self.lock_streams();
            for (stream_key, stream_state) in streams_guard.iter() {
                if stream_state.max_id < min_target_id {
                    continue;
                }
                for message in &stream_state.tail_cache {
                    if remaining.remove(&message.id) {
                        found.insert(message.id, message.clone());
                        if remaining.is_empty() {
                            return Ok(found);
                        }
                    }
                }
                if stream_state.has_older_segments {
                    older_streams_to_scan.push((stream_key.clone(), stream_state.segments.clone()));
                }
            }
        }

        if remaining.is_empty() {
            return Ok(found);
        }
        let Some(ref disk_config) = self.disk else {
            return Ok(found);
        };

        for (stream_key, segments) in older_streams_to_scan {
            for segment in segments.iter().rev() {
                let (records, _) = read_segment_file(&segment.path, &disk_config.key, false)?;
                for mut record in records {
                    if remaining.remove(&record.id) {
                        fill_missing_channel_target_id(&stream_key, &mut record);
                        found.insert(record.id, record);
                        if remaining.is_empty() {
                            return Ok(found);
                        }
                    }
                }
            }
        }

        Ok(found)
    }

    /// Returns all known stream keys sorted ascending.
    pub fn stream_keys(&self) -> Vec<String> {
        let streams_guard = self.lock_streams();
        let mut keys: Vec<String> = streams_guard.keys().cloned().collect();
        keys.sort();
        keys
    }

    /// Returns a zero-I/O snapshot of in-memory index/cache usage and per-stream disk sizes.
    pub fn memory_stats(&self) -> SegmentMemoryStats {
        let streams_guard = self.lock_streams();
        let mut segment_count: usize = 0;
        let mut total_bytes: u64 = 0;
        let mut indexed_messages: usize = 0;
        let mut tail_cached_messages: usize = 0;
        let mut per_stream: Vec<StreamStorageEntry> = Vec::with_capacity(streams_guard.len());

        for (stream_key, state) in streams_guard.iter() {
            let stream_segment_count = state.segments.len();
            let stream_disk_bytes: u64 = state
                .segments
                .iter()
                .map(|segment| segment.size_bytes)
                .sum();
            segment_count += stream_segment_count;
            total_bytes = total_bytes.saturating_add(stream_disk_bytes);
            indexed_messages += state.index.len();
            tail_cached_messages += state.tail_cache.len();
            per_stream.push(StreamStorageEntry {
                stream_key: stream_key.clone(),
                message_count: state.conv_count,
                segment_count: stream_segment_count,
                disk_bytes: stream_disk_bytes,
            });
        }

        SegmentMemoryStats {
            stream_count: streams_guard.len(),
            segment_count,
            total_bytes,
            indexed_messages,
            tail_cached_messages,
            per_stream,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct StreamStorageEntry {
    pub stream_key: String,
    pub message_count: usize,
    pub segment_count: usize,
    pub disk_bytes: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct SegmentMemoryStats {
    pub stream_count: usize,
    pub segment_count: usize,
    pub total_bytes: u64,
    pub indexed_messages: usize,
    pub tail_cached_messages: usize,
    pub per_stream: Vec<StreamStorageEntry>,
}

fn format_segment_filename(number: u32) -> String {
    format!("{:06}", number)
}

fn parse_segment_number(filename: &str) -> Option<u32> {
    if filename.len() != 6 || !filename.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    filename.parse::<u32>().ok().filter(|value| *value > 0)
}

fn load_stream_state(stream_key: &str, stream_directory: &Path, key: &[u8; 32]) -> StoreResult<StreamState> {
    let mut numbered_paths: Vec<(u32, PathBuf, u64)> = Vec::new();
    for entry_result in fs::read_dir(stream_directory)? {
        let entry = entry_result?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let Some(filename) = path.file_name().and_then(|value| value.to_str()) else {
            continue;
        };
        let Some(segment_number) = parse_segment_number(filename) else {
            continue;
        };
        let metadata = fs::metadata(&path)?;
        numbered_paths.push((segment_number, path, metadata.len()));
    }
    numbered_paths.sort_by_key(|item| item.0);

    if numbered_paths.is_empty() {
        return Ok(StreamState::default());
    }

    let total_segments = numbered_paths.len();
    let mut segment_metas: Vec<SegmentMeta> = numbered_paths
        .iter()
        .map(|(number, path, size_bytes)| SegmentMeta {
            number: *number,
            path: path.clone(),
            size_bytes: *size_bytes,
            count: 0,
        })
        .collect();

    let mut reverse_chunks: Vec<Vec<StoredMessage>> = Vec::new();
    let mut reverse_index_chunks: Vec<Vec<MessageIndexEntry>> = Vec::new();
    let mut cached_count: usize = 0;
    let mut has_older_segments = false;
    let mut max_id: i64 = 0;
    let mut conv_count: usize = 0;

    for index in (0..total_segments).rev() {
        let is_active = index + 1 == total_segments;
        let path = &segment_metas[index].path;
        let (mut records, valid_size) = read_segment_file(path, key, is_active)?;
        let mut index_chunk: Vec<MessageIndexEntry> = Vec::with_capacity(records.len());
        for record in &mut records {
            fill_missing_channel_target_id(stream_key, record);
            if record.sender != "system" {
                conv_count += 1;
            }
            index_chunk.push(MessageIndexEntry::from_message(record));
        }
        reverse_index_chunks.push(index_chunk);
        segment_metas[index].size_bytes = valid_size;
        segment_metas[index].count = records.len();

        if let Some(last_record) = records.last() {
            if last_record.id > max_id {
                max_id = last_record.id;
            }
        }

        if cached_count < TAIL_CACHE_LIMIT {
            cached_count += records.len();
            reverse_chunks.push(records);
        }
        else {
            has_older_segments = true;
        }

        if cached_count >= TAIL_CACHE_LIMIT && index > 0 {
            has_older_segments = true;
        }
    }

    reverse_chunks.reverse();
    let mut combined = Vec::new();
    for chunk in reverse_chunks {
        combined.extend(chunk);
    }

    reverse_index_chunks.reverse();
    let mut message_index: Vec<MessageIndexEntry> = Vec::new();
    for index_chunk in reverse_index_chunks {
        message_index.extend(index_chunk);
    }

    if combined.len() > TAIL_CACHE_LIMIT {
        let trim_count = combined.len() - TAIL_CACHE_LIMIT;
        combined.drain(0..trim_count);
        has_older_segments = true;
    }

    let tail_cache: VecDeque<StoredMessage> = combined.into_iter().collect();
    Ok(StreamState {
        segments: segment_metas,
        tail_cache,
        index: message_index,
        has_older_segments,
        max_id,
        conv_count,
    })
}

fn encode_message_frame(key: &[u8; 32], message: &StoredMessage) -> StoreResult<Vec<u8>> {
    let plaintext = serde_json::to_vec(message)
        .map_err(|error| StoreError::Crypto(format!("failed to serialize message: {}", error)))?;
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
    let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
    let ciphertext = cipher
        .encrypt(&nonce, plaintext.as_slice())
        .map_err(|_| StoreError::Crypto("failed to encrypt segment frame".to_string()))?;

    let frame_body_len = NONCE_LEN + ciphertext.len();
    let frame_len_u32 = u32::try_from(frame_body_len).map_err(|_| {
        StoreError::Validation("encoded message frame exceeds u32 limit".to_string())
    })?;

    let mut frame = Vec::with_capacity(4 + frame_body_len);
    frame.extend_from_slice(&frame_len_u32.to_le_bytes());
    frame.extend_from_slice(nonce.as_slice());
    frame.extend_from_slice(&ciphertext);
    Ok(frame)
}

fn truncate_segment_file(path: &Path, valid_end_offset: u64) -> StoreResult<()> {
    crate::logging::log_warn(
        "segment",
        &format!(
            "truncated corrupt tail in {} to offset {}",
            path.display(),
            valid_end_offset
        ),
    );
    let file = OpenOptions::new().write(true).open(path)?;
    file.set_len(valid_end_offset)?;
    file.sync_data()?;
    Ok(())
}

/// Reads and decrypts all frames from a segment file. When `truncate_corrupt_tail` is true,
/// any half-written or corrupted tail frame on an active segment is safely truncated away.
pub fn read_segment_file(
    path: &Path,
    key: &[u8; 32],
    truncate_corrupt_tail: bool,
) -> StoreResult<(Vec<StoredMessage>, u64)> {
    let data = fs::read(path)?;
    if data.is_empty() {
        if truncate_corrupt_tail {
            fs::write(path, SEGMENT_MAGIC)?;
            return Ok((Vec::new(), SEGMENT_MAGIC.len() as u64));
        }
        else {
            return Err(StoreError::Crypto(
                "segment file is empty or corrupted".to_string(),
            ));
        }
    }

    if data.len() < SEGMENT_MAGIC.len() || &data[..SEGMENT_MAGIC.len()] != SEGMENT_MAGIC {
        return Err(StoreError::Crypto(
            "unrecognized segment format (expected LGNLG1 file)".to_string(),
        ));
    }

    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
    let mut records = Vec::new();
    let mut offset = SEGMENT_MAGIC.len();
    let mut valid_end_offset = offset;

    while offset < data.len() {
        if offset + 4 > data.len() {
            if truncate_corrupt_tail {
                truncate_segment_file(path, valid_end_offset as u64)?;
                break;
            }
            else {
                return Err(StoreError::Crypto(
                    "truncated frame length header in closed segment".to_string(),
                ));
            }
        }

        let length_bytes: [u8; 4] = [
            data[offset],
            data[offset + 1],
            data[offset + 2],
            data[offset + 3],
        ];
        let frame_len = u32::from_le_bytes(length_bytes) as usize;
        let payload_start = offset + 4;

        if frame_len < NONCE_LEN + AES_GCM_TAG_LEN || payload_start + frame_len > data.len() {
            if truncate_corrupt_tail {
                truncate_segment_file(path, valid_end_offset as u64)?;
                break;
            }
            else {
                return Err(StoreError::Crypto(
                    "truncated frame payload in closed segment".to_string(),
                ));
            }
        }

        let nonce_slice = &data[payload_start..payload_start + NONCE_LEN];
        let ciphertext_slice = &data[payload_start + NONCE_LEN..payload_start + frame_len];
        let nonce = Nonce::from_slice(nonce_slice);

        let plaintext = match cipher.decrypt(nonce, ciphertext_slice) {
            Ok(bytes) => bytes,
            Err(_) => {
                if truncate_corrupt_tail {
                    truncate_segment_file(path, valid_end_offset as u64)?;
                    break;
                }
                else {
                    return Err(StoreError::Crypto(
                        "failed to decrypt segment frame".to_string(),
                    ));
                }
            }
        };

        let message: StoredMessage = match serde_json::from_slice(&plaintext) {
            Ok(parsed) => parsed,
            Err(error) => {
                if truncate_corrupt_tail {
                    truncate_segment_file(path, valid_end_offset as u64)?;
                    break;
                }
                else {
                    return Err(StoreError::Crypto(format!(
                        "corrupted segment message payload: {}",
                        error
                    )));
                }
            }
        };

        records.push(message);
        offset = payload_start + frame_len;
        valid_end_offset = offset;
    }

    Ok((records, valid_end_offset as u64))
}
