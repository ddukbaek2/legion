use reqwest::Client;
use serde_json::{json, Value};
use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

const CHUNKED_UPLOAD_THRESHOLD_BYTES: u64 = 16 * 1024 * 1024;
const DEFAULT_CLIENT_CHUNK_BYTES: usize = 8 * 1024 * 1024;
const MAX_CLIENT_CHUNK_BYTES: usize = 16 * 1024 * 1024;

pub enum FetchedFile {
    Inline {
        filename: String,
        mime_type: String,
        bytes: Vec<u8>,
    },
    Saved {
        mime_type: String,
        path: PathBuf,
        size_bytes: u64,
    },
}

#[derive(Clone, Default)]
pub struct PublishOptions {
    pub files: Vec<String>,
    pub reply_to: Option<i64>,
    pub call_targets: Vec<String>,
    pub call_all: bool,
    pub no_reply: bool,
    pub options: Option<Value>,
}

pub fn build_publish_request_body(
    target: &str,
    payload: &str,
    file_ids: &[String],
    options: &PublishOptions,
) -> Value {
    let mut request_map = serde_json::Map::new();
    request_map.insert("target".to_string(), json!(target));
    request_map.insert("payload".to_string(), json!(payload));
    request_map.insert("piggyback".to_string(), json!(true));
    request_map.insert("file_ids".to_string(), json!(file_ids));

    if let Some(reply_id) = options.reply_to {
        request_map.insert("reply_to".to_string(), json!(reply_id));
    }

    let cleaned_targets: Vec<String> = options
        .call_targets
        .iter()
        .map(|raw| raw.trim().to_string())
        .filter(|value| !value.is_empty())
        .collect();
    if !cleaned_targets.is_empty() {
        request_map.insert("call_targets".to_string(), json!(cleaned_targets));
    }

    if options.call_all {
        request_map.insert("call_all".to_string(), json!(true));
    }

    if options.no_reply {
        request_map.insert("no_reply".to_string(), json!(true));
    }

    if let Some(extra_options) = &options.options {
        request_map.insert("options".to_string(), extra_options.clone());
    }

    Value::Object(request_map)
}

#[derive(Clone)]
pub struct ClientConfig {
    pub host: String,
    pub token: String,
}

#[derive(Clone, Default)]
pub struct HistoryRequest {
    pub channel: Option<String>,
    pub from: Option<String>,
    pub since: Option<String>,
    pub until: Option<String>,
    pub query: Option<String>,
    pub limit: Option<i64>,
    pub before: Option<i64>,
}

impl ClientConfig {
    fn apply_auth(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        request
            .bearer_auth(&self.token)
            .header("X-Vexillum-Version", env!("CARGO_PKG_VERSION"))
    }

    pub async fn me(&self) -> Result<String, Box<dyn std::error::Error>> {
        let client = Client::new();
        let url = format!("{}/api/me", self.host.trim_end_matches('/'));
        let response = self.apply_auth(client.get(&url)).send().await?;
        Ok(response.text().await?)
    }

    #[allow(dead_code)]
    pub async fn publish(
        &self,
        target: &str,
        payload: &str,
    ) -> Result<String, Box<dyn std::error::Error>> {
        self.publish_with_options(target, payload, &PublishOptions::default())
            .await
    }

    pub async fn upload_file(
        &self,
        channel: &str,
        file_path: &str,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let local_path = Path::new(file_path);
        let total_size = fs::metadata(local_path)?.len();
        if total_size == 0 {
            return Err("upload failed: file cannot be empty".into());
        }
        let filename = local_path
            .file_name()
            .and_then(|value| value.to_str())
            .unwrap_or("file.bin");
        let guessed_mime = guess_mime_from_extension(filename);

        if total_size <= CHUNKED_UPLOAD_THRESHOLD_BYTES {
            let file_bytes = fs::read(local_path)?;
            let client = Client::new();
            let url = format!(
                "{}/api/files?filename={}&channel={}",
                self.host.trim_end_matches('/'),
                url_encode_component(filename),
                url_encode_component(channel)
            );
            let response = self
                .apply_auth(
                    client
                        .post(&url)
                        .header("content-type", guessed_mime)
                        .body(file_bytes),
                )
                .send()
                .await?;

            let status = response.status();
            let body_text = response.text().await?;
            if !status.is_success() {
                return Err(format!("upload failed ({}): {}", status, body_text).into());
            }
            let parsed: Value = serde_json::from_str(&body_text)?;
            let file_id = parsed
                .get("id")
                .and_then(|value| value.as_str())
                .ok_or("missing file id in response")?;
            return Ok(file_id.to_string());
        }

        self.upload_file_chunked(channel, local_path, filename, guessed_mime, total_size)
            .await
    }

    async fn upload_file_chunked(
        &self,
        channel: &str,
        local_path: &Path,
        filename: &str,
        mime_type: &str,
        total_size: u64,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let base_url = self.host.trim_end_matches('/');
        let client = Client::builder()
            .timeout(Duration::from_secs(120))
            .build()?;

        let init_url = format!("{}/api/files/uploads", base_url);
        let init_body = json!({
            "channel": channel,
            "filename": filename,
            "content_type": mime_type,
            "total_size": total_size
        });
        let init_response = self
            .apply_auth(client.post(&init_url).json(&init_body))
            .send()
            .await?;
        let init_status = init_response.status();
        let init_text = init_response.text().await?;
        if !init_status.is_success() {
            return Err(format!(
                "chunked upload init failed ({}): {}",
                init_status, init_text
            )
            .into());
        }
        let init_json: Value = serde_json::from_str(&init_text)?;
        let upload_id = init_json
            .get("upload_id")
            .and_then(|value| value.as_str())
            .ok_or("missing upload_id in chunked upload init response")?
            .to_string();
        let chunk_size = init_json
            .get("chunk_size")
            .and_then(|value| value.as_u64())
            .map(|value| (value as usize).clamp(64 * 1024, MAX_CLIENT_CHUNK_BYTES))
            .unwrap_or(DEFAULT_CLIENT_CHUNK_BYTES);

        let upload_result: Result<String, Box<dyn std::error::Error>> = async {
            let mut file = fs::File::open(local_path)?;
            let mut chunk_buffer = vec![0u8; chunk_size];
            let mut chunk_index: u32 = 0;

            loop {
                let bytes_read = read_full_chunk(&mut file, &mut chunk_buffer)?;
                if bytes_read == 0 {
                    break;
                }
                let chunk_url = format!(
                    "{}/api/files/uploads/{}/{}",
                    base_url,
                    url_encode_component(&upload_id),
                    chunk_index
                );
                let chunk_payload = chunk_buffer[..bytes_read].to_vec();
                let part_response = self
                    .apply_auth(
                        client
                            .put(&chunk_url)
                            .header("content-type", "application/octet-stream")
                            .body(chunk_payload),
                    )
                    .send()
                    .await?;
                let part_status = part_response.status();
                if !part_status.is_success() {
                    let error_body = part_response.text().await.unwrap_or_default();
                    return Err(format!(
                        "chunk {} upload failed ({}): {}",
                        chunk_index, part_status, error_body
                    )
                    .into());
                }
                chunk_index = chunk_index
                    .checked_add(1)
                    .ok_or("file chunk index overflow")?;
            }

            let complete_url = format!(
                "{}/api/files/uploads/{}/complete",
                base_url,
                url_encode_component(&upload_id)
            );
            let complete_response = self.apply_auth(client.post(&complete_url)).send().await?;
            let complete_status = complete_response.status();
            let complete_text = complete_response.text().await?;
            if !complete_status.is_success() {
                return Err(format!(
                    "chunked upload complete failed ({}): {}",
                    complete_status, complete_text
                )
                .into());
            }
            let parsed: Value = serde_json::from_str(&complete_text)?;
            let file_id = parsed
                .get("id")
                .and_then(|value| value.as_str())
                .ok_or("missing file id in complete response")?;
            Ok(file_id.to_string())
        }
        .await;

        if upload_result.is_err() {
            let abort_url = format!(
                "{}/api/files/uploads/{}",
                base_url,
                url_encode_component(&upload_id)
            );
            let _ = self.apply_auth(client.delete(&abort_url)).send().await;
        }
        upload_result
    }

    #[allow(dead_code)]
    pub async fn publish_with_files(
        &self,
        target: &str,
        payload: &str,
        files: &[String],
    ) -> Result<String, Box<dyn std::error::Error>> {
        let options = PublishOptions {
            files: files.to_vec(),
            ..PublishOptions::default()
        };
        self.publish_with_options(target, payload, &options).await
    }

    pub async fn publish_with_options(
        &self,
        target: &str,
        payload: &str,
        options: &PublishOptions,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let actual_payload = if payload == "-" {
            let mut buffer = String::new();
            io::stdin().read_to_string(&mut buffer)?;
            buffer.trim_end().to_string()
        }
        else {
            payload.to_string()
        };

        if actual_payload.trim().is_empty() && options.files.is_empty() {
            return Ok("ERR message or -f <file> is required".to_string());
        }

        let upload_channel = if target.trim().is_empty() {
            "*"
        }
        else {
            target
        };

        let mut file_ids = Vec::new();
        for file_path in &options.files {
            let file_id = self.upload_file(upload_channel, file_path).await?;
            file_ids.push(file_id);
        }

        let client = Client::new();
        let url = format!("{}/api/pub", self.host.trim_end_matches('/'));
        let request_body = build_publish_request_body(target, &actual_payload, &file_ids, options);
        let response = self
            .apply_auth(client.post(&url).json(&request_body))
            .send()
            .await?;

        let status = response.status();
        let text = response.text().await?;
        if !status.is_success() {
            return Ok(format!("ERR {} {}", status, text));
        }
        if let Ok(parsed) = serde_json::from_str::<Value>(&text) {
            let unread = parsed
                .get("unread")
                .and_then(|value| value.as_str())
                .unwrap_or("EMPTY");
            if let Some(stopped_msg) = parsed
                .get("stopped")
                .and_then(|value| value.as_str())
                .filter(|value| !value.is_empty())
            {
                if unread == "EMPTY" {
                    return Ok(stopped_msg.to_string());
                }
                return Ok(format!("{}\n{}", stopped_msg, unread));
            }
            let id = parsed.get("id").and_then(|value| value.as_i64()).unwrap_or(0);
            if unread == "EMPTY" {
                return Ok(format!("SENT #{}", id));
            }
            return Ok(format!("SENT #{}\n{}", id, unread));
        }
        Ok(text)
    }

    pub async fn subscribe_scoped(
        &self,
        channel: Option<&str>,
        limit: Option<usize>,
        wait: u64,
        no_ack: bool,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let client = Client::new();
        let mut pairs = vec![format!("wait={}", wait), format!("ack={}", !no_ack)];
        if let Some(trimmed_channel) = channel.map(str::trim).filter(|value| !value.is_empty()) {
            pairs.push(format!("channel={}", url_encode_component(trimmed_channel)));
        }
        if let Some(max_count) = limit {
            pairs.push(format!("limit={}", max_count));
        }
        let url = format!(
            "{}/api/sub?{}",
            self.host.trim_end_matches('/'),
            pairs.join("&")
        );
        let response = self.apply_auth(client.get(&url)).send().await?;
        let status = response.status();
        let text = response.text().await?;
        if !status.is_success() {
            return Ok(format!("ERR {} {}", status, text));
        }
        Ok(text)
    }

    pub async fn history(
        &self,
        request: &HistoryRequest,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let client = Client::new();
        let mut pairs = Vec::new();
        if let Some(channel) = request
            .channel
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            pairs.push(format!("channel={}", url_encode_component(channel)));
        }
        if let Some(from) = request
            .from
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            pairs.push(format!("from={}", url_encode_component(from)));
        }
        if let Some(since) = request
            .since
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            pairs.push(format!("since={}", url_encode_component(since)));
        }
        if let Some(until) = request
            .until
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            pairs.push(format!("until={}", url_encode_component(until)));
        }
        if let Some(query) = request
            .query
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            pairs.push(format!("q={}", url_encode_component(query)));
        }
        if let Some(limit) = request.limit {
            pairs.push(format!("limit={}", limit));
        }
        if let Some(before) = request.before {
            pairs.push(format!("before={}", before));
        }

        let base = format!("{}/api/history", self.host.trim_end_matches('/'));
        let url = if pairs.is_empty() {
            base
        }
        else {
            format!("{}?{}", base, pairs.join("&"))
        };
        let response = self.apply_auth(client.get(&url)).send().await?;
        let status = response.status();
        let text = response.text().await?;
        if !status.is_success() {
            return Ok(format!("ERR {} {}", status, text));
        }
        Ok(text)
    }

    pub async fn who(&self) -> Result<String, Box<dyn std::error::Error>> {
        let client = Client::new();
        let url = format!("{}/api/who", self.host.trim_end_matches('/'));
        let response = self.apply_auth(client.get(&url)).send().await?;
        Ok(response.text().await?)
    }

    pub async fn download_file(
        &self,
        file_id: &str,
        output_override: Option<&str>,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let client = Client::new();
        let url = format!(
            "{}/api/files/{}",
            self.host.trim_end_matches('/'),
            url_encode_component(file_id.trim())
        );
        let mut response = self.apply_auth(client.get(&url)).send().await?;
        let status = response.status();
        let header_filename = response
            .headers()
            .get("content-disposition")
            .and_then(|value| value.to_str().ok())
            .and_then(extract_filename_from_disposition);

        if !status.is_success() {
            let error_body = response.text().await?;
            return Ok(format!("ERR {} {}", status, error_body));
        }

        let output_name = output_override
            .map(str::to_string)
            .or(header_filename)
            .unwrap_or_else(|| format!("{}.bin", file_id.trim()));
        let output_path = Path::new(&output_name);
        if let Some(parent_directory) = output_path.parent() {
            if !parent_directory.as_os_str().is_empty() {
                fs::create_dir_all(parent_directory)?;
            }
        }
        let mut output_file = fs::File::create(output_path)?;
        let mut written_bytes: u64 = 0;
        while let Some(chunk) = response.chunk().await? {
            output_file.write_all(&chunk)?;
            written_bytes += chunk.len() as u64;
        }
        output_file.flush()?;
        Ok(format!("SAVED {} ({} bytes)", output_name, written_bytes))
    }

    pub async fn wait_wake(
        &self,
        timeout_secs: u64,
    ) -> Result<Option<Value>, Box<dyn std::error::Error + Send + Sync>> {
        let clamped_timeout = timeout_secs.clamp(0, 60);
        let client = Client::builder()
            .timeout(Duration::from_secs(clamped_timeout + 10))
            .build()?;
        let url = format!(
            "{}/api/wake/wait?timeout={}",
            self.host.trim_end_matches('/'),
            clamped_timeout
        );
        let response = self.apply_auth(client.get(&url)).send().await?;
        let status = response.status();
        if status == reqwest::StatusCode::NO_CONTENT {
            return Ok(None);
        }
        if !status.is_success() {
            let error_body = response.text().await.unwrap_or_default();
            return Err(format!("wake wait failed ({}): {}", status, error_body).into());
        }
        let parsed: Value = response.json().await?;
        Ok(Some(parsed))
    }

    pub async fn fetch_file_or_stream_to_disk(
        &self,
        file_id: &str,
        save_to: Option<&Path>,
        max_inline_bytes: usize,
    ) -> Result<FetchedFile, Box<dyn std::error::Error + Send + Sync>> {
        let trimmed_id = file_id.trim();
        let client = Client::new();
        let url = format!(
            "{}/api/files/{}",
            self.host.trim_end_matches('/'),
            url_encode_component(trimmed_id)
        );
        let mut response = self.apply_auth(client.get(&url)).send().await?;
        let status = response.status();
        let header_filename = response
            .headers()
            .get("content-disposition")
            .and_then(|value| value.to_str().ok())
            .and_then(extract_filename_from_disposition);
        let mime_type = response
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .unwrap_or("application/octet-stream")
            .to_string();
        let declared_length = response.content_length();

        if !status.is_success() {
            let error_body = response.text().await.unwrap_or_default();
            return Err(format!("ERR {} {}", status, error_body).into());
        }

        let filename = header_filename.unwrap_or_else(|| format!("{}.bin", trimmed_id));
        let default_save_path = || {
            let safe_id = sanitize_cli_filename(trimmed_id);
            let safe_name = sanitize_cli_filename(&filename);
            std::env::temp_dir()
                .join("legion-files")
                .join(format!("{}_{}", safe_id, safe_name))
        };

        let force_stream_to_disk = save_to.is_some()
            || declared_length.map_or(false, |length| length > max_inline_bytes as u64);

        if force_stream_to_disk {
            let target_path = save_to
                .map(Path::to_path_buf)
                .unwrap_or_else(default_save_path);
            let mut file = create_file_with_parents(&target_path)?;
            let mut written_bytes: u64 = 0;
            while let Some(chunk) = response.chunk().await? {
                file.write_all(&chunk)?;
                written_bytes += chunk.len() as u64;
            }
            file.flush()?;
            return Ok(FetchedFile::Saved {
                mime_type,
                path: target_path,
                size_bytes: written_bytes,
            });
        }

        let mut buffer = Vec::new();
        let mut spilled_file: Option<(PathBuf, fs::File, u64)> = None;
        while let Some(chunk) = response.chunk().await? {
            if let Some((_, ref mut file, ref mut written)) = spilled_file {
                file.write_all(&chunk)?;
                *written += chunk.len() as u64;
            }
            else if buffer.len() + chunk.len() > max_inline_bytes {
                let target_path = default_save_path();
                let mut file = create_file_with_parents(&target_path)?;
                file.write_all(&buffer)?;
                file.write_all(&chunk)?;
                let written = (buffer.len() + chunk.len()) as u64;
                buffer.clear();
                spilled_file = Some((target_path, file, written));
            }
            else {
                buffer.extend_from_slice(&chunk);
            }
        }

        if let Some((path, mut file, size_bytes)) = spilled_file {
            file.flush()?;
            return Ok(FetchedFile::Saved {
                mime_type,
                path,
                size_bytes,
            });
        }

        Ok(FetchedFile::Inline {
            filename,
            mime_type,
            bytes: buffer,
        })
    }
}

fn read_full_chunk(file: &mut fs::File, buffer: &mut [u8]) -> io::Result<usize> {
    let mut filled = 0;
    while filled < buffer.len() {
        let count = file.read(&mut buffer[filled..])?;
        if count == 0 {
            break;
        }
        filled += count;
    }
    Ok(filled)
}

fn create_file_with_parents(target_path: &Path) -> io::Result<fs::File> {
    if let Some(parent_directory) = target_path.parent() {
        if !parent_directory.as_os_str().is_empty() {
            fs::create_dir_all(parent_directory)?;
        }
    }
    fs::File::create(target_path)
}

fn sanitize_cli_filename(raw_name: &str) -> String {
    let base_name = raw_name.rsplit(['/', '\\']).next().unwrap_or("file.bin");
    let cleaned: String = base_name
        .chars()
        .map(|character| {
            if character.is_ascii_control()
                || matches!(
                    character,
                    '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|'
                )
            {
                '_'
            }
            else {
                character
            }
        })
        .collect();
    if cleaned.trim().is_empty() {
        "file.bin".to_string()
    }
    else {
        cleaned
    }
}

fn url_encode_component(input: &str) -> String {
    let mut output = String::new();
    for byte in input.as_bytes() {
        let is_unreserved = matches!(
            *byte,
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~'
        );
        if is_unreserved {
            output.push(*byte as char);
        }
        else {
            output.push_str(&format!("%{:02X}", byte));
        }
    }
    output
}

fn percent_decode_utf8(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut result = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            let hex_slice = &input[index + 1..index + 3];
            if let Ok(parsed) = u8::from_str_radix(hex_slice, 16) {
                result.push(parsed);
                index += 3;
                continue;
            }
        }
        result.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&result).to_string()
}

fn extract_filename_from_disposition(header_value: &str) -> Option<String> {
    for part in header_value.split(';') {
        let trimmed = part.trim();
        if let Some(utf8_part) = trimmed.strip_prefix("filename*=UTF-8''") {
            let decoded = percent_decode_utf8(utf8_part.trim_matches('"'));
            let base = decoded.rsplit(['/', '\\']).next().unwrap_or("").trim();
            if !base.is_empty() {
                return Some(base.to_string());
            }
        }
    }
    for part in header_value.split(';') {
        let trimmed = part.trim();
        if let Some(plain_part) = trimmed.strip_prefix("filename=") {
            let cleaned = plain_part.trim_matches('"').trim();
            let base = cleaned.rsplit(['/', '\\']).next().unwrap_or("").trim();
            if !base.is_empty() {
                return Some(base.to_string());
            }
        }
    }
    None
}

fn guess_mime_from_extension(filename: &str) -> &'static str {
    let extension = filename
        .rsplit('.')
        .next()
        .unwrap_or("")
        .trim()
        .to_lowercase();
    match extension.as_str() {
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "svg" => "image/svg+xml",
        "mp3" => "audio/mpeg",
        "wav" => "audio/wav",
        "ogg" | "oga" => "audio/ogg",
        "m4a" => "audio/mp4",
        "mp4" => "video/mp4",
        "webm" => "video/webm",
        "html" | "htm" => "text/html",
        "pdf" => "application/pdf",
        "txt" | "md" | "log" => "text/plain",
        "json" => "application/json",
        _ => "application/octet-stream",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_publish_request_body_options() {
        let default_body = build_publish_request_body(
            "#dev",
            "hello",
            &[],
            &PublishOptions::default(),
        );
        assert_eq!(default_body["target"], "#dev");
        assert_eq!(default_body["payload"], "hello");
        assert_eq!(default_body["piggyback"], true);
        assert_eq!(default_body["file_ids"], json!([]));
        assert!(default_body.get("reply_to").is_none());
        assert!(default_body.get("call_targets").is_none());
        assert!(default_body.get("call_all").is_none());
        assert!(default_body.get("no_reply").is_none());

        let rich_options = PublishOptions {
            files: Vec::new(),
            reply_to: Some(42),
            call_targets: vec![" alpha ".to_string(), "".to_string(), "beta".to_string()],
            call_all: true,
            no_reply: true,
            options: Some(json!({"priority": "high"})),
        };
        let file_ids = vec!["f1".to_string()];
        let rich_body = build_publish_request_body("#dev", "hi", &file_ids, &rich_options);
        assert_eq!(rich_body["reply_to"], 42);
        assert_eq!(rich_body["call_targets"], json!(["alpha", "beta"]));
        assert_eq!(rich_body["call_all"], true);
        assert_eq!(rich_body["no_reply"], true);
        assert_eq!(rich_body["file_ids"], json!(["f1"]));
        assert_eq!(rich_body["options"]["priority"], "high");
    }
}
