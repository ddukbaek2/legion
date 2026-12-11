use reqwest::Client;
use serde_json::{json, Value};
use std::fs;
use std::io::{self, Read};
use std::path::Path;
use std::time::Duration;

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
        request.bearer_auth(&self.token)
    }

    pub async fn me(&self) -> Result<String, Box<dyn std::error::Error>> {
        let client = Client::new();
        let url = format!("{}/api/me", self.host.trim_end_matches('/'));
        let response = self.apply_auth(client.get(&url)).send().await?;
        Ok(response.text().await?)
    }

    pub async fn publish(
        &self,
        target: &str,
        payload: &str,
    ) -> Result<String, Box<dyn std::error::Error>> {
        self.publish_with_files(target, payload, &[]).await
    }

    pub async fn upload_file(
        &self,
        channel: &str,
        file_path: &str,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let local_path = Path::new(file_path);
        let file_bytes = fs::read(local_path)?;
        let filename = local_path
            .file_name()
            .and_then(|value| value.to_str())
            .unwrap_or("file.bin");
        let guessed_mime = guess_mime_from_extension(filename);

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
        Ok(file_id.to_string())
    }

    pub async fn publish_with_files(
        &self,
        target: &str,
        payload: &str,
        files: &[String],
    ) -> Result<String, Box<dyn std::error::Error>> {
        let actual_payload = if payload == "-" {
            let mut buffer = String::new();
            io::stdin().read_to_string(&mut buffer)?;
            buffer.trim_end().to_string()
        }
        else {
            payload.to_string()
        };

        if actual_payload.trim().is_empty() && files.is_empty() {
            return Ok("ERR message or -f <file> is required".to_string());
        }

        let mut file_ids = Vec::new();
        for file_path in files {
            let file_id = self.upload_file(target, file_path).await?;
            file_ids.push(file_id);
        }

        let client = Client::new();
        let url = format!("{}/api/pub", self.host.trim_end_matches('/'));
        let response = self
            .apply_auth(client.post(&url).json(&json!({
                "target": target,
                "payload": actual_payload,
                "piggyback": true,
                "file_ids": file_ids
            })))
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
        let response = self.apply_auth(client.get(&url)).send().await?;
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

        let bytes = response.bytes().await?;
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
        fs::write(output_path, &bytes)?;
        Ok(format!("SAVED {} ({} bytes)", output_name, bytes.len()))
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

    pub async fn fetch_file_bytes(
        &self,
        file_id: &str,
    ) -> Result<(String, String, Vec<u8>), Box<dyn std::error::Error + Send + Sync>> {
        let trimmed_id = file_id.trim();
        let client = Client::new();
        let url = format!(
            "{}/api/files/{}",
            self.host.trim_end_matches('/'),
            url_encode_component(trimmed_id)
        );
        let response = self.apply_auth(client.get(&url)).send().await?;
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

        if !status.is_success() {
            let error_body = response.text().await.unwrap_or_default();
            return Err(format!("ERR {} {}", status, error_body).into());
        }

        let filename = header_filename.unwrap_or_else(|| format!("{}.bin", trimmed_id));
        let bytes = response.bytes().await?.to_vec();
        Ok((filename, mime_type, bytes))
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
