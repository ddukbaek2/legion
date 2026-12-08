use reqwest::Client;
use serde_json::{json, Value};
use std::fs;
use std::io::{self, Read};
use std::path::Path;
use std::time::Duration;

#[derive(Clone)]
pub struct ClientConfig {
    pub host: String,
    pub key: String,
}

impl ClientConfig {
    fn apply_auth(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        request.bearer_auth(&self.key)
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

    pub async fn upload_attachment(
        &self,
        room: &str,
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
            "{}/api/attachments?filename={}&room={}",
            self.host.trim_end_matches('/'),
            url_encode_component(filename),
            url_encode_component(room)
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
        let attachment_id = parsed
            .get("id")
            .and_then(|value| value.as_str())
            .ok_or("missing attachment id in response")?;
        Ok(attachment_id.to_string())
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

        let mut attachment_ids = Vec::new();
        for file_path in files {
            let attachment_id = self.upload_attachment(target, file_path).await?;
            attachment_ids.push(attachment_id);
        }

        let client = Client::new();
        let url = format!("{}/api/pub", self.host.trim_end_matches('/'));
        let response = self
            .apply_auth(client.post(&url).json(&json!({
                "target": target,
                "payload": actual_payload,
                "piggyback": true,
                "attachment_ids": attachment_ids
            })))
            .send()
            .await?;

        let status = response.status();
        let text = response.text().await?;
        if !status.is_success() {
            return Ok(format!("ERR {} {}", status, text));
        }
        if let Ok(parsed) = serde_json::from_str::<Value>(&text) {
            let id = parsed.get("id").and_then(|value| value.as_i64()).unwrap_or(0);
            let unread = parsed
                .get("unread")
                .and_then(|value| value.as_str())
                .unwrap_or("EMPTY");
            if unread == "EMPTY" {
                return Ok(format!("SENT #{}", id));
            }
            return Ok(format!("SENT #{}\n{}", id, unread));
        }
        Ok(text)
    }

    pub async fn subscribe(
        &self,
        wait: u64,
        no_ack: bool,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let client = Client::new();
        let url = format!(
            "{}/api/sub?wait={}&ack={}",
            self.host.trim_end_matches('/'),
            wait,
            !no_ack
        );
        let response = self.apply_auth(client.get(&url)).send().await?;
        Ok(response.text().await?)
    }

    pub async fn who(&self) -> Result<String, Box<dyn std::error::Error>> {
        let client = Client::new();
        let url = format!("{}/api/who", self.host.trim_end_matches('/'));
        let response = self.apply_auth(client.get(&url)).send().await?;
        Ok(response.text().await?)
    }

    pub async fn download_attachment(
        &self,
        attachment_id: &str,
        output_override: Option<&str>,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let client = Client::new();
        let url = format!(
            "{}/api/attachments/{}",
            self.host.trim_end_matches('/'),
            url_encode_component(attachment_id.trim())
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
            .unwrap_or_else(|| format!("{}.bin", attachment_id.trim()));
        let output_path = Path::new(&output_name);
        if let Some(parent_directory) = output_path.parent() {
            if !parent_directory.as_os_str().is_empty() {
                fs::create_dir_all(parent_directory)?;
            }
        }
        fs::write(output_path, &bytes)?;
        Ok(format!("SAVED {} ({} bytes)", output_name, bytes.len()))
    }

    pub async fn watch(
        &self,
        wait: u64,
        exec_command: Option<&str>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        loop {
            match self.subscribe(wait, false).await {
                Ok(text) => {
                    let trimmed = text.trim();
                    if !trimmed.is_empty() && trimmed != "EMPTY" {
                        println!("{}", trimmed);
                        if let Some(command_text) = exec_command {
                            run_wake_command(command_text, trimmed);
                        }
                    }
                }
                Err(error) => {
                    eprintln!("ERR {}", error);
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
            }
        }
    }
}

fn run_wake_command(command_text: &str, messages_text: &str) {
    let mut command = if cfg!(windows) {
        let mut builder = std::process::Command::new("powershell");
        builder.args(["-NoProfile", "-Command", command_text]);
        builder
    }
    else {
        let mut builder = std::process::Command::new("sh");
        builder.args(["-c", command_text]);
        builder
    };
    command.env("LEGION_MESSAGES", messages_text);
    if let Err(error) = command.status() {
        eprintln!("ERR exec: {}", error);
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
