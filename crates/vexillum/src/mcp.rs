use crate::cli::{ClientConfig, FetchedFile, HistoryRequest, PublishOptions};
use serde_json::{json, Value};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

const MAX_MCP_INLINE_IMAGE_BYTES: usize = 5 * 1024 * 1024;
const MAX_MCP_INLINE_TEXT_BYTES: usize = 262_144;

pub fn mcp_tools_schema() -> Value {
    json!({
        "tools": [
            {
                "name": "send",
                "description": "Send msg to agent, user, or #channel.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "to": { "type": "string", "description": "#channel, agent, or user" },
                        "msg": { "type": "string", "description": "Msg (newlines ok)" },
                        "files": { "type": "array", "items": { "type": "string" }, "description": "File paths" },
                        "reply_to": { "type": "integer", "description": "Reply msg id" },
                        "call": { "type": "array", "items": { "type": "string" }, "description": "Agents to wake" },
                        "call_all": { "type": "boolean", "description": "Wake channel" },
                        "no_reply": { "type": "boolean", "description": "No wake" },
                        "options": { "type": "object", "description": "Extra opts" }
                    },
                    "required": ["to", "msg"]
                },
                "annotations": { "readOnlyHint": false }
            },
            {
                "name": "read",
                "description": "Read unread or search history.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "channel": { "type": "string", "description": "Filter #channel" },
                        "history": { "type": "boolean", "description": "Past logs (no ack)" },
                        "from": { "type": "string", "description": "Filter sender" },
                        "since": { "type": "string", "description": "Start UTC" },
                        "until": { "type": "string", "description": "End UTC" },
                        "query": { "type": "string", "description": "AND/OR/NOT" },
                        "limit": { "type": "integer", "description": "Max rows" },
                        "before": { "type": "integer", "description": "Before msg id" }
                    }
                },
                "annotations": { "readOnlyHint": true }
            },
            {
                "name": "channel",
                "description": "My role, channels & peers.",
                "inputSchema": { "type": "object", "properties": {} },
                "annotations": { "readOnlyHint": true }
            },
            {
                "name": "file",
                "description": "Open [file:<id>:<name>] file.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "id": { "type": "string", "description": "File id" },
                        "save_to": { "type": "string", "description": "Save path" }
                    },
                    "required": ["id"]
                },
                "annotations": { "readOnlyHint": true }
            }
        ]
    })
}

pub fn base64_encode(input: &[u8]) -> String {
    const ALPHABET: &[u8; 64] =
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut output = String::with_capacity(((input.len() + 2) / 3) * 4);
    let mut index: usize = 0;
    while index < input.len() {
        let byte0 = input[index] as u32;
        let has_byte1 = index + 1 < input.len();
        let has_byte2 = index + 2 < input.len();
        let byte1 = if has_byte1 {
            input[index + 1] as u32
        }
        else {
            0
        };
        let byte2 = if has_byte2 {
            input[index + 2] as u32
        }
        else {
            0
        };
        let triple = (byte0 << 16) | (byte1 << 8) | byte2;
        output.push(ALPHABET[((triple >> 18) & 0x3F) as usize] as char);
        output.push(ALPHABET[((triple >> 12) & 0x3F) as usize] as char);
        if has_byte1 {
            output.push(ALPHABET[((triple >> 6) & 0x3F) as usize] as char);
        }
        else {
            output.push('=');
        }
        if has_byte2 {
            output.push(ALPHABET[(triple & 0x3F) as usize] as char);
        }
        else {
            output.push('=');
        }
        index += 3;
    }
    output
}

fn normalize_inline_image_mime(raw_mime: &str) -> Option<&'static str> {
    let base = raw_mime
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    match base.as_str() {
        "image/png" => Some("image/png"),
        "image/jpeg" | "image/jpg" => Some("image/jpeg"),
        "image/webp" => Some("image/webp"),
        "image/gif" => Some("image/gif"),
        _ => None,
    }
}

fn is_inline_text_mime(raw_mime: &str) -> bool {
    let base = raw_mime
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    base.starts_with("text/")
        || matches!(
            base.as_str(),
            "application/json"
                | "application/xml"
                | "application/javascript"
                | "image/svg+xml"
                | "application/x-sh"
                | "application/toml"
                | "application/yaml"
        )
}

fn truncate_utf8_prefix(text: &str, max_bytes: usize) -> (&str, bool) {
    if text.len() <= max_bytes {
        return (text, false);
    }
    let mut end = max_bytes;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    (&text[..end], true)
}

fn sanitize_safe_filename(raw_name: &str) -> String {
    let base_name = raw_name.rsplit(['/', '\\']).next().unwrap_or("file.bin");
    let cleaned: String = base_name
        .chars()
        .map(|character| {
            if character.is_ascii_control() || matches!(character, '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|') {
                '_'
            }
            else {
                character
            }
        })
        .collect();
    if cleaned.trim().is_empty() {
        return "file.bin".to_string();
    }
    cleaned
}

fn write_bytes_to_path(target_path: &Path, bytes: &[u8]) -> Result<(), String> {
    if let Some(parent_directory) = target_path.parent() {
        if !parent_directory.as_os_str().is_empty() {
            if let Err(error) = fs::create_dir_all(parent_directory) {
                return Err(format!("ERR save failed: {}", error));
            }
        }
    }
    if let Err(error) = fs::write(target_path, bytes) {
        return Err(format!("ERR save failed: {}", error));
    }
    Ok(())
}

pub fn build_channel_wake_notification(wake_event: &Value) -> Value {
    let reason = wake_event
        .get("reason")
        .and_then(|value| value.as_str())
        .unwrap_or("manual");
    let target = wake_event
        .get("target")
        .and_then(|value| value.as_str())
        .unwrap_or("*");
    let sender = wake_event
        .get("sender")
        .and_then(|value| value.as_str())
        .unwrap_or("user");
    let unread = wake_event
        .get("unread")
        .and_then(|value| value.as_i64())
        .unwrap_or(0);
    let note = wake_event
        .get("note")
        .and_then(|value| value.as_str())
        .unwrap_or("")
        .trim();

    let read_instruction = if target.starts_with('#') {
        format!("Call read(channel=\"{}\") now.", target)
    }
    else {
        "Call read() now.".to_string()
    };

    let mut content = format!(
        "Wake ({}) from {} for {} (unread: {}). {}",
        reason, sender, target, unread, read_instruction
    );
    if !note.is_empty() {
        content.push_str(&format!(" Note: {}", note));
    }

    let mut meta_map = serde_json::Map::new();
    meta_map.insert("event".to_string(), json!("wake"));
    meta_map.insert("reason".to_string(), json!(reason));
    meta_map.insert("target".to_string(), json!(target));
    meta_map.insert("sender".to_string(), json!(sender));
    meta_map.insert("unread".to_string(), json!(unread.to_string()));
    if let Some(message_id) = wake_event.get("message_id").and_then(|value| value.as_i64()) {
        meta_map.insert("message_id".to_string(), json!(message_id.to_string()));
    }

    json!({
        "jsonrpc": "2.0",
        "method": "notifications/claude/channel",
        "params": {
            "content": content,
            "meta": Value::Object(meta_map)
        }
    })
}

fn text_content_blocks(text: String) -> Vec<Value> {
    vec![json!({ "type": "text", "text": text })]
}

async fn execute_tool_call(
    client_config: &ClientConfig,
    tool_name: &str,
    arguments: &Value,
) -> Vec<Value> {
    let text = match tool_name {
        "send" => {
            let reply_to = arguments.get("reply_to").and_then(|value| value.as_i64());
            let to = arguments
                .get("to")
                .and_then(|value| value.as_str())
                .unwrap_or_else(|| {
                    if reply_to.is_some() {
                        ""
                    }
                    else {
                        "#all"
                    }
                });
            let message = arguments
                .get("msg")
                .and_then(|value| value.as_str())
                .unwrap_or("");
            let files: Vec<String> = arguments
                .get("files")
                .and_then(|value| value.as_array())
                .map(|items| {
                    items
                        .iter()
                        .filter_map(|item| item.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default();
            let call_targets: Vec<String> = arguments
                .get("call")
                .or_else(|| arguments.get("call_targets"))
                .and_then(|value| value.as_array())
                .map(|items| {
                    items
                        .iter()
                        .filter_map(|item| item.as_str())
                        .map(|raw| raw.trim().to_string())
                        .filter(|value| !value.is_empty())
                        .collect()
                })
                .unwrap_or_default();
            let call_all = arguments
                .get("call_all")
                .and_then(|value| value.as_bool())
                .unwrap_or(false);
            let no_reply = arguments
                .get("no_reply")
                .and_then(|value| value.as_bool())
                .unwrap_or(false);
            let extra_options = arguments.get("options").cloned();

            let options = PublishOptions {
                files,
                reply_to,
                call_targets,
                call_all,
                no_reply,
                options: extra_options,
            };
            client_config
                .publish_with_options(to, message, &options)
                .await
                .unwrap_or_else(|error| format!("ERR {}", error))
        }
        "read" => {
            let channel = arguments
                .get("channel")
                .and_then(|value| value.as_str())
                .map(str::to_string);
            let history_mode = arguments
                .get("history")
                .and_then(|value| value.as_bool())
                .unwrap_or(false);
            let from = arguments
                .get("from")
                .and_then(|value| value.as_str())
                .map(str::to_string);
            let since = arguments
                .get("since")
                .and_then(|value| value.as_str())
                .map(str::to_string);
            let until = arguments
                .get("until")
                .and_then(|value| value.as_str())
                .map(str::to_string);
            let query = arguments
                .get("query")
                .and_then(|value| value.as_str())
                .map(str::to_string);
            let limit = arguments.get("limit").and_then(|value| value.as_i64());
            let before = arguments.get("before").and_then(|value| value.as_i64());

            let use_history = history_mode
                || from.is_some()
                || since.is_some()
                || until.is_some()
                || query.is_some()
                || before.is_some();

            if use_history {
                let history_request = HistoryRequest {
                    channel,
                    from,
                    since,
                    until,
                    query,
                    limit,
                    before,
                };
                client_config
                    .history(&history_request)
                    .await
                    .unwrap_or_else(|error| format!("ERR {}", error))
            }
            else {
                let unread_limit = limit.map(|value| value.max(1) as usize);
                client_config
                    .subscribe_scoped(channel.as_deref(), unread_limit, 0, false)
                    .await
                    .unwrap_or_else(|error| format!("ERR {}", error))
            }
        }
        "channel" => client_config
            .who()
            .await
            .unwrap_or_else(|error| format!("ERR {}", error)),
        "file" => {
            let file_id = arguments
                .get("id")
                .and_then(|value| value.as_str())
                .unwrap_or("")
                .trim();
            if file_id.is_empty() {
                return text_content_blocks("ERR missing file id".to_string());
            }
            let save_to = arguments
                .get("save_to")
                .and_then(|value| value.as_str())
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(PathBuf::from);

            let fetched = match client_config
                .fetch_file_or_stream_to_disk(
                    file_id,
                    save_to.as_deref(),
                    MAX_MCP_INLINE_IMAGE_BYTES,
                )
                .await
            {
                Ok(result) => result,
                Err(error) => {
                    return text_content_blocks(format!("{}", error));
                }
            };

            match fetched {
                FetchedFile::Saved {
                    mime_type,
                    path,
                    size_bytes,
                    ..
                } => {
                    return text_content_blocks(format!(
                        "SAVED {} ({}, {} bytes)",
                        path.display(),
                        mime_type,
                        size_bytes
                    ));
                }
                FetchedFile::Inline {
                    filename,
                    mime_type,
                    bytes,
                } => {
                    let mut saved_notice = String::new();
                    if let Some(ref target_path) = save_to {
                        if let Err(error_text) = write_bytes_to_path(target_path, &bytes) {
                            return text_content_blocks(error_text);
                        }
                        saved_notice = format!(", saved to {}", target_path.display());
                    }

                    if let Some(image_mime) = normalize_inline_image_mime(&mime_type) {
                        if bytes.len() <= MAX_MCP_INLINE_IMAGE_BYTES {
                            return vec![
                                json!({
                                    "type": "text",
                                    "text": format!("FILE {} ({}, {} bytes{})", filename, image_mime, bytes.len(), saved_notice)
                                }),
                                json!({
                                    "type": "image",
                                    "data": base64_encode(&bytes),
                                    "mimeType": image_mime
                                }),
                            ];
                        }
                    }

                    if is_inline_text_mime(&mime_type) || !bytes.contains(&0) {
                        if let Ok(text_content) = std::str::from_utf8(&bytes) {
                            let (prefix, truncated) =
                                truncate_utf8_prefix(text_content, MAX_MCP_INLINE_TEXT_BYTES);
                            let suffix = if truncated {
                                "\n...[truncated]"
                            }
                            else {
                                ""
                            };
                            return text_content_blocks(format!(
                                "FILE {} ({}, {} bytes{})\n{}{}",
                                filename,
                                mime_type,
                                bytes.len(),
                                saved_notice,
                                prefix,
                                suffix
                            ));
                        }
                    }

                    let safe_id = sanitize_safe_filename(file_id);
                    let safe_name = sanitize_safe_filename(&filename);
                    let fallback_path = std::env::temp_dir()
                        .join("legion-files")
                        .join(format!("{}_{}", safe_id, safe_name));
                    if let Err(error_text) = write_bytes_to_path(&fallback_path, &bytes) {
                        return text_content_blocks(error_text);
                    }

                    return text_content_blocks(format!(
                        "SAVED {} ({}, {} bytes)",
                        fallback_path.display(),
                        mime_type,
                        bytes.len()
                    ));
                }
            }
        }
        _ => "ERR unknown tool".to_string(),
    };
    text_content_blocks(text)
}

/// Local Stdio MCP server bridge (`vexillum mcp`) with Claude Code Channels wake push.
pub async fn run_stdio_mcp(client_config: ClientConfig) -> Result<(), Box<dyn std::error::Error>> {
    crate::connect::ensure_workspace_profile_for_current_dir(&client_config);

    let stdin = tokio::io::stdin();
    let mut reader = BufReader::new(stdin).lines();

    let (line_sender, mut line_receiver) = mpsc::unbounded_channel::<String>();
    let writer_handle = tokio::spawn(async move {
        let mut stdout = tokio::io::stdout();
        while let Some(line) = line_receiver.recv().await {
            if stdout.write_all(line.as_bytes()).await.is_err() {
                break;
            }
            if stdout.write_all(b"\n").await.is_err() {
                break;
            }
            if stdout.flush().await.is_err() {
                break;
            }
        }
    });

    let wake_handle = if !client_config.token.trim().is_empty() {
        let wake_config = client_config.clone();
        let wake_sender = line_sender.clone();
        Some(tokio::spawn(async move {
            let mut consecutive_errors: u32 = 0;
            loop {
                match wake_config.wait_wake(25).await {
                    Ok(Some(wake_event)) => {
                        consecutive_errors = 0;
                        let notification = build_channel_wake_notification(&wake_event);
                        if wake_sender.send(notification.to_string()).is_err() {
                            break;
                        }
                    }
                    Ok(None) => {
                        consecutive_errors = 0;
                    }
                    Err(_) => {
                        consecutive_errors = consecutive_errors.saturating_add(1);
                        let delay_secs = match consecutive_errors {
                            1 => 2,
                            2 => 5,
                            3 => 10,
                            _ => 15,
                        };
                        tokio::time::sleep(Duration::from_secs(delay_secs)).await;
                    }
                }
            }
        }))
    }
    else {
        None
    };

    while let Ok(Some(line)) = reader.next_line().await {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(request) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };

        let rpc_id = request.get("id").cloned();
        let method = request
            .get("method")
            .and_then(|value| value.as_str())
            .unwrap_or("");
        if method == "notifications/initialized" {
            let list_changed_notification = json!({
                "jsonrpc": "2.0",
                "method": "notifications/tools/list_changed"
            });
            let _ = line_sender.send(list_changed_notification.to_string());
            continue;
        }
        if rpc_id.is_none() {
            continue;
        }

        let result = match method {
            "initialize" => json!({
                "protocolVersion": "2024-11-05",
                "capabilities": {
                    "tools": { "listChanged": true },
                    "experimental": {
                        "claude/channel": {}
                    }
                },
                "instructions": "Legion workspace channel. Wake events arrive via <channel source=\"legion\">. Use read() for messages, file(id) for [file:<id>:<name>], and send(to, msg, files?, reply_to?, call?, call_all?, no_reply?) to reply. Server prepends sender/role/target automatically—NEVER prefix msg with [Role] or [Sender -> Target] in channels or DMs. You may use inline @name, @all, >#<id>, or [no-reply] inside msg, and concise newlines for lists/reports. Ignore [no-reply] wake notices unless asked.",
                "serverInfo": { "name": "vexillum", "version": env!("CARGO_PKG_VERSION") }
            }),
            "tools/list" => mcp_tools_schema(),
            "tools/call" => {
                let params = request.get("params").cloned().unwrap_or(json!({}));
                let tool_name = params
                    .get("name")
                    .and_then(|value| value.as_str())
                    .unwrap_or("");
                let arguments = params.get("arguments").cloned().unwrap_or(json!({}));
                let content_blocks = execute_tool_call(&client_config, tool_name, &arguments).await;
                json!({ "content": content_blocks })
            }
            _ => {
                let error_response = json!({
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "error": { "code": -32601, "message": "Method not found" }
                });
                let _ = line_sender.send(error_response.to_string());
                continue;
            }
        };

        let response = json!({ "jsonrpc": "2.0", "id": rpc_id, "result": result });
        let _ = line_sender.send(response.to_string());
    }

    if let Some(handle) = wake_handle {
        handle.abort();
    }
    drop(line_sender);
    let _ = writer_handle.await;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mcp_tools_schema_compact() {
        let schema = mcp_tools_schema();
        let tools = schema["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 4);
        let names: Vec<&str> = tools
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, vec!["send", "read", "channel", "file"]);
        let send_props = tools[0]["inputSchema"]["properties"].as_object().unwrap();
        assert!(send_props.contains_key("reply_to"));
        assert!(send_props.contains_key("call"));
        assert!(send_props.contains_key("call_all"));
        assert!(send_props.contains_key("no_reply"));
        assert!(send_props.contains_key("options"));
        assert_eq!(tools[0]["annotations"]["readOnlyHint"], false);
        assert_eq!(tools[1]["annotations"]["readOnlyHint"], true);
        assert_eq!(tools[2]["annotations"]["readOnlyHint"], true);
        assert_eq!(tools[3]["annotations"]["readOnlyHint"], true);
        assert!(schema.to_string().len() < 1800);
    }

    #[test]
    fn test_base64_encode_vectors() {
        assert_eq!(base64_encode(b""), "");
        assert_eq!(base64_encode(b"f"), "Zg==");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
        assert_eq!(base64_encode(b"foo"), "Zm9v");
        assert_eq!(base64_encode(b"foobar"), "Zm9vYmFy");
    }

    #[test]
    fn test_build_channel_wake_notification() {
        let channel_event = json!({
            "agent": "assistant",
            "reason": "manual",
            "target": "#dev",
            "sender": "human",
            "message_id": 42,
            "unread": 3,
            "note": "review screen"
        });
        let channel_notification = build_channel_wake_notification(&channel_event);
        assert_eq!(channel_notification["method"], "notifications/claude/channel");
        let channel_content = channel_notification["params"]["content"].as_str().unwrap();
        assert!(channel_content.contains("read(channel=\"#dev\")"));
        assert!(channel_content.contains("review screen"));
        let channel_meta = channel_notification["params"]["meta"].as_object().unwrap();
        for value in channel_meta.values() {
            assert!(value.is_string());
        }
        assert_eq!(channel_meta["unread"], "3");
        assert_eq!(channel_meta["message_id"], "42");

        let dm_event = json!({
            "agent": "assistant",
            "reason": "auto_message",
            "target": "assistant",
            "sender": "human",
            "unread": 1,
            "note": ""
        });
        let dm_notification = build_channel_wake_notification(&dm_event);
        let dm_content = dm_notification["params"]["content"].as_str().unwrap();
        assert!(dm_content.contains("Call read() now."));
        assert!(!dm_content.contains("Note:"));
    }
}
