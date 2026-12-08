use crate::cli::{ClientConfig, HistoryRequest};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

pub fn mcp_tools_schema() -> Value {
    json!({
        "tools": [
            {
                "name": "send",
                "description": "Send msg to session ID or #channel. Returns unread inbox.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "to": { "type": "string", "description": "Target ID or #channel" },
                        "msg": { "type": "string", "description": "Compact 1-line message" }
                    },
                    "required": ["to", "msg"]
                }
            },
            {
                "name": "read",
                "description": "Read unread msgs (all or #channel) or search channel history.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "channel": { "type": "string", "description": "Filter #channel or ID" },
                        "history": { "type": "boolean", "description": "Read past logs (no ack)" },
                        "from": { "type": "string", "description": "Filter sender" },
                        "since": { "type": "string", "description": "Start UTC date/time" },
                        "until": { "type": "string", "description": "End UTC date/time" },
                        "query": { "type": "string", "description": "AND/OR/NOT search" },
                        "limit": { "type": "integer", "description": "Max rows" },
                        "before": { "type": "integer", "description": "Page before msg id" }
                    }
                }
            },
            {
                "name": "channel",
                "description": "Show my assigned channels & all sessions.",
                "inputSchema": { "type": "object", "properties": {} }
            }
        ]
    })
}

/// Local Stdio MCP server bridge (`vexillum mcp`) using only LEGION_AGENT_ID.
pub async fn run_stdio_mcp(client_config: ClientConfig) -> Result<(), Box<dyn std::error::Error>> {
    let stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();
    let mut reader = BufReader::new(stdin).lines();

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
        if method == "notifications/initialized" || rpc_id.is_none() {
            continue;
        }

        let result = match method {
            "initialize" => json!({
                "protocolVersion": "2024-11-05",
                "capabilities": { "tools": {} },
                "serverInfo": { "name": "vexillum", "version": env!("CARGO_PKG_VERSION") }
            }),
            "tools/list" => mcp_tools_schema(),
            "tools/call" => {
                let params = request.get("params").cloned().unwrap_or(json!({}));
                let name = params
                    .get("name")
                    .and_then(|value| value.as_str())
                    .unwrap_or("");
                let arguments = params.get("arguments").cloned().unwrap_or(json!({}));

                let text = match name {
                    "send" => {
                        let to = arguments
                            .get("to")
                            .and_then(|value| value.as_str())
                            .unwrap_or("#all");
                        let message = arguments
                            .get("msg")
                            .and_then(|value| value.as_str())
                            .unwrap_or("");
                        client_config
                            .publish(to, message)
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
                    _ => "ERR unknown tool".to_string(),
                };
                json!({ "content": [{ "type": "text", "text": text }] })
            }
            _ => {
                let error_response = json!({
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "error": { "code": -32601, "message": "Method not found" }
                });
                stdout
                    .write_all(format!("{}\n", error_response).as_bytes())
                    .await?;
                stdout.flush().await?;
                continue;
            }
        };

        let response = json!({ "jsonrpc": "2.0", "id": rpc_id, "result": result });
        stdout
            .write_all(format!("{}\n", response).as_bytes())
            .await?;
        stdout.flush().await?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mcp_tools_schema_compact() {
        let schema = mcp_tools_schema();
        let tools = schema["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 3);
        let names: Vec<&str> = tools
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, vec!["send", "read", "channel"]);
        assert!(schema.to_string().len() < 1100);
    }
}
