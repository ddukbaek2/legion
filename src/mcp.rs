use crate::broker::mcp_tools_schema;
use crate::cli::ClientConfig;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

/// Local Stdio MCP server bridge (`legion mcp`) using only LEGION_AGENT_ID.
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
                "serverInfo": { "name": "legion", "version": env!("CARGO_PKG_VERSION") }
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
                    "pub" => {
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
                    "sub" => client_config
                        .subscribe(0, false)
                        .await
                        .unwrap_or_else(|error| format!("ERR {}", error)),
                    "who" => client_config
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
