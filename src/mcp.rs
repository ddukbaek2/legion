use crate::broker::mcp_tools_schema;
use crate::cli::ClientConfig;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

/// Local Stdio MCP server bridge (`legion mcp`)
/// Forwards tool calls to the HTTP broker using ultra-compact 3-tool schema.
pub async fn run_stdio_mcp(cfg: ClientConfig) -> Result<(), Box<dyn std::error::Error>> {
    let _ = cfg.reg().await;

    let stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();
    let mut reader = BufReader::new(stdin).lines();

    while let Ok(Some(line)) = reader.next_line().await {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(req) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };

        let rpc_id = req.get("id").cloned();
        let method = req.get("method").and_then(|m| m.as_str()).unwrap_or("");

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
                let params = req.get("params").cloned().unwrap_or(json!({}));
                let name = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
                let args = params.get("arguments").cloned().unwrap_or(json!({}));

                let text = match name {
                    "pub" => {
                        let to = args.get("to").and_then(|v| v.as_str()).unwrap_or("#all");
                        let msg = args.get("msg").and_then(|v| v.as_str()).unwrap_or("");
                        cfg.publish(to, msg).await.unwrap_or_else(|e| format!("ERR {}", e))
                    }
                    "sub" => cfg.subscribe(0, false).await.unwrap_or_else(|e| format!("ERR {}", e)),
                    "who" => cfg.who().await.unwrap_or_else(|e| format!("ERR {}", e)),
                    _ => "ERR unknown tool".to_string(),
                };
                json!({
                    "content": [{ "type": "text", "text": text }]
                })
            }
            _ => {
                let err_resp = json!({
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "error": { "code": -32601, "message": "Method not found" }
                });
                let out = format!("{}\n", err_resp);
                stdout.write_all(out.as_bytes()).await?;
                stdout.flush().await?;
                continue;
            }
        };

        let resp = json!({
            "jsonrpc": "2.0",
            "id": rpc_id,
            "result": result
        });
        let out = format!("{}\n", resp);
        stdout.write_all(out.as_bytes()).await?;
        stdout.flush().await?;
    }

    Ok(())
}
