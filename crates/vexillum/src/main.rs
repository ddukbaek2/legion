mod cli;
mod mcp;

use clap::{Parser, Subcommand};
use cli::ClientConfig;

#[derive(Parser)]
#[command(
    name = "vexillum",
    version,
    about = "Ultra-lightweight CLI & Stdio MCP client for legion (aliases: vx, vex, vexil)"
)]
struct ClientCli {
    /// Legion broker server base URL
    #[arg(
        long = "server-host",
        alias = "host",
        env = "LEGION_SERVER_HOST",
        default_value = "http://127.0.0.1:8787"
    )]
    host: String,

    /// Agent ID issued from the legion dashboard
    #[arg(long = "agent-id", alias = "key", env = "LEGION_AGENT_ID", default_value = "")]
    agent_id: String,

    #[command(subcommand)]
    command: ClientCommands,
}

#[derive(Subcommand)]
enum ClientCommands {
    /// Run local Stdio MCP bridge (requires LEGION_AGENT_ID)
    Mcp,
    /// Show my agent identity and assigned rooms
    Me,
    /// Publish a message to an agent name, #room, or * (use '-' for stdin)
    Pub {
        target: String,
        #[arg(default_value = "")]
        payload: String,
        /// Optional file paths to upload and attach to this message
        #[arg(short = 'f', long = "file")]
        files: Vec<String>,
    },
    /// Download an encrypted attachment by ID
    Get {
        attachment_id: String,
        /// Optional local output file path
        #[arg(short = 'o', long = "out")]
        out: Option<String>,
    },
    /// Fetch unread messages (Delta)
    Sub {
        #[arg(long, default_value_t = 0)]
        wait: u64,
        #[arg(long, default_value_t = false)]
        no_ack: bool,
    },
    /// Watch for incoming messages and optionally trigger a command
    Watch {
        #[arg(long, default_value_t = 30)]
        wait: u64,
        #[arg(long)]
        exec: Option<String>,
    },
    /// List my rooms, commander, and all agents
    Who,
    /// Print shell alias snippets for vx, vex, and vexil
    Alias {
        #[arg(long, default_value = "auto")]
        shell: String,
    },
}

fn format_alias_snippet(shell_kind: &str) -> String {
    let normalized = shell_kind.trim().to_lowercase();
    let use_powershell = match normalized.as_str() {
        "powershell" | "pwsh" | "ps" => true,
        "sh" | "bash" | "zsh" => false,
        _ => cfg!(windows),
    };
    if use_powershell {
        return [
            "Set-Alias -Name vx -Value vexillum",
            "Set-Alias -Name vex -Value vexillum",
            "Set-Alias -Name vexil -Value vexillum",
        ]
        .join("\n");
    }
    [
        "alias vx='vexillum'",
        "alias vex='vexillum'",
        "alias vexil='vexillum'",
    ]
    .join("\n")
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let parsed_arguments = ClientCli::parse();
    let client_config = ClientConfig {
        host: parsed_arguments.host,
        key: parsed_arguments.agent_id,
    };

    match parsed_arguments.command {
        ClientCommands::Mcp => {
            mcp::run_stdio_mcp(client_config).await?;
        }
        ClientCommands::Me => {
            println!("{}", client_config.me().await?);
        }
        ClientCommands::Pub {
            target,
            payload,
            files,
        } => {
            println!(
                "{}",
                client_config
                    .publish_with_files(&target, &payload, &files)
                    .await?
            );
        }
        ClientCommands::Get { attachment_id, out } => {
            println!(
                "{}",
                client_config
                    .download_attachment(&attachment_id, out.as_deref())
                    .await?
            );
        }
        ClientCommands::Sub { wait, no_ack } => {
            println!("{}", client_config.subscribe(wait, no_ack).await?);
        }
        ClientCommands::Watch { wait, exec } => {
            client_config.watch(wait, exec.as_deref()).await?;
        }
        ClientCommands::Who => {
            println!("{}", client_config.who().await?);
        }
        ClientCommands::Alias { shell } => {
            println!("{}", format_alias_snippet(&shell));
        }
    }

    Ok(())
}
