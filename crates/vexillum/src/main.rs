mod cli;
mod mcp;
mod ops;

use clap::{CommandFactory, Parser, Subcommand};
use cli::ClientConfig;

#[derive(Parser)]
#[command(
    name = "vexillum",
    version,
    disable_help_subcommand = true,
    about = "Ultra-lightweight CLI & Stdio MCP client for legion (aliases: vx, vex, vexil)"
)]
struct ClientCli {
    /// Legion broker server base URL
    #[arg(
        long = "server-host",
        alias = "host",
        env = "LEGION_SERVER_HOST",
        default_value = "http://127.0.0.1:12910"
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
    #[command(visible_alias = "m")]
    Mcp,
    /// Show my agent identity and assigned channels
    #[command(visible_alias = "p")]
    Profile,
    /// Send a message to an agent name, #channel, or * (use '-' for stdin)
    #[command(visible_alias = "s")]
    Send {
        target: String,
        #[arg(default_value = "")]
        payload: String,
        /// Optional file paths to upload and attach to this message
        #[arg(short = 'f', long = "file")]
        files: Vec<String>,
    },
    /// Download an encrypted attachment by ID
    #[command(visible_alias = "d")]
    Download {
        attachment_id: String,
        /// Optional local output file path
        #[arg(short = 'o', long = "out")]
        out: Option<String>,
    },
    /// Read unread messages (Delta)
    #[command(visible_alias = "r")]
    Read,
    /// List my channels, commander, and all agents
    #[command(visible_alias = "c")]
    Channel,
    /// Print shell alias snippets for vx, vex, and vexil
    #[command(visible_alias = "a")]
    Alias {
        #[arg(long, default_value = "auto")]
        shell: String,
    },
    /// Check local vexillum setup, server reachability, and auth status
    #[command(visible_alias = "st")]
    Status,
    /// Update vexillum binary from the latest GitHub Release
    #[command(visible_alias = "u")]
    Update,
    /// Print vexillum version
    #[command(visible_alias = "v")]
    Version,
    /// Print help for vexillum or a subcommand
    #[command(visible_alias = "h")]
    Help {
        command: Option<String>,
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
        ClientCommands::Profile => {
            println!("{}", client_config.me().await?);
        }
        ClientCommands::Send {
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
        ClientCommands::Download { attachment_id, out } => {
            println!(
                "{}",
                client_config
                    .download_attachment(&attachment_id, out.as_deref())
                    .await?
            );
        }
        ClientCommands::Read => {
            println!("{}", client_config.subscribe(0, false).await?);
        }
        ClientCommands::Channel => {
            println!("{}", client_config.who().await?);
        }
        ClientCommands::Alias { shell } => {
            println!("{}", format_alias_snippet(&shell));
        }
        ClientCommands::Status => {
            ops::run_client_status(&client_config).await?;
        }
        ClientCommands::Update => {
            ops::run_self_update("vexillum", env!("CARGO_PKG_VERSION")).await?;
        }
        ClientCommands::Version => {
            println!("vexillum {}", env!("CARGO_PKG_VERSION"));
        }
        ClientCommands::Help { command } => {
            let mut root_command = ClientCli::command();
            if let Some(target_name) = command {
                let matched = root_command
                    .get_subcommands()
                    .find(|sub| {
                        sub.get_name() == target_name
                            || sub.get_all_aliases().any(|alias| alias == target_name)
                    })
                    .cloned();
                if let Some(mut found_subcommand) = matched {
                    found_subcommand.print_help()?;
                    println!();
                }
                else {
                    eprintln!("Unknown subcommand: {}", target_name);
                    root_command.print_help()?;
                    println!();
                }
            }
            else {
                root_command.print_help()?;
                println!();
            }
        }
    }

    Ok(())
}
