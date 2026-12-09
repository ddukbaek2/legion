mod cli;
mod mcp;
mod ops;

use clap::{CommandFactory, Parser, Subcommand};
use cli::{ClientConfig, HistoryRequest};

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
    /// Read unread messages (all or #channel), or query channel history
    #[command(visible_alias = "r")]
    Read {
        /// Read channel history instead of unread delta
        #[arg(short = 'H', long = "history", default_value_t = false)]
        history: bool,
        /// Filter to #channel or channel ID
        #[arg(short = 'c', long = "channel")]
        channel: Option<String>,
        /// Filter by sender ID (history mode)
        #[arg(short = 'f', long = "from")]
        from: Option<String>,
        /// Start time (YYYY-MM-DD, YYYY-MM-DD HH:MM:SS, or RFC3339 UTC)
        #[arg(long = "since")]
        since: Option<String>,
        /// End time (YYYY-MM-DD, YYYY-MM-DD HH:MM:SS, or RFC3339 UTC)
        #[arg(long = "until")]
        until: Option<String>,
        /// Boolean search expression (AND, OR, NOT, -term, "phrase", parens)
        #[arg(short = 'q', long = "query")]
        query: Option<String>,
        /// Maximum number of messages to return
        #[arg(short = 'n', long = "limit")]
        limit: Option<i64>,
        /// Fetch history older than this message ID
        #[arg(long = "before")]
        before: Option<i64>,
        /// Read up to 1000 history messages at once
        #[arg(long = "all", default_value_t = false)]
        all: bool,
    },
    /// List my channels, user, and all agents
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
        ClientCommands::Read {
            history,
            channel,
            from,
            since,
            until,
            query,
            limit,
            before,
            all,
        } => {
            let use_history = history
                || all
                || from.is_some()
                || since.is_some()
                || until.is_some()
                || query.is_some()
                || before.is_some();
            if use_history {
                let effective_limit = limit.or(if all { Some(1000) } else { None });
                let request = HistoryRequest {
                    channel,
                    from,
                    since,
                    until,
                    query,
                    limit: effective_limit,
                    before,
                };
                println!("{}", client_config.history(&request).await?);
            }
            else {
                let unread_limit = limit.map(|value| value.max(1) as usize);
                println!(
                    "{}",
                    client_config
                        .subscribe_scoped(channel.as_deref(), unread_limit, 0, false)
                        .await?
                );
            }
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
