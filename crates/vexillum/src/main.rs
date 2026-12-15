mod cli;
mod connect;
mod mcp;
mod ops;

use clap::{CommandFactory, Parser, Subcommand};
use cli::{ClientConfig, HistoryRequest, PublishOptions};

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

    /// Agent token issued from the legion dashboard
    #[arg(long = "agent-token", env = "LEGION_AGENT_TOKEN", default_value = "")]
    agent_token: String,

    /// Workspace agent profile name (.legion/<profile>.mcp.json)
    #[arg(long = "profile", env = "LEGION_PROFILE", global = true)]
    profile: Option<String>,

    #[command(subcommand)]
    command: ClientCommands,
}

#[derive(Subcommand)]
enum ClientCommands {
    /// Run local Stdio MCP bridge (requires LEGION_AGENT_TOKEN)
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
        /// Optional file paths to upload and send with this message
        #[arg(short = 'f', long = "file")]
        files: Vec<String>,
        /// Optional parent message ID to reply to
        #[arg(long = "reply-to")]
        reply_to: Option<i64>,
        /// Comma-separated agent names in channel to explicitly call/wake
        #[arg(long = "call", value_delimiter = ',')]
        call: Vec<String>,
        /// Wake all active members in the target channel
        #[arg(long = "call-all", default_value_t = false)]
        call_all: bool,
        /// Mark as read-only notification ([no-reply]) and suppress auto-wake
        #[arg(long = "no-reply", default_value_t = false)]
        no_reply: bool,
    },
    /// Download an encrypted file by ID
    #[command(visible_alias = "d")]
    Download {
        file_id: String,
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
        /// Filter to #channel
        #[arg(short = 'c', long = "channel")]
        channel: Option<String>,
        /// Filter by sender name (history mode)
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
    /// List my role, channels, user, and peers in shared channels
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
    /// Wait silently (zero LLM tokens) until a wake signal arrives from legion
    #[command(visible_alias = "w")]
    Wait {
        /// Maximum seconds to wait (0 = wait indefinitely until woken)
        #[arg(long, default_value_t = 0)]
        timeout: u64,
    },
    /// Configure MCP and wake integration for an AI coding provider
    #[command(visible_alias = "cn")]
    Connect {
        /// Provider name: claude, antigravity, gemini, cursor, or codex
        provider: String,
        /// Write to global user config instead of current workspace
        #[arg(long, default_value_t = false)]
        global: bool,
        /// Target workspace directory (defaults to current working directory)
        #[arg(long)]
        dir: Option<String>,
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
    let mut client_config = ClientConfig {
        host: parsed_arguments.host.clone(),
        token: parsed_arguments.agent_token.clone(),
    };

    let is_connect_command = matches!(parsed_arguments.command, ClientCommands::Connect { .. });
    if !is_connect_command && client_config.token.trim().is_empty() {
        if let Some(ref profile_name) = parsed_arguments.profile {
            let current_dir = std::env::current_dir()?;
            let loaded_profile = connect::load_profile_config(&current_dir, profile_name)?;
            client_config.token = loaded_profile.token;
            if parsed_arguments.host == "http://127.0.0.1:12910"
                && std::env::var_os("LEGION_SERVER_HOST").is_none()
            {
                client_config.host = loaded_profile.host;
            }
        }
    }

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
            reply_to,
            call,
            call_all,
            no_reply,
        } => {
            let send_options = PublishOptions {
                files,
                reply_to,
                call_targets: call,
                call_all,
                no_reply,
                options: None,
            };
            println!(
                "{}",
                client_config
                    .publish_with_options(&target, &payload, &send_options)
                    .await?
            );
        }
        ClientCommands::Download { file_id, out } => {
            println!(
                "{}",
                client_config
                    .download_file(&file_id, out.as_deref())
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
        ClientCommands::Wait { timeout } => {
            println!(
                "{}",
                connect::run_wait_loop(&client_config, timeout).await?
            );
        }
        ClientCommands::Connect {
            provider,
            global,
            dir,
        } => {
            println!(
                "{}",
                connect::run_connect(
                    &client_config,
                    &provider,
                    global,
                    dir.as_deref(),
                    parsed_arguments.profile.as_deref(),
                )?
            );
        }
    }

    Ok(())
}
