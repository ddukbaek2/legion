mod broker;
mod cli;
mod db;
mod mcp;

use clap::{Parser, Subcommand};
use cli::ClientConfig;

#[derive(Parser)]
#[command(name = "legion", version, about = "Ultra-lightweight AI session messenger")]
struct Cli {
    /// Broker base URL
    #[arg(long, env = "LEGION_HOST", default_value = "http://127.0.0.1:8787")]
    host: String,

    /// Optional Pre-Shared Key for auth
    #[arg(long, env = "LEGION_PSK")]
    psk: Option<String>,

    /// My session ID
    #[arg(long, env = "LEGION_ID", default_value = "anon")]
    id: String,

    /// Short role label (e.g. UI, Server, Plan)
    #[arg(long, env = "LEGION_ROLE", default_value = "")]
    role: String,

    /// Comma-separated groups to subscribe (e.g. #all,#ui)
    #[arg(long, env = "LEGION_GROUPS", default_value = "#all")]
    groups: String,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Run HTTP broker + remote MCP + human web dashboard
    Serve {
        #[arg(long, default_value = "0.0.0.0:8787")]
        bind: String,
        #[arg(long, default_value = "legion.db")]
        db: String,
    },
    /// Run local Stdio MCP bridge
    Mcp,
    /// Register or update session identity, role, and groups
    Reg,
    /// Publish a message to a session ID, #group, or * (use '-' to read stdin)
    Pub {
        target: String,
        payload: String,
    },
    /// Fetch unread messages (Delta)
    Sub {
        #[arg(long, default_value_t = 0)]
        wait: u64,
        #[arg(long, default_value_t = false)]
        no_ack: bool,
    },
    /// List registered sessions with roles and groups
    Who,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Cli::parse();
    let groups: Vec<String> = args
        .groups
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();

    let cfg = ClientConfig {
        host: args.host,
        psk: args.psk.clone(),
        id: args.id,
        role: args.role,
        groups,
    };

    match args.command {
        Commands::Serve { bind, db } => {
            broker::run_server(&bind, &db, args.psk).await?;
        }
        Commands::Mcp => {
            mcp::run_stdio_mcp(cfg).await?;
        }
        Commands::Reg => {
            println!("{}", cfg.reg().await?);
        }
        Commands::Pub { target, payload } => {
            println!("{}", cfg.publish(&target, &payload).await?);
        }
        Commands::Sub { wait, no_ack } => {
            println!("{}", cfg.subscribe(wait, no_ack).await?);
        }
        Commands::Who => {
            println!("{}", cfg.who().await?);
        }
    }

    Ok(())
}
