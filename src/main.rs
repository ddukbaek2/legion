mod broker;
mod cli;
mod db;
mod mcp;

use clap::{Parser, Subcommand};
use cli::ClientConfig;

#[derive(Parser)]
#[command(name = "legion", version, about = "Key-based AI session messenger (v2)")]
struct Cli {
    /// Broker base URL
    #[arg(long, env = "LEGION_HOST", default_value = "http://127.0.0.1:8787")]
    host: String,

    /// Session key issued from the dashboard (for CLI / MCP clients)
    #[arg(long, env = "LEGION_KEY", default_value = "")]
    key: String,

    /// Optional admin key for dashboard / server management
    #[arg(long, env = "LEGION_ADMIN_KEY")]
    admin_key: Option<String>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Run HTTP broker + remote MCP + drag-and-drop dashboard
    Serve {
        #[arg(long, default_value = "0.0.0.0:8787")]
        bind: String,
        #[arg(long, default_value = "legion.db")]
        db: String,
    },
    /// Run local Stdio MCP bridge (requires LEGION_KEY)
    Mcp,
    /// Show my session identity and assigned rooms
    Me,
    /// Publish a message to a session ID, #room, or * (use '-' for stdin)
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
    /// List my rooms and all sessions
    Who,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let parsed_arguments = Cli::parse();
    let client_config = ClientConfig {
        host: parsed_arguments.host,
        key: parsed_arguments.key,
    };

    match parsed_arguments.command {
        Commands::Serve { bind, db } => {
            broker::run_server(&bind, &db, parsed_arguments.admin_key).await?;
        }
        Commands::Mcp => {
            mcp::run_stdio_mcp(client_config).await?;
        }
        Commands::Me => {
            println!("{}", client_config.me().await?);
        }
        Commands::Pub { target, payload } => {
            println!("{}", client_config.publish(&target, &payload).await?);
        }
        Commands::Sub { wait, no_ack } => {
            println!("{}", client_config.subscribe(wait, no_ack).await?);
        }
        Commands::Who => {
            println!("{}", client_config.who().await?);
        }
    }

    Ok(())
}
