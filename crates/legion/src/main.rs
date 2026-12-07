mod broker;
mod db;

use clap::Parser;

#[derive(Parser)]
#[command(
    name = "legion",
    version,
    about = "Encrypted AI session broker, remote MCP endpoint, and command console"
)]
struct ServerCli {
    /// Address and port to bind HTTP server
    #[arg(long, default_value = "0.0.0.0:8787")]
    bind: String,

    /// Encrypted SQLite database file path
    #[arg(long, env = "LEGION_DB_PATH", default_value = "legion.db")]
    db: String,

    /// Separate 256-bit DB encryption key file path
    #[arg(long = "key-file", env = "LEGION_KEY_FILE", default_value = "legion.key")]
    key_file: String,

    /// Optional server password override (if set, overrides DB password)
    #[arg(long = "server-password", env = "LEGION_SERVER_PASSWORD")]
    server_password: Option<String>,

    /// Human commander / dashboard user ID (default: human)
    #[arg(long = "server-user", env = "LEGION_SERVER_USER")]
    server_user: Option<String>,

    /// Generate a new random temporary dashboard password and print it to stdout
    #[arg(long = "reset-password", default_value_t = false)]
    reset_password: bool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let parsed_arguments = ServerCli::parse();
    broker::run_server(
        &parsed_arguments.bind,
        &parsed_arguments.db,
        &parsed_arguments.key_file,
        parsed_arguments.server_password,
        parsed_arguments.server_user,
        parsed_arguments.reset_password,
    )
    .await?;
    Ok(())
}
