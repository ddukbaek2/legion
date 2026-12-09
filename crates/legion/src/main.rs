mod broker;
mod db;
mod ops;
mod segment;

use clap::Parser;

#[derive(Parser)]
#[command(
    name = "legion",
    version,
    about = "Encrypted AI session broker, remote MCP endpoint, and web dashboard"
)]
struct ServerCli {
    /// Address and port to bind HTTP server
    #[arg(long, env = "LEGION_BIND", default_value = "0.0.0.0:12910")]
    bind: String,

    /// Encrypted Legion data directory path (index DB, channel segments, and files)
    #[arg(long = "data-dir", env = "LEGION_DATA_DIR", default_value = "data")]
    data_dir: String,

    /// Separate 256-bit DB encryption key file path (defaults to <data-dir>/legion.key)
    #[arg(long = "key-file", env = "LEGION_KEY_FILE")]
    key_file: Option<String>,

    /// Optional server password override (if set, overrides DB password)
    #[arg(long = "server-password", env = "LEGION_SERVER_PASSWORD")]
    server_password: Option<String>,

    /// Dashboard user ID (default: human)
    #[arg(long = "server-user", env = "LEGION_SERVER_USER")]
    server_user: Option<String>,

    /// Generate a new random temporary dashboard password and print it to stdout
    #[arg(long = "reset-password", default_value_t = false)]
    reset_password: bool,

    /// Show server version, DB/attachment status, and local health probe
    #[arg(long, default_value_t = false)]
    status: bool,

    /// Update legion binary from the latest GitHub Release
    #[arg(long, default_value_t = false)]
    update: bool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let parsed_arguments = ServerCli::parse();
    if parsed_arguments.status {
        ops::run_server_status(
            &parsed_arguments.bind,
            &parsed_arguments.data_dir,
            parsed_arguments.key_file.as_deref(),
        )
        .await?;
        return Ok(());
    }
    if parsed_arguments.update {
        ops::run_self_update("legion", env!("CARGO_PKG_VERSION")).await?;
        return Ok(());
    }
    broker::run_server(
        &parsed_arguments.bind,
        &parsed_arguments.data_dir,
        parsed_arguments.key_file.as_deref(),
        parsed_arguments.server_password,
        parsed_arguments.server_user,
        parsed_arguments.reset_password,
    )
    .await?;
    Ok(())
}
