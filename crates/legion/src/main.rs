mod broker;
mod db;
mod logging;
mod metrics;
mod ops;
mod segment;

use clap::Parser;

#[derive(Parser)]
#[command(
    name = "legion",
    version,
    about = "Encrypted AI agent broker, remote MCP endpoint, and web dashboard"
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

    /// Optional user password override (if set, overrides DB password)
    #[arg(long = "user-password", env = "LEGION_USER_PASSWORD")]
    user_password: Option<String>,

    /// Dashboard user name (default: human)
    #[arg(long = "user-name", env = "LEGION_USER_NAME")]
    user_name: Option<String>,

    /// Generate a new random temporary dashboard password and print it to stdout
    #[arg(long = "reset-password", default_value_t = false)]
    reset_password: bool,

    /// Show server version, DB/file status, and local health probe
    #[arg(long, default_value_t = false)]
    status: bool,

    /// Update legion (plus companion recension/vexillum), migrate DB, and restart service
    #[arg(long, default_value_t = false)]
    update: bool,

    /// Target release tag when running --update (e.g. v0.3.5 for downgrade, default: latest)
    #[arg(long = "version-tag", visible_alias = "target-version")]
    version_tag: Option<String>,

    /// Automatically accept downgrade data-loss warning during --update
    #[arg(short = 'y', long = "yes", default_value_t = false)]
    yes: bool,

    /// Maximum file upload size in MiB for chunked transfers (default: 1024 MiB)
    #[arg(long = "max-file-mb", env = "LEGION_MAX_FILE_MB", default_value_t = 1024)]
    max_file_mb: u64,
}

fn has_explicit_cli_or_env_flag(flag_name: &str, env_name: &str) -> bool {
    let equals_prefix = format!("{}=", flag_name);
    let from_args = std::env::args().any(|arg| arg == flag_name || arg.starts_with(&equals_prefix));
    let from_env = std::env::var_os(env_name)
        .map(|value| !value.is_empty())
        .unwrap_or(false);
    from_args || from_env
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
        let explicit_data_dir = if has_explicit_cli_or_env_flag("--data-dir", "LEGION_DATA_DIR") {
            Some(parsed_arguments.data_dir.clone())
        }
        else {
            None
        };
        let explicit_bind = if has_explicit_cli_or_env_flag("--bind", "LEGION_BIND") {
            Some(parsed_arguments.bind.clone())
        }
        else {
            None
        };
        let update_options = ops::SelfUpdateOptions {
            explicit_data_dir,
            key_file: parsed_arguments.key_file.clone(),
            explicit_bind,
            requested_version: parsed_arguments.version_tag.clone(),
            assume_yes: parsed_arguments.yes,
        };
        ops::run_self_update_with_options("legion", env!("CARGO_PKG_VERSION"), update_options).await?;
        return Ok(());
    }
    let max_file_bytes = parsed_arguments.max_file_mb.clamp(25, 10_240) * 1024 * 1024;
    broker::run_server(
        &parsed_arguments.bind,
        &parsed_arguments.data_dir,
        parsed_arguments.key_file.as_deref(),
        parsed_arguments.user_password,
        parsed_arguments.user_name,
        parsed_arguments.reset_password,
        max_file_bytes,
    )
    .await?;
    Ok(())
}
