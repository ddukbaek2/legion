use serde::Serialize;
use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

const GITHUB_LATEST_RELEASE_URL: &str = "https://api.github.com/repos/ddukbaek2/legion/releases/latest";
const GITHUB_TAG_RELEASE_BASE_URL: &str = "https://api.github.com/repos/ddukbaek2/legion/releases/tags";
const LAUNCHD_LABEL: &str = "com.legion.server";
const SCHEDULED_TASK_NAME: &str = "LegionServer";
const CLI_ALIAS_NAMES: &[&str] = &["vx", "vex", "vexil"];

const SHA256_K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

const SHA256_INIT: [u32; 8] = [
    0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
    0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
];

pub fn sha256_hex(input: &[u8]) -> String {
    let bit_length = (input.len() as u64) * 8;
    let mut padded = input.to_vec();
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_length.to_be_bytes());

    let mut state = SHA256_INIT;
    for chunk in padded.chunks_exact(64) {
        let mut schedule = [0u32; 64];
        for index in 0..16 {
            let offset = index * 4;
            schedule[index] = u32::from_be_bytes([
                chunk[offset],
                chunk[offset + 1],
                chunk[offset + 2],
                chunk[offset + 3],
            ]);
        }
        for index in 16..64 {
            let value_15 = schedule[index - 15];
            let value_2 = schedule[index - 2];
            let s0 = value_15.rotate_right(7) ^ value_15.rotate_right(18) ^ (value_15 >> 3);
            let s1 = value_2.rotate_right(17) ^ value_2.rotate_right(19) ^ (value_2 >> 10);
            schedule[index] = schedule[index - 16]
                .wrapping_add(s0)
                .wrapping_add(schedule[index - 7])
                .wrapping_add(s1);
        }

        let mut working_a = state[0];
        let mut working_b = state[1];
        let mut working_c = state[2];
        let mut working_d = state[3];
        let mut working_e = state[4];
        let mut working_f = state[5];
        let mut working_g = state[6];
        let mut working_h = state[7];

        for index in 0..64 {
            let sum_1 = working_e.rotate_right(6) ^ working_e.rotate_right(11) ^ working_e.rotate_right(25);
            let choice = (working_e & working_f) ^ ((!working_e) & working_g);
            let temp_1 = working_h
                .wrapping_add(sum_1)
                .wrapping_add(choice)
                .wrapping_add(SHA256_K[index])
                .wrapping_add(schedule[index]);
            let sum_0 = working_a.rotate_right(2) ^ working_a.rotate_right(13) ^ working_a.rotate_right(22);
            let majority = (working_a & working_b) ^ (working_a & working_c) ^ (working_b & working_c);
            let temp_2 = sum_0.wrapping_add(majority);

            working_h = working_g;
            working_g = working_f;
            working_f = working_e;
            working_e = working_d.wrapping_add(temp_1);
            working_d = working_c;
            working_c = working_b;
            working_b = working_a;
            working_a = temp_1.wrapping_add(temp_2);
        }

        state[0] = state[0].wrapping_add(working_a);
        state[1] = state[1].wrapping_add(working_b);
        state[2] = state[2].wrapping_add(working_c);
        state[3] = state[3].wrapping_add(working_d);
        state[4] = state[4].wrapping_add(working_e);
        state[5] = state[5].wrapping_add(working_f);
        state[6] = state[6].wrapping_add(working_g);
        state[7] = state[7].wrapping_add(working_h);
    }

    let mut hex_output = String::with_capacity(64);
    for word in state {
        hex_output.push_str(&format!("{:08x}", word));
    }
    hex_output
}

pub fn parse_semver(raw_tag: &str) -> Option<(u64, u64, u64)> {
    let trimmed = raw_tag.trim().trim_start_matches('v').trim_start_matches('V');
    let core = trimmed.split(['-', '+']).next().unwrap_or("");
    let parts: Vec<&str> = core.split('.').collect();
    if parts.len() != 3 {
        return None;
    }
    let major = parts[0].parse::<u64>().ok()?;
    let minor = parts[1].parse::<u64>().ok()?;
    let patch = parts[2].parse::<u64>().ok()?;
    Some((major, minor, patch))
}

pub fn is_newer_version(current: &str, latest: &str) -> bool {
    match (parse_semver(current), parse_semver(latest)) {
        (Some(current_tuple), Some(latest_tuple)) => latest_tuple > current_tuple,
        _ => false,
    }
}

pub fn current_asset_name(binary_prefix: &str) -> Result<String, String> {
    if cfg!(all(target_os = "windows", target_arch = "x86_64")) {
        return Ok(format!("{}-windows-x64.exe", binary_prefix));
    }
    if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
        return Ok(format!("{}-linux-x64", binary_prefix));
    }
    if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        return Ok(format!("{}-macos-arm64", binary_prefix));
    }
    if cfg!(all(target_os = "macos", target_arch = "x86_64")) {
        return Ok(format!("{}-macos-x64", binary_prefix));
    }
    Err(format!(
        "unsupported platform for self-update: {}-{}",
        std::env::consts::OS,
        std::env::consts::ARCH
    ))
}

fn probe_base_url(bind_address: &str) -> String {
    let trimmed = bind_address.trim();
    if let Some(port) = trimmed.strip_prefix("0.0.0.0:") {
        return format!("http://127.0.0.1:{}", port);
    }
    if let Some(port) = trimmed.strip_prefix("[::]:") {
        return format!("http://127.0.0.1:{}", port);
    }
    if let Some(port) = trimmed.strip_prefix("::") {
        let cleaned_port = port.trim_start_matches(':');
        return format!("http://127.0.0.1:{}", cleaned_port);
    }
    format!("http://{}", trimmed)
}

pub async fn run_server_status(
    bind: &str,
    data_dir: &str,
    key_file: Option<&str>,
) -> Result<(), Box<dyn std::error::Error>> {
    println!("legion v{}", env!("CARGO_PKG_VERSION"));
    println!("bind: {}", bind);
    println!("data: {}", data_dir);

    let data_path = Path::new(data_dir);
    let db_path = data_path.join("legion.db");
    let db_metadata = fs::metadata(&db_path);
    match db_metadata {
        Ok(metadata) => {
            println!("db: {} ({} bytes)", db_path.display(), metadata.len());
            match crate::db::Store::probe_schema_version_on_disk(data_dir, key_file) {
                Ok(Some(schema_ver)) => println!("schema: {}", schema_ver),
                Ok(None) => {}
                Err(error) => println!("schema: error ({})", error),
            }
        }
        Err(_) => {
            println!("db: {} (missing)", db_path.display());
        }
    }

    let resolved_key_path = match key_file.map(str::trim).filter(|value| !value.is_empty()) {
        Some(custom_path) => std::path::PathBuf::from(custom_path),
        None => data_path.join("legion.key"),
    };
    if resolved_key_path.exists() {
        println!("key: {} (present)", resolved_key_path.display());
    }
    else {
        println!("key: {} (missing)", resolved_key_path.display());
    }

    let channels_path = data_path.join("channels");
    if channels_path.is_dir() {
        let mut channel_count: usize = 0;
        let mut segment_count: usize = 0;
        let mut total_bytes: u64 = 0;
        if let Ok(channel_entries) = fs::read_dir(&channels_path) {
            for channel_entry_result in channel_entries {
                if let Ok(channel_entry) = channel_entry_result {
                    if channel_entry.path().is_dir() {
                        channel_count += 1;
                        if let Ok(segment_entries) = fs::read_dir(channel_entry.path()) {
                            for segment_entry_result in segment_entries {
                                if let Ok(segment_entry) = segment_entry_result {
                                    if let Ok(metadata) = segment_entry.metadata() {
                                        if metadata.is_file() {
                                            segment_count += 1;
                                            total_bytes += metadata.len();
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        println!(
            "channels: {} ({} streams, {} segments, {} bytes)",
            channels_path.display(),
            channel_count,
            segment_count,
            total_bytes
        );
    }
    else {
        println!("channels: {} (none)", channels_path.display());
    }

    let files_path = data_path.join("files");
    if files_path.is_dir() {
        let mut count: usize = 0;
        let mut total_bytes: u64 = 0;
        if let Ok(entries) = fs::read_dir(&files_path) {
            for entry_result in entries {
                if let Ok(entry) = entry_result {
                    if let Ok(metadata) = entry.metadata() {
                        if metadata.is_file() {
                            count += 1;
                            total_bytes += metadata.len();
                        }
                    }
                }
            }
        }
        println!("files: {} ({} files, {} bytes)", files_path.display(), count, total_bytes);
    }
    else {
        println!("files: {} (none)", files_path.display());
    }

    let log_summary = crate::logging::summarize_log_file(data_dir);
    if log_summary.exists {
        println!(
            "logs: {} ({} bytes, {} errors, {} warnings)",
            log_summary.path.display(),
            log_summary.size_bytes,
            log_summary.error_count,
            log_summary.warn_count
        );
        if let Some(last_error) = log_summary.last_error_line {
            println!("last_error: {}", last_error);
        }
    }
    else {
        println!("logs: {} (none)", log_summary.path.display());
    }

    let base_url = probe_base_url(bind);
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(3))
        .build()?;
    let health_url = format!("{}/health", base_url);
    match client.get(&health_url).send().await {
        Ok(response) if response.status().is_success() => {
            let auth_url = format!("{}/api/auth/status", base_url);
            let setup_label = match client.get(&auth_url).send().await {
                Ok(auth_response) if auth_response.status().is_success() => {
                    let json_body: Value = auth_response.json().await.unwrap_or(Value::Null);
                    let setup_required = json_body
                        .get("setup_required")
                        .and_then(|value| value.as_bool())
                        .unwrap_or(false);
                    format!("setup_required={}", setup_required)
                }
                _ => "auth_status=unknown".to_string(),
            };
            println!("server: RUNNING ({}, {})", base_url, setup_label);
        }
        _ => {
            println!("server: STOPPED ({})", base_url);
        }
    }
    Ok(())
}

fn verify_sha256_against_manifest(
    sums_text: &str,
    asset_name: &str,
    actual_sha256: &str,
) -> Result<bool, String> {
    for line in sums_text.lines() {
        let mut parts = line.split_whitespace();
        let expected_hash = parts.next().unwrap_or("");
        let line_asset = parts.next().unwrap_or("");
        if line_asset == asset_name && !expected_hash.is_empty() {
            if !expected_hash.eq_ignore_ascii_case(actual_sha256) {
                return Err(format!(
                    "SHA-256 mismatch for {}: expected {}, got {}",
                    asset_name, expected_hash, actual_sha256
                ));
            }
            return Ok(true);
        }
    }
    Ok(false)
}

async fn download_and_verify_asset(
    client: &reqwest::Client,
    url: &str,
    asset_name: &str,
    sums_text: Option<&str>,
) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let response = client
        .get(url)
        .header("User-Agent", "legion-updater")
        .send()
        .await?;
    if !response.status().is_success() {
        return Err(format!("binary download failed for {}: HTTP {}", asset_name, response.status()).into());
    }
    let bytes = response.bytes().await?.to_vec();
    let actual_sha256 = sha256_hex(&bytes);
    if let Some(manifest) = sums_text {
        match verify_sha256_against_manifest(manifest, asset_name, &actual_sha256) {
            Ok(true) => println!("Verified SHA-256 ({}): {}", asset_name, actual_sha256),
            Ok(false) => {}
            Err(message) => return Err(message.into()),
        }
    }
    Ok(bytes)
}

#[derive(Clone, Debug, Default)]
pub struct SelfUpdateOptions {
    pub explicit_data_dir: Option<String>,
    pub key_file: Option<String>,
    pub explicit_bind: Option<String>,
    pub requested_version: Option<String>,
    pub assume_yes: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ServiceArgs {
    pub data_dir: Option<String>,
    pub bind: Option<String>,
    pub key_file: Option<String>,
}

#[derive(Clone, Debug)]
enum InstalledService {
    Launchd { plist_path: PathBuf, args: ServiceArgs },
    Systemd { unit_path: PathBuf, args: ServiceArgs },
    ScheduledTask { task_name: String, args: ServiceArgs },
}

fn tokenize_shell_words(raw_args: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut in_double = false;
    let mut in_single = false;
    let mut chars = raw_args.chars().peekable();

    while let Some(ch) = chars.next() {
        if in_single {
            if ch == '\'' {
                in_single = false;
            }
            else {
                current.push(ch);
            }
        }
        else if in_double {
            if ch == '"' {
                in_double = false;
            }
            else if ch == '\\' {
                if let Some(&next_ch) = chars.peek() {
                    if next_ch == '"' || next_ch == '\\' {
                        current.push(chars.next().unwrap());
                    }
                    else {
                        current.push(ch);
                    }
                }
                else {
                    current.push(ch);
                }
            }
            else {
                current.push(ch);
            }
        }
        else if ch == '"' {
            in_double = true;
        }
        else if ch == '\'' {
            in_single = true;
        }
        else if ch.is_whitespace() {
            if !current.is_empty() {
                tokens.push(std::mem::take(&mut current));
            }
        }
        else {
            current.push(ch);
        }
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    tokens
}

pub fn parse_cli_flag_args_from_tokens(tokens: &[String]) -> ServiceArgs {
    let mut result = ServiceArgs::default();
    let mut index = 0;
    while index < tokens.len() {
        let token = tokens[index].trim();
        if let Some(value) = token.strip_prefix("--data-dir=") {
            if !value.trim().is_empty() {
                result.data_dir = Some(value.trim().to_string());
            }
        }
        else if token == "--data-dir" && index + 1 < tokens.len() {
            let value = tokens[index + 1].trim();
            if !value.is_empty() {
                result.data_dir = Some(value.to_string());
            }
            index += 1;
        }
        else if let Some(value) = token.strip_prefix("--bind=") {
            if !value.trim().is_empty() {
                result.bind = Some(value.trim().to_string());
            }
        }
        else if token == "--bind" && index + 1 < tokens.len() {
            let value = tokens[index + 1].trim();
            if !value.is_empty() {
                result.bind = Some(value.to_string());
            }
            index += 1;
        }
        else if let Some(value) = token.strip_prefix("--key-file=") {
            if !value.trim().is_empty() {
                result.key_file = Some(value.trim().to_string());
            }
        }
        else if token == "--key-file" && index + 1 < tokens.len() {
            let value = tokens[index + 1].trim();
            if !value.is_empty() {
                result.key_file = Some(value.to_string());
            }
            index += 1;
        }
        index += 1;
    }
    result
}

pub fn parse_cli_flag_args(raw_args: &str) -> ServiceArgs {
    let tokens = tokenize_shell_words(raw_args);
    parse_cli_flag_args_from_tokens(&tokens)
}

pub fn parse_launchd_plist_args(plist_xml: &str) -> ServiceArgs {
    let Some(key_pos) = plist_xml.find("ProgramArguments") else {
        return ServiceArgs::default();
    };
    let after_key = &plist_xml[key_pos..];
    let Some(array_start) = after_key.find("<array>") else {
        return ServiceArgs::default();
    };
    let array_body_start = &after_key[array_start + "<array>".len()..];
    let Some(array_end) = array_body_start.find("</array>") else {
        return ServiceArgs::default();
    };
    let array_body = &array_body_start[..array_end];

    let mut tokens = Vec::new();
    let mut cursor = array_body;
    while let Some(open_idx) = cursor.find("<string>") {
        let content_start = &cursor[open_idx + "<string>".len()..];
        let Some(close_idx) = content_start.find("</string>") else {
            break;
        };
        tokens.push(content_start[..close_idx].trim().to_string());
        cursor = &content_start[close_idx + "</string>".len()..];
    }
    parse_cli_flag_args_from_tokens(&tokens)
}

pub fn parse_systemd_exec_start(unit_text: &str) -> ServiceArgs {
    for raw_line in unit_text.lines() {
        let trimmed = raw_line.trim();
        if let Some(cmd_part) = trimmed.strip_prefix("ExecStart=") {
            return parse_cli_flag_args(cmd_part.trim());
        }
    }
    ServiceArgs::default()
}

fn resolve_home_dir() -> Option<PathBuf> {
    #[cfg(windows)]
    {
        std::env::var_os("USERPROFILE").map(PathBuf::from)
    }
    #[cfg(not(windows))]
    {
        std::env::var_os("HOME").map(PathBuf::from)
    }
}

fn detect_installed_service() -> Option<InstalledService> {
    #[cfg(target_os = "macos")]
    {
        if let Some(home_dir) = resolve_home_dir() {
            let plist_path = home_dir
                .join("Library")
                .join("LaunchAgents")
                .join(format!("{}.plist", LAUNCHD_LABEL));
            if plist_path.is_file() {
                let contents = fs::read_to_string(&plist_path).unwrap_or_default();
                let args = parse_launchd_plist_args(&contents);
                return Some(InstalledService::Launchd { plist_path, args });
            }
        }
    }

    #[cfg(target_os = "linux")]
    {
        if let Some(home_dir) = resolve_home_dir() {
            let unit_path = home_dir
                .join(".config")
                .join("systemd")
                .join("user")
                .join("legion.service");
            if unit_path.is_file() {
                let contents = fs::read_to_string(&unit_path).unwrap_or_default();
                let args = parse_systemd_exec_start(&contents);
                return Some(InstalledService::Systemd { unit_path, args });
            }
        }
    }

    #[cfg(target_os = "windows")]
    {
        let script = format!(
            "$t = Get-ScheduledTask -TaskName '{}' -ErrorAction SilentlyContinue; if ($null -ne $t) {{ 'EXISTS|' + [string]$t.Actions[0].Arguments }}",
            SCHEDULED_TASK_NAME
        );
        if let Ok(output) = Command::new("powershell")
            .args(["-NoProfile", "-Command", &script])
            .output()
        {
            if output.status.success() {
                let stdout_text = String::from_utf8_lossy(&output.stdout);
                if let Some(raw_args) = stdout_text.trim().strip_prefix("EXISTS|") {
                    let args = parse_cli_flag_args(raw_args);
                    return Some(InstalledService::ScheduledTask {
                        task_name: SCHEDULED_TASK_NAME.to_string(),
                        args,
                    });
                }
            }
        }
    }

    let _ = (LAUNCHD_LABEL, SCHEDULED_TASK_NAME);
    None
}

fn stop_installed_service(service: &InstalledService) {
    match service {
        InstalledService::Launchd { plist_path, .. } => {
            println!("Stopping launchd service ({})...", LAUNCHD_LABEL);
            let uid_output = Command::new("id").arg("-u").output();
            let uid_text = uid_output
                .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
                .unwrap_or_default();
            if !uid_text.is_empty() {
                let target = format!("gui/{}/{}", uid_text, LAUNCHD_LABEL);
                let status = Command::new("launchctl").args(["bootout", &target]).status();
                if status.map(|s| !s.success()).unwrap_or(true) {
                    let _ = Command::new("launchctl")
                        .arg("unload")
                        .arg("-w")
                        .arg(plist_path)
                        .status();
                }
            }
        }
        InstalledService::Systemd { .. } => {
            println!("Stopping systemd user service (legion.service)...");
            let _ = Command::new("systemctl")
                .args(["--user", "stop", "legion.service"])
                .status();
        }
        InstalledService::ScheduledTask { task_name, .. } => {
            println!("Stopping scheduled task ({})...", task_name);
            let self_pid = std::process::id();
            let script = format!(
                "Stop-ScheduledTask -TaskName '{}' -ErrorAction SilentlyContinue; Get-Process -Name 'legion' -ErrorAction SilentlyContinue | Where-Object {{ $_.Id -ne {} }} | Stop-Process -Force -ErrorAction SilentlyContinue",
                task_name, self_pid
            );
            let _ = Command::new("powershell")
                .args(["-NoProfile", "-Command", &script])
                .status();
        }
    }
    std::thread::sleep(Duration::from_millis(450));
}

fn start_installed_service(service: &InstalledService) -> Result<(), Box<dyn std::error::Error>> {
    match service {
        InstalledService::Launchd { plist_path, .. } => {
            println!("Starting launchd service ({})...", LAUNCHD_LABEL);
            let uid_output = Command::new("id").arg("-u").output()?;
            let uid_text = String::from_utf8_lossy(&uid_output.stdout).trim().to_string();
            let domain = format!("gui/{}", uid_text);
            let bootstrap_ok = Command::new("launchctl")
                .arg("bootstrap")
                .arg(&domain)
                .arg(plist_path)
                .status()
                .map(|s| s.success())
                .unwrap_or(false);
            if !bootstrap_ok {
                let _ = Command::new("launchctl")
                    .arg("load")
                    .arg("-w")
                    .arg(plist_path)
                    .status();
            }
            let target = format!("{}/{}", domain, LAUNCHD_LABEL);
            let _ = Command::new("launchctl")
                .args(["kickstart", "-k", &target])
                .status();
        }
        InstalledService::Systemd { .. } => {
            println!("Starting systemd user service (legion.service)...");
            let _ = Command::new("systemctl")
                .args(["--user", "daemon-reload"])
                .status();
            let status = Command::new("systemctl")
                .args(["--user", "start", "legion.service"])
                .status()?;
            if !status.success() {
                return Err("failed to start legion.service via systemctl --user".into());
            }
        }
        InstalledService::ScheduledTask { task_name, .. } => {
            println!("Starting scheduled task ({})...", task_name);
            let status = Command::new("powershell")
                .args([
                    "-NoProfile",
                    "-Command",
                    &format!("Start-ScheduledTask -TaskName '{}'", task_name),
                ])
                .status()?;
            if !status.success() {
                return Err(format!("failed to start scheduled task {}", task_name).into());
            }
        }
    }
    Ok(())
}

fn resolve_target_data_dir(
    options: &SelfUpdateOptions,
    service: Option<&InstalledService>,
) -> Option<PathBuf> {
    if let Some(explicit) = options.explicit_data_dir.as_deref() {
        let trimmed = explicit.trim();
        if !trimmed.is_empty() {
            return Some(PathBuf::from(trimmed));
        }
    }
    if let Some(svc) = service {
        let svc_dir = match svc {
            InstalledService::Launchd { args, .. } => args.data_dir.as_deref(),
            InstalledService::Systemd { args, .. } => args.data_dir.as_deref(),
            InstalledService::ScheduledTask { args, .. } => args.data_dir.as_deref(),
        };
        if let Some(dir) = svc_dir {
            return Some(PathBuf::from(dir));
        }
    }
    if let Some(home_dir) = resolve_home_dir() {
        let home_data = home_dir.join("legion").join("data");
        if home_data.join("legion.db").is_file() {
            return Some(home_data);
        }
    }
    let cwd_data = PathBuf::from("data");
    if cwd_data.join("legion.db").is_file() {
        return Some(cwd_data);
    }
    None
}

fn resolve_target_bind(
    options: &SelfUpdateOptions,
    service: Option<&InstalledService>,
) -> String {
    if let Some(explicit) = options.explicit_bind.as_deref() {
        let trimmed = explicit.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    if let Some(svc) = service {
        let svc_bind = match svc {
            InstalledService::Launchd { args, .. } => args.bind.as_deref(),
            InstalledService::Systemd { args, .. } => args.bind.as_deref(),
            InstalledService::ScheduledTask { args, .. } => args.bind.as_deref(),
        };
        if let Some(bind) = svc_bind {
            return bind.to_string();
        }
    }
    "127.0.0.1:12910".to_string()
}

fn resolve_target_key_file(
    options: &SelfUpdateOptions,
    service: Option<&InstalledService>,
) -> Option<String> {
    if let Some(explicit) = options.key_file.as_deref() {
        let trimmed = explicit.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    if let Some(svc) = service {
        let svc_key = match svc {
            InstalledService::Launchd { args, .. } => args.key_file.as_deref(),
            InstalledService::Systemd { args, .. } => args.key_file.as_deref(),
            InstalledService::ScheduledTask { args, .. } => args.key_file.as_deref(),
        };
        return svc_key.map(str::to_string);
    }
    None
}

pub fn ensure_vexillum_aliases(
    vexillum_exe_path: &Path,
) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let parent_directory = vexillum_exe_path
        .parent()
        .ok_or("cannot resolve executable directory")?;
    let target_file_name = vexillum_exe_path
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or(if cfg!(windows) { "vexillum.exe" } else { "vexillum" });
    let mut created_aliases = Vec::new();

    #[cfg(unix)]
    {
        for alias_name in CLI_ALIAS_NAMES {
            let alias_path = parent_directory.join(alias_name);
            if let Ok(metadata) = fs::symlink_metadata(&alias_path) {
                if !metadata.file_type().is_symlink() {
                    continue;
                }
                let _ = fs::remove_file(&alias_path);
            }
            std::os::unix::fs::symlink(target_file_name, &alias_path)?;
            created_aliases.push((*alias_name).to_string());
        }
    }

    #[cfg(windows)]
    {
        let wrapper_body = format!("@echo off\r\n\"%~dp0{}\" %*\r\n", target_file_name);
        for alias_name in CLI_ALIAS_NAMES {
            let cmd_name = format!("{}.cmd", alias_name);
            let alias_path = parent_directory.join(&cmd_name);
            if alias_path.exists() {
                let existing = fs::read_to_string(&alias_path).unwrap_or_default();
                if !existing.contains("vexillum") {
                    continue;
                }
            }
            fs::write(&alias_path, wrapper_body.as_bytes())?;
            created_aliases.push(cmd_name);
        }
    }

    Ok(created_aliases)
}

fn clear_macos_quarantine(target_path: &Path) {
    #[cfg(target_os = "macos")]
    {
        let _ = Command::new("xattr")
            .arg("-d")
            .arg("com.apple.quarantine")
            .arg(target_path)
            .output();
    }
    let _ = target_path;
}

fn confirm_downgrade_update(
    current_version: &str,
    target_tag: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    eprintln!();
    eprintln!("==================================================");
    eprintln!(
        "[WARNING] Downgrading legion from v{} -> {}",
        current_version, target_tag
    );
    eprintln!(
        "[경고] 상위 버전(v{})에서 하위 버전({})으로 다운그레이드를 진행하면,",
        current_version, target_tag
    );
    eprintln!(
        "상위 버전에서 추가된 DB 필드·테이블·멀티 워크스페이스 데이터가 손실되거나 축소될 수 있습니다."
    );
    eprintln!(
        "진행 전 자동으로 .bak 백업 파일이 생성됩니다. 계속하시겠습니까? [y/N]: "
    );
    eprintln!("==================================================");
    let mut answer = String::new();
    std::io::stdin().read_line(&mut answer)?;
    let normalized = answer.trim().to_ascii_lowercase();
    if normalized != "y" && normalized != "yes" {
        return Err("downgrade aborted by user (pass -y / --yes to accept data-loss warning)".into());
    }
    Ok(())
}

fn run_recension_command(
    recension_bin: &Path,
    data_dir: &Path,
    key_file: Option<&str>,
    downgrade_target_version: Option<&str>,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut command = Command::new(recension_bin);
    command.arg("--data-dir").arg(data_dir);
    if let Some(kf) = key_file.map(str::trim).filter(|v| !v.is_empty()) {
        command.arg("--key-file").arg(kf);
    }
    if let Some(target_ver) = downgrade_target_version {
        let plain_ver = target_ver.trim().trim_start_matches(['v', 'V']);
        command.arg("--target-version").arg(plain_ver).arg("--yes");
    }
    println!("Running database migration: {} ...", recension_bin.display());
    let status = command.status()?;
    if !status.success() {
        return Err(format!(
            "{} exited with non-zero status ({:?}); service was NOT restarted so backup stays intact",
            recension_bin.display(),
            status.code()
        )
        .into());
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize)]
pub struct UpdateCheckInfo {
    pub current_version: String,
    pub latest_version: String,
    pub latest_tag: String,
    pub update_available: bool,
    pub release_url: String,
    pub release_notes: String,
    pub published_at: String,
    pub service_managed: bool,
    pub service_kind: String,
    pub can_auto_update: bool,
    pub auto_restart_supported: bool,
    pub check_error: Option<String>,
}

pub fn detect_service_kind() -> (bool, String) {
    match detect_installed_service() {
        Some(InstalledService::Launchd { .. }) => (true, "launchd".to_string()),
        Some(InstalledService::Systemd { .. }) => (true, "systemd".to_string()),
        Some(InstalledService::ScheduledTask { .. }) => (true, "scheduled_task".to_string()),
        None => (false, "manual".to_string()),
    }
}

fn is_current_binary_dir_writable() -> bool {
    let Ok(current_exe_path) = std::env::current_exe() else {
        return false;
    };
    let Some(parent_directory) = current_exe_path.parent() else {
        return false;
    };
    let probe_path = parent_directory.join(format!(".legion_write_probe_{}", std::process::id()));
    match fs::write(&probe_path, b"probe") {
        Ok(()) => {
            let _ = fs::remove_file(&probe_path);
            true
        }
        Err(_) => false,
    }
}

pub async fn check_latest_release(current_version: &str) -> UpdateCheckInfo {
    let (service_managed, service_kind) = detect_service_kind();
    let can_auto_update = is_current_binary_dir_writable();
    let normalized_current = current_version.trim().trim_start_matches(['v', 'V']).to_string();
    let mut info = UpdateCheckInfo {
        current_version: normalized_current.clone(),
        latest_version: String::new(),
        latest_tag: String::new(),
        update_available: false,
        release_url: "https://github.com/ddukbaek2/legion/releases".to_string(),
        release_notes: String::new(),
        published_at: String::new(),
        service_managed,
        service_kind,
        can_auto_update,
        auto_restart_supported: service_managed,
        check_error: None,
    };

    let client = match reqwest::Client::builder()
        .timeout(Duration::from_secs(12))
        .build()
    {
        Ok(built_client) => built_client,
        Err(error) => {
            info.check_error = Some(error.to_string());
            return info;
        }
    };

    let response = match client
        .get(GITHUB_LATEST_RELEASE_URL)
        .header("User-Agent", "legion-updater")
        .header("Accept", "application/vnd.github+json")
        .send()
        .await
    {
        Ok(fetched_response) => fetched_response,
        Err(error) => {
            info.check_error = Some(error.to_string());
            return info;
        }
    };

    if !response.status().is_success() {
        info.check_error = Some(format!("GitHub HTTP {}", response.status()));
        return info;
    }

    let release_json: Value = match response.json().await {
        Ok(parsed_value) => parsed_value,
        Err(error) => {
            info.check_error = Some(error.to_string());
            return info;
        }
    };

    let latest_tag = release_json
        .get("tag_name")
        .and_then(|value| value.as_str())
        .unwrap_or("")
        .trim()
        .to_string();
    let latest_version = latest_tag.trim_start_matches(['v', 'V']).to_string();
    let release_url = release_json
        .get("html_url")
        .and_then(|value| value.as_str())
        .unwrap_or("https://github.com/ddukbaek2/legion/releases")
        .to_string();
    let published_at = release_json
        .get("published_at")
        .and_then(|value| value.as_str())
        .unwrap_or("")
        .to_string();
    let raw_notes = release_json
        .get("body")
        .and_then(|value| value.as_str())
        .unwrap_or("")
        .trim();
    let release_notes: String = raw_notes.chars().take(2000).collect();

    info.latest_tag = latest_tag.clone();
    info.latest_version = latest_version;
    info.release_url = release_url;
    info.published_at = published_at;
    info.release_notes = release_notes;
    if !latest_tag.is_empty() {
        info.update_available = is_newer_version(&normalized_current, &latest_tag);
    }
    info
}

pub fn spawn_detached_self_update(
    data_dir: Option<&Path>,
    bind_addr: Option<&str>,
    key_file: Option<&Path>,
) -> Result<(), String> {
    let current_exe_path = std::env::current_exe()
        .map_err(|error| format!("cannot resolve executable path: {}", error))?;
    let mut update_args: Vec<String> = vec!["--update".to_string(), "--yes".to_string()];
    if let Some(dir_path) = data_dir {
        update_args.push("--data-dir".to_string());
        update_args.push(dir_path.to_string_lossy().to_string());
    }
    if let Some(bind_value) = bind_addr {
        let trimmed_bind = bind_value.trim();
        if !trimmed_bind.is_empty() {
            update_args.push("--bind".to_string());
            update_args.push(trimmed_bind.to_string());
        }
    }
    if let Some(key_path) = key_file {
        update_args.push("--key-file".to_string());
        update_args.push(key_path.to_string_lossy().to_string());
    }

    #[cfg(target_os = "windows")]
    {
        use std::os::windows::process::CommandExt;
        const DETACHED_PROCESS_FLAG: u32 = 0x0000_0008;
        const CREATE_NEW_PROCESS_GROUP_FLAG: u32 = 0x0000_0200;
        let mut command = Command::new(&current_exe_path);
        command
            .args(&update_args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(DETACHED_PROCESS_FLAG | CREATE_NEW_PROCESS_GROUP_FLAG);
        command
            .spawn()
            .map_err(|error| format!("failed to launch updater process: {}", error))?;
        return Ok(());
    }

    #[cfg(target_os = "linux")]
    {
        use std::os::unix::process::CommandExt;
        let mut systemd_args: Vec<String> = vec![
            "--user".to_string(),
            "--scope".to_string(),
            "--quiet".to_string(),
            current_exe_path.to_string_lossy().to_string(),
        ];
        systemd_args.extend(update_args.iter().cloned());
        if let Ok(_child) = Command::new("systemd-run")
            .args(&systemd_args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
        {
            return Ok(());
        }
        let mut fallback_command = Command::new(&current_exe_path);
        fallback_command
            .args(&update_args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0);
        fallback_command
            .spawn()
            .map_err(|error| format!("failed to launch updater process: {}", error))?;
        return Ok(());
    }

    #[cfg(all(unix, not(target_os = "linux")))]
    {
        use std::os::unix::process::CommandExt;
        let mut command = Command::new(&current_exe_path);
        command
            .args(&update_args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0);
        command
            .spawn()
            .map_err(|error| format!("failed to launch updater process: {}", error))?;
        return Ok(());
    }
}

    #[cfg_attr(not(test), allow(dead_code))]
pub async fn run_self_update(
    binary_prefix: &str,
    current_version: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    run_self_update_with_options(binary_prefix, current_version, SelfUpdateOptions::default()).await
}

pub async fn run_self_update_with_options(
    binary_prefix: &str,
    current_version: &str,
    options: SelfUpdateOptions,
) -> Result<(), Box<dyn std::error::Error>> {
    let asset_name = current_asset_name(binary_prefix)?;
    let companion_recension_asset = if binary_prefix == "legion" {
        Some(current_asset_name("recension")?)
    }
    else {
        None
    };
    let companion_vexillum_asset = if binary_prefix == "legion" {
        Some(current_asset_name("vexillum")?)
    }
    else {
        None
    };
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()?;

    let release_api_url = match options
        .requested_version
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
    {
        Some(requested_raw) => {
            let normalized_tag = if requested_raw.starts_with('v') || requested_raw.starts_with('V') {
                requested_raw.to_string()
            }
            else {
                format!("v{}", requested_raw)
            };
            format!("{}/{}", GITHUB_TAG_RELEASE_BASE_URL, normalized_tag)
        }
        None => GITHUB_LATEST_RELEASE_URL.to_string(),
    };

    let release_response = client
        .get(&release_api_url)
        .header("User-Agent", "legion-updater")
        .header("Accept", "application/vnd.github+json")
        .send()
        .await?;

    if !release_response.status().is_success() {
        return Err(format!("GitHub release check failed: HTTP {}", release_response.status()).into());
    }

    let release_json: Value = release_response.json().await?;
    let latest_tag = release_json
        .get("tag_name")
        .and_then(|value| value.as_str())
        .ok_or("missing tag_name in GitHub release")?;

    let is_downgrade = match (parse_semver(current_version), parse_semver(latest_tag)) {
        (Some(cur), Some(target)) => target < cur,
        _ => false,
    };

    let current_exe_path = std::env::current_exe()?;
    let parent_directory = current_exe_path
        .parent()
        .ok_or("cannot resolve executable directory")?;
    let file_name = current_exe_path
        .file_name()
        .and_then(|value| value.to_str())
        .ok_or("cannot resolve executable file name")?;
    let vex_bin_name = if cfg!(windows) {
        "vexillum.exe"
    }
    else {
        "vexillum"
    };
    let rec_bin_name = if cfg!(windows) {
        "recension.exe"
    }
    else {
        "recension"
    };

    if options.requested_version.is_none() && !is_newer_version(current_version, latest_tag) {
        if binary_prefix == "vexillum" {
            let _ = ensure_vexillum_aliases(&current_exe_path);
        }
        else if binary_prefix == "legion" {
            let sibling_vex = parent_directory.join(vex_bin_name);
            if sibling_vex.is_file() {
                let _ = ensure_vexillum_aliases(&sibling_vex);
            }
        }
        println!("Already up to date (v{}, latest: {})", current_version, latest_tag);
        return Ok(());
    }

    if options.requested_version.is_some()
        && parse_semver(current_version) == parse_semver(latest_tag)
    {
        if binary_prefix == "legion" {
            let sibling_vex = parent_directory.join(vex_bin_name);
            if sibling_vex.is_file() {
                let _ = ensure_vexillum_aliases(&sibling_vex);
            }
        }
        println!("Already at {} (v{}).", latest_tag, current_version);
        return Ok(());
    }

    if is_downgrade && !options.assume_yes {
        confirm_downgrade_update(current_version, latest_tag)?;
    }

    let assets = release_json
        .get("assets")
        .and_then(|value| value.as_array())
        .ok_or("missing assets list in GitHub release")?;

    let mut download_url: Option<String> = None;
    let mut recension_url: Option<String> = None;
    let mut vexillum_url: Option<String> = None;
    let mut checksums_url: Option<String> = None;

    for asset in assets {
        let name = asset.get("name").and_then(|value| value.as_str()).unwrap_or("");
        let url = asset
            .get("browser_download_url")
            .and_then(|value| value.as_str())
            .unwrap_or("");
        if url.is_empty() {
            continue;
        }
        if name == asset_name {
            download_url = Some(url.to_string());
        }
        else if companion_recension_asset.as_deref() == Some(name) {
            recension_url = Some(url.to_string());
        }
        else if companion_vexillum_asset.as_deref() == Some(name) {
            vexillum_url = Some(url.to_string());
        }
        else if name == "SHA256SUMS.txt" {
            checksums_url = Some(url.to_string());
        }
    }

    let binary_url = download_url.ok_or_else(|| {
        format!("asset '{}' not found in release {}", asset_name, latest_tag)
    })?;

    let sums_text: Option<String> = if let Some(sums_url) = checksums_url {
        let sums_response = client
            .get(&sums_url)
            .header("User-Agent", "legion-updater")
            .send()
            .await?;
        if sums_response.status().is_success() {
            Some(sums_response.text().await?)
        }
        else {
            None
        }
    }
    else {
        None
    };

    println!("Downloading {} ({})...", asset_name, latest_tag);
    let binary_bytes =
        download_and_verify_asset(&client, &binary_url, &asset_name, sums_text.as_deref()).await?;

    let rec_bytes = if let (Some(rec_asset), Some(rec_url)) = (&companion_recension_asset, &recension_url) {
        println!("Downloading {} ({})...", rec_asset, latest_tag);
        Some(download_and_verify_asset(&client, rec_url, rec_asset, sums_text.as_deref()).await?)
    }
    else {
        None
    };

    let vex_bytes = if let (Some(vex_asset), Some(vex_url)) = (&companion_vexillum_asset, &vexillum_url) {
        println!("Downloading {} ({})...", vex_asset, latest_tag);
        Some(download_and_verify_asset(&client, vex_url, vex_asset, sums_text.as_deref()).await?)
    }
    else {
        None
    };

    let installed_service = if binary_prefix == "legion" {
        detect_installed_service()
    }
    else {
        None
    };
    let target_data_dir = if binary_prefix == "legion" {
        resolve_target_data_dir(&options, installed_service.as_ref())
    }
    else {
        None
    };
    let target_key_file = resolve_target_key_file(&options, installed_service.as_ref());
    let target_bind = resolve_target_bind(&options, installed_service.as_ref());

    let mut service_was_stopped = false;
    if let Some(service) = installed_service.as_ref() {
        stop_installed_service(service);
        service_was_stopped = true;
    }

    let rec_target = parent_directory.join(rec_bin_name);
    if is_downgrade && binary_prefix == "legion" {
        if let Some(data_dir) = target_data_dir.as_ref() {
            if data_dir.join("legion.db").is_file() && rec_target.is_file() {
                run_recension_command(
                    &rec_target,
                    data_dir,
                    target_key_file.as_deref(),
                    Some(latest_tag),
                )?;
            }
        }
    }

    let staged_path = parent_directory.join(format!("{}.new", file_name));
    fs::write(&staged_path, &binary_bytes)?;
    install_staged_binary(&staged_path, &current_exe_path)?;
    clear_macos_quarantine(&current_exe_path);
    println!("Updated {} to {} (v{} -> {}).", file_name, latest_tag, current_version, latest_tag);

    if let Some(bytes) = rec_bytes {
        let rec_staged = parent_directory.join(format!("{}.new", rec_bin_name));
        fs::write(&rec_staged, &bytes)?;
        install_staged_binary(&rec_staged, &rec_target)?;
        clear_macos_quarantine(&rec_target);
        println!("Updated {} -> {}.", rec_bin_name, rec_target.display());
    }

    let vexillum_updated = vex_bytes.is_some();
    if let Some(bytes) = vex_bytes {
        let vex_target = parent_directory.join(vex_bin_name);
        let vex_staged = parent_directory.join(format!("{}.new", vex_bin_name));
        fs::write(&vex_staged, &bytes)?;
        install_staged_binary(&vex_staged, &vex_target)?;
        clear_macos_quarantine(&vex_target);
        println!("Updated {} -> {}.", vex_bin_name, vex_target.display());
        if let Ok(created) = ensure_vexillum_aliases(&vex_target) {
            if !created.is_empty() {
                println!("Ensured CLI aliases: {}", created.join(", "));
            }
        }
    }

    if !is_downgrade && binary_prefix == "legion" {
        if let Some(data_dir) = target_data_dir.as_ref() {
            if data_dir.join("legion.db").is_file() && rec_target.is_file() {
                run_recension_command(
                    &rec_target,
                    data_dir,
                    target_key_file.as_deref(),
                    None,
                )?;
            }
        }
    }

    if service_was_stopped {
        if let Some(service) = installed_service.as_ref() {
            start_installed_service(service)?;
            tokio::time::sleep(Duration::from_secs(1)).await;
            let health_url = format!("{}/health", probe_base_url(&target_bind));
            match client.get(&health_url).send().await {
                Ok(resp) if resp.status().is_success() => {
                    println!("Verified running server: {} (healthy)", health_url);
                }
                _ => {
                    println!("Service restarted (bind: {}). Check status with `legion --status` if still warming up.", target_bind);
                }
            }
        }
    }
    else if binary_prefix == "legion" && target_data_dir.is_none() {
        println!(
            "No registered service or data directory detected automatically. Run `{} --data-dir <data-dir>` if migrating manually.",
            rec_bin_name
        );
    }

    if vexillum_updated {
        println!("Reconnect active AI sessions to load the new MCP binary: Claude Code -> /mcp reconnect legion (or /mcp -> Reconnect); other clients -> reconnect/restart MCP.");
    }

    Ok(())
}

fn install_staged_binary(
    staged_path: &std::path::Path,
    target_path: &std::path::Path,
) -> Result<(), Box<dyn std::error::Error>> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(staged_path, fs::Permissions::from_mode(0o755))?;
        fs::rename(staged_path, target_path)?;
        return Ok(());
    }

    #[cfg(windows)]
    {
        let parent_directory = target_path
            .parent()
            .ok_or("cannot resolve executable directory")?;
        let file_name = target_path
            .file_name()
            .and_then(|value| value.to_str())
            .ok_or("cannot resolve executable file name")?;
        let old_prefix = format!("{}.old", file_name);
        if let Ok(entries) = fs::read_dir(parent_directory) {
            for entry in entries.flatten() {
                if let Some(name) = entry.file_name().to_str() {
                    if name.starts_with(&old_prefix) {
                        let _ = fs::remove_file(entry.path());
                    }
                }
            }
        }
        if target_path.exists() {
            let mut backup_path =
                parent_directory.join(format!("{}.old.{}", file_name, std::process::id()));
            if backup_path.exists() {
                let timestamp_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|duration| duration.as_millis())
                    .unwrap_or(0);
                backup_path = parent_directory.join(format!(
                    "{}.old.{}.{}",
                    file_name,
                    std::process::id(),
                    timestamp_ms
                ));
            }
            fs::rename(target_path, &backup_path)?;
            if let Err(error) = fs::rename(staged_path, target_path) {
                let _ = fs::rename(&backup_path, target_path);
                return Err(error.into());
            }
        }
        else {
            fs::rename(staged_path, target_path)?;
        }
        Ok(())
    }

    #[cfg(not(any(unix, windows)))]
    {
        fs::rename(staged_path, target_path)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sha256_known_vector() {
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }

    #[test]
    fn test_semver_comparison() {
        assert_eq!(parse_semver("v0.2.0"), Some((0, 2, 0)));
        assert_eq!(parse_semver("0.1.0"), Some((0, 1, 0)));
        assert!(is_newer_version("0.1.0", "v0.2.0"));
        assert!(!is_newer_version("0.2.0", "v0.2.0"));
        assert!(!is_newer_version("0.2.0", "v0.1.9"));
    }

    #[test]
    fn test_service_arg_parsers() {
        let plist = r#"
<plist version="1.0"><dict>
  <key>Label</key><string>com.legion.server</string>
  <key>ProgramArguments</key>
  <array>
    <string>/Users/test/.local/bin/legion</string>
    <string>--bind</string>
    <string>0.0.0.0:12910</string>
    <string>--data-dir</string>
    <string>/Users/test/legion/data</string>
    <string>--key-file=/Users/test/keys/legion.key</string>
  </array>
</dict></plist>"#;
        let parsed_plist = parse_launchd_plist_args(plist);
        assert_eq!(parsed_plist.bind.as_deref(), Some("0.0.0.0:12910"));
        assert_eq!(parsed_plist.data_dir.as_deref(), Some("/Users/test/legion/data"));
        assert_eq!(parsed_plist.key_file.as_deref(), Some("/Users/test/keys/legion.key"));

        let unit = "[Unit]\nDescription=Legion\n[Service]\nExecStart=/home/u/.local/bin/legion --bind 127.0.0.1:12911 --data-dir \"/home/u/legion data\"\n";
        let parsed_systemd = parse_systemd_exec_start(unit);
        assert_eq!(parsed_systemd.bind.as_deref(), Some("127.0.0.1:12911"));
        assert_eq!(parsed_systemd.data_dir.as_deref(), Some("/home/u/legion data"));

        let win_args = "--bind \"0.0.0.0:12910\" --data-dir \"C:\\Users\\Me\\legion data\"";
        let parsed_win = parse_cli_flag_args(win_args);
        assert_eq!(parsed_win.bind.as_deref(), Some("0.0.0.0:12910"));
        assert_eq!(parsed_win.data_dir.as_deref(), Some("C:\\Users\\Me\\legion data"));
    }

    #[test]
    fn test_ensure_vexillum_aliases_preserves_unrelated_files() {
        let dir = std::env::temp_dir().join(format!("legion_alias_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let target_name = if cfg!(windows) { "vexillum.exe" } else { "vexillum" };
        let vex_path = dir.join(target_name);
        fs::write(&vex_path, b"dummy").unwrap();

        let vx_name = if cfg!(windows) { "vx.cmd" } else { "vx" };
        let unrelated_vx = dir.join(vx_name);
        fs::write(&unrelated_vx, b"keep-me").unwrap();

        let created = ensure_vexillum_aliases(&vex_path).unwrap();
        assert!(!created.iter().any(|item| item == vx_name));
        assert_eq!(fs::read(&unrelated_vx).unwrap(), b"keep-me");
        let _ = fs::remove_dir_all(&dir);
    }
}
