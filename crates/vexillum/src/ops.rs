use crate::cli::ClientConfig;
use serde_json::Value;
use std::fs;
use std::time::{Duration, Instant};

const GITHUB_LATEST_RELEASE_URL: &str = "https://api.github.com/repos/ddukbaek2/legion/releases/latest";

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

fn mask_agent_token(raw_token: &str) -> String {
    let trimmed = raw_token.trim();
    if trimmed.is_empty() {
        return "(not set)".to_string();
    }
    if trimmed.len() <= 8 {
        return "***".to_string();
    }
    format!("{}...{}", &trimmed[..5], &trimmed[trimmed.len() - 4..])
}

pub async fn run_client_status(client_config: &ClientConfig) -> Result<(), Box<dyn std::error::Error>> {
    println!("vexillum v{}", env!("CARGO_PKG_VERSION"));
    let base_url = client_config.host.trim_end_matches('/');
    println!("host: {}", base_url);
    println!("agent_token: {}", mask_agent_token(&client_config.token));

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(3))
        .build()?;
    let health_url = format!("{}/health", base_url);
    let started = Instant::now();
    match client.get(&health_url).send().await {
        Ok(response) if response.status().is_success() => {
            let elapsed_ms = started.elapsed().as_millis();
            println!("health: OK ({}ms)", elapsed_ms);
            if !client_config.token.trim().is_empty() {
                let me_url = format!("{}/api/me", base_url);
                match client.get(&me_url).bearer_auth(&client_config.token).send().await {
                    Ok(me_response) => {
                        let status = me_response.status();
                        let body = me_response.text().await.unwrap_or_default();
                        if status.is_success() {
                            println!("auth: OK ({})", body.trim());
                        }
                        else {
                            println!("auth: HTTP {} ({})", status, body.trim());
                        }
                    }
                    Err(error) => {
                        println!("auth: ERROR ({})", error);
                    }
                }
            }
            else {
                println!("auth: SKIPPED (LEGION_AGENT_TOKEN not set)");
            }
        }
        Ok(response) => {
            println!("health: HTTP {}", response.status());
        }
        Err(error) => {
            println!("health: UNREACHABLE ({})", error);
        }
    }
    Ok(())
}

pub async fn run_self_update(
    binary_prefix: &str,
    current_version: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let asset_name = current_asset_name(binary_prefix)?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()?;

    let release_response = client
        .get(GITHUB_LATEST_RELEASE_URL)
        .header("User-Agent", "vexillum-updater")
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
        .ok_or("missing tag_name in latest GitHub release")?;

    if !is_newer_version(current_version, latest_tag) {
        if binary_prefix == "vexillum" {
            if let Ok(current_exe_path) = std::env::current_exe() {
                if let Ok(created) = ensure_cli_aliases(&current_exe_path) {
                    if !created.is_empty() {
                        println!("Ensured CLI aliases: {}", created.join(", "));
                    }
                }
            }
        }
        println!("Already up to date (v{}, latest: {})", current_version, latest_tag);
        return Ok(());
    }

    let assets = release_json
        .get("assets")
        .and_then(|value| value.as_array())
        .ok_or("missing assets list in latest GitHub release")?;

    let mut download_url: Option<String> = None;
    let mut checksums_url: Option<String> = None;

    for asset in assets {
        let name = asset.get("name").and_then(|value| value.as_str()).unwrap_or("");
        let url = asset
            .get("browser_download_url")
            .and_then(|value| value.as_str())
            .unwrap_or("");
        if name == asset_name && !url.is_empty() {
            download_url = Some(url.to_string());
        }
        if name == "SHA256SUMS.txt" && !url.is_empty() {
            checksums_url = Some(url.to_string());
        }
    }

    let binary_url = download_url.ok_or_else(|| {
        format!("asset '{}' not found in release {}", asset_name, latest_tag)
    })?;

    println!("Downloading {} ({})...", asset_name, latest_tag);
    let binary_response = client
        .get(&binary_url)
        .header("User-Agent", "vexillum-updater")
        .send()
        .await?;
    if !binary_response.status().is_success() {
        return Err(format!("binary download failed: HTTP {}", binary_response.status()).into());
    }
    let binary_bytes = binary_response.bytes().await?;
    let actual_sha256 = sha256_hex(&binary_bytes);

    if let Some(sums_url) = checksums_url {
        let sums_response = client
            .get(&sums_url)
            .header("User-Agent", "vexillum-updater")
            .send()
            .await?;
        if sums_response.status().is_success() {
            let sums_text = sums_response.text().await?;
            for line in sums_text.lines() {
                let mut parts = line.split_whitespace();
                let expected_hash = parts.next().unwrap_or("");
                let line_asset = parts.next().unwrap_or("");
                if line_asset == asset_name && !expected_hash.is_empty() {
                    if !expected_hash.eq_ignore_ascii_case(&actual_sha256) {
                        return Err(format!(
                            "SHA-256 mismatch for {}: expected {}, got {}",
                            asset_name, expected_hash, actual_sha256
                        ).into());
                    }
                    println!("Verified SHA-256: {}", actual_sha256);
                    break;
                }
            }
        }
    }

    let current_exe_path = std::env::current_exe()?;
    let parent_directory = current_exe_path
        .parent()
        .ok_or("cannot resolve executable directory")?;
    let file_name = current_exe_path
        .file_name()
        .and_then(|value| value.to_str())
        .ok_or("cannot resolve executable file name")?;

    let staged_path = parent_directory.join(format!("{}.new", file_name));
    fs::write(&staged_path, &binary_bytes)?;
    install_staged_binary(&staged_path, &current_exe_path)?;

    println!("Updated {} to {} (v{} -> {}).", file_name, latest_tag, current_version, latest_tag);
    if binary_prefix == "vexillum" {
        if let Ok(created) = ensure_cli_aliases(&current_exe_path) {
            if !created.is_empty() {
                println!("Ensured CLI aliases: {}", created.join(", "));
            }
        }
        println!("Reconnect active AI sessions to load the new MCP binary: Claude Code -> /mcp reconnect legion (or /mcp -> Reconnect); other clients -> reconnect/restart MCP.");
    }
    Ok(())
}

const CLI_ALIAS_NAMES: &[&str] = &["vx", "vex", "vexil"];

/// Creates short CLI aliases (`vx`, `vex`, `vexil`) next to the installed `vexillum` binary
/// without overwriting any unrelated regular file that happens to share one of those names.
pub fn ensure_cli_aliases(
    vexillum_exe_path: &std::path::Path,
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

fn install_staged_binary(
    staged_path: &std::path::Path,
    target_path: &std::path::Path,
) -> Result<(), Box<dyn std::error::Error>> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let permissions = fs::Permissions::from_mode(0o755);
        fs::set_permissions(staged_path, permissions)?;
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
    }

    #[test]
    fn test_semver_comparison() {
        assert_eq!(parse_semver("v0.2.0"), Some((0, 2, 0)));
        assert!(is_newer_version("0.1.0", "v0.2.0"));
        assert!(!is_newer_version("0.2.0", "v0.2.0"));
    }

    #[test]
    fn test_ensure_cli_aliases_preserves_unrelated_files() {
        let test_dir = std::env::temp_dir().join(format!(
            "vexillum_alias_test_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|duration| duration.as_nanos())
                .unwrap_or(0)
        ));
        fs::create_dir_all(&test_dir).unwrap();
        let target_name = if cfg!(windows) { "vexillum.exe" } else { "vexillum" };
        let exe_path = test_dir.join(target_name);
        fs::write(&exe_path, b"dummy").unwrap();

        let existing_vx_name = if cfg!(windows) { "vx.cmd" } else { "vx" };
        let unrelated_vx_path = test_dir.join(existing_vx_name);
        fs::write(&unrelated_vx_path, b"unrelated-tool").unwrap();

        let created = ensure_cli_aliases(&exe_path).unwrap();
        assert!(!created.iter().any(|name| name == existing_vx_name));
        assert_eq!(fs::read(&unrelated_vx_path).unwrap(), b"unrelated-tool");

        let expected_vex_name = if cfg!(windows) { "vex.cmd" } else { "vex" };
        let expected_vexil_name = if cfg!(windows) { "vexil.cmd" } else { "vexil" };
        assert!(created.iter().any(|name| name == expected_vex_name));
        assert!(created.iter().any(|name| name == expected_vexil_name));
        assert!(test_dir.join(expected_vex_name).exists());
        assert!(test_dir.join(expected_vexil_name).exists());

        let _ = fs::remove_dir_all(&test_dir);
    }
}
