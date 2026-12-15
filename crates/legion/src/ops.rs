use serde_json::Value;
use std::fs;
use std::path::Path;
use std::time::Duration;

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

pub async fn run_self_update(
    binary_prefix: &str,
    current_version: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let asset_name = current_asset_name(binary_prefix)?;
    let companion_recension_asset = if binary_prefix == "legion" {
        Some(current_asset_name("recension")?)
    }
    else {
        None
    };
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()?;

    let release_response = client
        .get(GITHUB_LATEST_RELEASE_URL)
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
        .ok_or("missing tag_name in latest GitHub release")?;

    if !is_newer_version(current_version, latest_tag) {
        println!("Already up to date (v{}, latest: {})", current_version, latest_tag);
        return Ok(());
    }

    let assets = release_json
        .get("assets")
        .and_then(|value| value.as_array())
        .ok_or("missing assets list in latest GitHub release")?;

    let mut download_url: Option<String> = None;
    let mut recension_url: Option<String> = None;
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

    if let (Some(rec_asset), Some(rec_url)) = (companion_recension_asset, recension_url) {
        println!("Downloading {} ({})...", rec_asset, latest_tag);
        let rec_bytes =
            download_and_verify_asset(&client, &rec_url, &rec_asset, sums_text.as_deref()).await?;
        let rec_bin_name = if cfg!(windows) {
            "recension.exe"
        }
        else {
            "recension"
        };
        let rec_target = parent_directory.join(rec_bin_name);
        let rec_staged = parent_directory.join(format!("{}.new", rec_bin_name));
        fs::write(&rec_staged, &rec_bytes)?;
        install_staged_binary(&rec_staged, &rec_target)?;
        println!("Updated {} -> {}.", rec_bin_name, rec_target.display());
        println!(
            "If upgrading across schema generations (e.g. v0.3.5 -> v0.3.6), stop the running legion server, run `{} --data-dir <data-dir>`, then start legion again.",
            rec_bin_name
        );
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
}
