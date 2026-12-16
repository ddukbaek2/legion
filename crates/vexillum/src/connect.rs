use crate::cli::ClientConfig;
use serde_json::{json, Map, Value};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

const LEGION_MD_START: &str = "<!-- legion:start -->";
const LEGION_MD_END: &str = "<!-- legion:end -->";
const LEGION_TOML_START: &str = "# legion:start";
const LEGION_TOML_END: &str = "# legion:end";

pub fn format_wake_line(wake_event: &Value) -> String {
    let reason = wake_event
        .get("reason")
        .and_then(|value| value.as_str())
        .unwrap_or("manual");
    let target = wake_event
        .get("target")
        .and_then(|value| value.as_str())
        .unwrap_or("*");
    let sender = wake_event
        .get("sender")
        .and_then(|value| value.as_str())
        .unwrap_or("user");
    let unread = wake_event
        .get("unread")
        .and_then(|value| value.as_i64())
        .unwrap_or(0);
    let note = wake_event
        .get("note")
        .and_then(|value| value.as_str())
        .unwrap_or("")
        .trim();

    let mut line = format!(
        "WAKE reason={} target={} sender={} unread={}",
        reason, target, sender, unread
    );
    if !note.is_empty() {
        line.push_str(&format!(" note={}", note));
    }
    line
}

pub async fn run_wait_loop(
    client_config: &ClientConfig,
    max_wait_secs: u64,
) -> Result<String, Box<dyn std::error::Error>> {
    if client_config.token.trim().is_empty() {
        return Err("LEGION_AGENT_TOKEN is required for wait".into());
    }

    let started = Instant::now();
    let max_duration = Duration::from_secs(max_wait_secs);
    let mut consecutive_errors: u32 = 0;

    loop {
        let poll_secs = if max_wait_secs == 0 {
            25
        }
        else {
            let elapsed = started.elapsed();
            if elapsed >= max_duration {
                return Ok("TIMEOUT".to_string());
            }
            let remaining_secs = max_duration.saturating_sub(elapsed).as_secs().max(1);
            remaining_secs.min(25)
        };

        match client_config.wait_wake(poll_secs).await {
            Ok(Some(wake_event)) => {
                return Ok(format_wake_line(&wake_event));
            }
            Ok(None) => {
                consecutive_errors = 0;
            }
            Err(_) => {
                consecutive_errors = consecutive_errors.saturating_add(1);
                let delay_secs = match consecutive_errors {
                    1 => 2,
                    2 => 5,
                    3 => 10,
                    _ => 15,
                };
                let sleep_duration = if max_wait_secs == 0 {
                    Duration::from_secs(delay_secs)
                }
                else {
                    let elapsed = started.elapsed();
                    if elapsed >= max_duration {
                        return Ok("TIMEOUT".to_string());
                    }
                    let remaining = max_duration.saturating_sub(elapsed);
                    Duration::from_secs(delay_secs).min(remaining)
                };
                tokio::time::sleep(sleep_duration).await;
            }
        }
    }
}

fn resolve_home_directory() -> Result<PathBuf, Box<dyn std::error::Error>> {
    if let Some(home_value) = std::env::var_os("HOME") {
        let home_path = PathBuf::from(home_value);
        if !home_path.as_os_str().is_empty() {
            return Ok(home_path);
        }
    }
    if let Some(user_profile_value) = std::env::var_os("USERPROFILE") {
        let profile_path = PathBuf::from(user_profile_value);
        if !profile_path.as_os_str().is_empty() {
            return Ok(profile_path);
        }
    }
    Err("could not determine user home directory (HOME/USERPROFILE missing)".into())
}

fn resolve_vexillum_executable() -> String {
    if let Ok(exe_path) = std::env::current_exe() {
        if exe_path.exists() {
            if let Some(stem) = exe_path.file_stem().and_then(|value| value.to_str()) {
                if stem.eq_ignore_ascii_case("vexillum") {
                    return exe_path.to_string_lossy().to_string();
                }
            }
        }
    }
    "vexillum".to_string()
}

fn build_stdio_mcp_entry(client_config: &ClientConfig) -> Value {
    let normalized_host = client_config.host.trim().trim_end_matches('/');
    let trimmed_token = client_config.token.trim();
    let executable = resolve_vexillum_executable();
    json!({
        "command": executable,
        "args": ["mcp"],
        "env": {
            "LEGION_SERVER_HOST": normalized_host,
            "LEGION_AGENT_TOKEN": trimmed_token
        }
    })
}

fn merge_mcp_server_json(
    target_path: &Path,
    server_name: &str,
    server_entry: Value,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut root_object = if target_path.exists() {
        let existing_text = fs::read_to_string(target_path)?;
        let trimmed = existing_text.trim();
        if trimmed.is_empty() {
            Map::new()
        }
        else {
            let parsed: Value = serde_json::from_str(trimmed)?;
            parsed
                .as_object()
                .cloned()
                .ok_or("existing MCP config file must be a JSON object")?
        }
    }
    else {
        Map::new()
    };

    let servers_value = root_object
        .entry("mcpServers".to_string())
        .or_insert_with(|| Value::Object(Map::new()));
    let servers_object = servers_value
        .as_object_mut()
        .ok_or("existing 'mcpServers' entry must be a JSON object")?;
    servers_object.insert(server_name.to_string(), server_entry);

    if let Some(parent_directory) = target_path.parent() {
        if !parent_directory.as_os_str().is_empty() {
            fs::create_dir_all(parent_directory)?;
        }
    }
    let formatted = serde_json::to_string_pretty(&Value::Object(root_object))?;
    fs::write(target_path, format!("{}\n", formatted))?;
    Ok(())
}

fn upsert_managed_block(
    target_path: &Path,
    start_marker: &str,
    end_marker: &str,
    block_body: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let wrapped_block = format!(
        "{}\n{}\n{}",
        start_marker,
        block_body.trim_end(),
        end_marker
    );

    let updated_content = if target_path.exists() {
        let existing_text = fs::read_to_string(target_path)?;
        if let Some(start_index) = existing_text.find(start_marker) {
            if let Some(relative_end) = existing_text[start_index..].find(end_marker) {
                let end_index = start_index + relative_end + end_marker.len();
                let prefix = existing_text[..start_index].trim_end();
                let suffix = existing_text[end_index..].trim_start();
                let mut rebuilt = String::new();
                if !prefix.is_empty() {
                    rebuilt.push_str(prefix);
                    rebuilt.push_str("\n\n");
                }
                rebuilt.push_str(&wrapped_block);
                if !suffix.is_empty() {
                    rebuilt.push_str("\n\n");
                    rebuilt.push_str(suffix);
                }
                rebuilt.push('\n');
                rebuilt
            }
            else if existing_text.trim().is_empty() {
                format!("{}\n", wrapped_block)
            }
            else {
                format!("{}\n\n{}\n", existing_text.trim_end(), wrapped_block)
            }
        }
        else if existing_text.trim().is_empty() {
            format!("{}\n", wrapped_block)
        }
        else {
            format!("{}\n\n{}\n", existing_text.trim_end(), wrapped_block)
        }
    }
    else {
        format!("{}\n", wrapped_block)
    };

    if let Some(parent_directory) = target_path.parent() {
        if !parent_directory.as_os_str().is_empty() {
            fs::create_dir_all(parent_directory)?;
        }
    }
    fs::write(target_path, updated_content)?;
    Ok(())
}

fn ensure_git_info_exclude(
    workspace_directory: &Path,
    relative_patterns: &[&str],
) -> Result<(), Box<dyn std::error::Error>> {
    let git_directory = workspace_directory.join(".git");
    if !git_directory.is_dir() {
        return Ok(());
    }
    let exclude_path = git_directory.join("info").join("exclude");
    if let Some(info_directory) = exclude_path.parent() {
        fs::create_dir_all(info_directory)?;
    }

    let existing_text = if exclude_path.exists() {
        fs::read_to_string(&exclude_path)?
    }
    else {
        String::new()
    };
    let mut lines: Vec<String> = existing_text
        .lines()
        .map(str::to_string)
        .collect();
    let mut changed = false;

    for pattern in relative_patterns {
        let already_present = lines.iter().any(|existing_line| existing_line.trim() == *pattern);
        if !already_present {
            lines.push((*pattern).to_string());
            changed = true;
        }
    }

    if changed {
        let mut output = lines.join("\n");
        if !output.ends_with('\n') {
            output.push('\n');
        }
        fs::write(exclude_path, output)?;
    }
    Ok(())
}

pub fn sanitize_profile_name(raw_profile: &str) -> Result<String, Box<dyn std::error::Error>> {
    let trimmed = raw_profile.trim();
    if trimmed.is_empty() || trimmed == "." || trimmed == ".." {
        return Err("profile name cannot be empty or '.' / '..'".into());
    }
    for character in trimmed.chars() {
        if character.is_ascii_control()
            || character.is_whitespace()
            || matches!(character, '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|')
        {
            return Err(format!(
                "profile name '{}' contains invalid characters",
                trimmed
            )
            .into());
        }
    }
    Ok(trimmed.to_string())
}

fn write_legion_profile_mcp_json(
    workspace_directory: &Path,
    profile_name: &str,
    client_config: &ClientConfig,
) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let profile_path = workspace_directory
        .join(".legion")
        .join(format!("{}.mcp.json", profile_name));
    merge_mcp_server_json(&profile_path, "legion", build_stdio_mcp_entry(client_config))?;
    ensure_git_info_exclude(workspace_directory, &[".legion/"])?;
    Ok(profile_path)
}

pub fn load_profile_config(
    workspace_directory: &Path,
    raw_profile: &str,
) -> Result<ClientConfig, Box<dyn std::error::Error>> {
    let profile_name = sanitize_profile_name(raw_profile)?;
    let profile_path = workspace_directory
        .join(".legion")
        .join(format!("{}.mcp.json", profile_name));
    if !profile_path.is_file() {
        return Err(format!(
            "profile config not found: {} (run `vexillum connect <provider> --profile {}` first)",
            profile_path.display(),
            profile_name
        )
        .into());
    }
    let raw_text = fs::read_to_string(&profile_path)?;
    let parsed: Value = serde_json::from_str(&raw_text)?;
    let env_object = parsed
        .get("mcpServers")
        .and_then(|servers| servers.get("legion"))
        .and_then(|entry| entry.get("env"))
        .and_then(|env_value| env_value.as_object())
        .ok_or_else(|| format!("malformed profile config (missing mcpServers.legion.env): {}", profile_path.display()))?;

    let token = env_object
        .get("LEGION_AGENT_TOKEN")
        .and_then(|value| value.as_str())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| format!("LEGION_AGENT_TOKEN missing in {}", profile_path.display()))?
        .to_string();
    let host = env_object
        .get("LEGION_SERVER_HOST")
        .and_then(|value| value.as_str())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("http://127.0.0.1:12910")
        .to_string();
    Ok(ClientConfig { host, token })
}

fn build_wake_rule_markdown(client_config: &ClientConfig, profile_name: Option<&str>) -> String {
    let normalized_host = client_config.host.trim().trim_end_matches('/');
    let trimmed_token = client_config.token.trim();
    let executable = resolve_vexillum_executable();
    let heading = match profile_name {
        Some(profile) => format!("## Legion Workspace Integration (profile: {})", profile),
        None => "## Legion Workspace Integration".to_string(),
    };
    format!(
        "{}\n\
        - Available MCP tools: `send(to, msg, files?, reply_to?, call?, call_all?, no_reply?)`, `read(channel?, history?, from?, since?, until?, query?, limit?, before?)`, `channel()`, `file(id, save_to?)`.\n\
        - Messages tagged `[no-reply]` are read-only notifications; do not reply unless explicitly asked.\n\
        - When a message contains `[file:<id>:<name>]`, call MCP `file(id)` only if addressed to you or explicitly requested.\n\
        - Zero-token real-time wake loop: run `{} --server-host {} --agent-token {} wait` in a background shell command without polling inside the LLM.\n\
        - When the background `wait` command exits with `WAKE ...`, immediately call `read()`, handle the task or reply via `send()`, and launch `{} wait` in the background again before going idle.",
        heading, executable, normalized_host, trimmed_token, executable
    )
}

fn toml_escape_basic(input: &str) -> String {
    input
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
}

fn build_codex_toml_block(client_config: &ClientConfig, server_key: &str) -> String {
    let normalized_host = toml_escape_basic(client_config.host.trim().trim_end_matches('/'));
    let trimmed_token = toml_escape_basic(client_config.token.trim());
    let executable = toml_escape_basic(&resolve_vexillum_executable());
    format!(
        "[mcp_servers.{}]\n\
        command = \"{}\"\n\
        args = [\"mcp\"]\n\
        \n\
        [mcp_servers.{}.env]\n\
        LEGION_SERVER_HOST = \"{}\"\n\
        LEGION_AGENT_TOKEN = \"{}\"",
        server_key, executable, server_key, normalized_host, trimmed_token
    )
}

fn run_claude_command(
    workspace_directory: &Path,
    arguments: &[&str],
) -> Result<std::process::Output, std::io::Error> {
    let primary_result = Command::new("claude")
        .args(arguments)
        .current_dir(workspace_directory)
        .output();

    match primary_result {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound && cfg!(windows) => {
            Command::new("claude.cmd")
                .args(arguments)
                .current_dir(workspace_directory)
                .output()
        }
        other => other,
    }
}

fn connect_claude(
    client_config: &ClientConfig,
    global_scope: bool,
    workspace_directory: &Path,
    profile_name: Option<&str>,
    profile_mcp_path: Option<&Path>,
) -> Result<String, Box<dyn std::error::Error>> {
    if let (Some(profile), Some(mcp_path)) = (profile_name, profile_mcp_path) {
        let executable = resolve_vexillum_executable();
        let normalized_host = client_config.host.trim().trim_end_matches('/');
        let trimmed_token = client_config.token.trim();
        let relative_path = format!(".legion/{}.mcp.json", profile);
        return Ok(format!(
            "CONNECTED claude profile '{}' ({})\n\
            Launch dedicated Claude session for this profile:\n\
              claude --mcp-config {} --strict-mcp-config --dangerously-load-development-channels server:legion\n\
            Background wake command for this profile:\n\
              {} --server-host {} --agent-token {} wait",
            profile,
            mcp_path.display(),
            relative_path,
            executable,
            normalized_host,
            trimmed_token
        ));
    }

    let normalized_host = client_config.host.trim().trim_end_matches('/');
    let trimmed_token = client_config.token.trim();
    let host_env = format!("LEGION_SERVER_HOST={}", normalized_host);
    let token_env = format!("LEGION_AGENT_TOKEN={}", trimmed_token);
    let executable = resolve_vexillum_executable();

    let _ = run_claude_command(workspace_directory, &["mcp", "remove", "legion", "-s", "local"]);
    let _ = run_claude_command(workspace_directory, &["mcp", "remove", "legion", "-s", "project"]);
    let _ = run_claude_command(workspace_directory, &["mcp", "remove", "legion"]);
    if global_scope {
        let _ = run_claude_command(workspace_directory, &["mcp", "remove", "legion", "-s", "user"]);
    }

    let mut add_args = vec!["mcp", "add", "legion"];
    if global_scope {
        add_args.push("-s");
        add_args.push("user");
    }
    add_args.extend_from_slice(&[
        "-e",
        &host_env,
        "-e",
        &token_env,
        "--",
        &executable,
        "mcp",
    ]);

    match run_claude_command(workspace_directory, &add_args) {
        Ok(output) if output.status.success() => {
            Ok(format!(
                "CONNECTED claude (vexillum mcp registered: {})\nRun Claude Code with real-time wake enabled:\n  claude --dangerously-load-development-channels server:legion",
                executable
            ))
        }
        Ok(output) => {
            let stderr_text = String::from_utf8_lossy(&output.stderr).trim().to_string();
            let stdout_text = String::from_utf8_lossy(&output.stdout).trim().to_string();
            Err(format!(
                "claude mcp add failed: {} {}",
                stdout_text, stderr_text
            )
            .into())
        }
        Err(error) => {
            Err(format!(
                "failed to execute 'claude' CLI ({}). Run manually:\n  claude mcp add legion -e {} -e {} -- {} mcp",
                error, host_env, token_env, executable
            )
            .into())
        }
    }
}

fn connect_antigravity(
    client_config: &ClientConfig,
    global_scope: bool,
    workspace_directory: &Path,
    profile_name: Option<&str>,
) -> Result<String, Box<dyn std::error::Error>> {
    let server_entry = build_stdio_mcp_entry(client_config);
    let wake_rule = build_wake_rule_markdown(client_config, profile_name);
    let plugin_folder_name = match profile_name {
        Some(profile) => format!("legion-{}", profile),
        None => "legion".to_string(),
    };
    let server_key = match profile_name {
        Some(profile) => format!("legion_{}", profile),
        None => "legion".to_string(),
    };

    if global_scope {
        let home_directory = resolve_home_directory()?;
        let config_directory = home_directory.join(".gemini").join("config");
        let mcp_path = config_directory.join("mcp_config.json");
        let rule_path = config_directory.join("rules").join("legion-wake.md");

        merge_mcp_server_json(&mcp_path, &server_key, server_entry)?;
        upsert_managed_block(&rule_path, LEGION_MD_START, LEGION_MD_END, &wake_rule)?;
        return Ok(format!(
            "CONNECTED antigravity (global)\n- MCP: {}\n- Rule: {}",
            mcp_path.display(),
            rule_path.display()
        ));
    }

    let plugin_directory = workspace_directory
        .join(".agents")
        .join("plugins")
        .join(&plugin_folder_name);
    fs::create_dir_all(&plugin_directory)?;

    let plugin_manifest_path = plugin_directory.join("plugin.json");
    let manifest_json = serde_json::to_string_pretty(&json!({ "name": plugin_folder_name }))?;
    fs::write(&plugin_manifest_path, format!("{}\n", manifest_json))?;

    let mcp_path = plugin_directory.join("mcp_config.json");
    merge_mcp_server_json(&mcp_path, &server_key, server_entry)?;

    let rule_path = plugin_directory.join("rules").join("AGENTS.md");
    upsert_managed_block(&rule_path, LEGION_MD_START, LEGION_MD_END, &wake_rule)?;

    let exclude_pattern = format!(".agents/plugins/{}/", plugin_folder_name);
    ensure_git_info_exclude(workspace_directory, &[&exclude_pattern])?;

    Ok(format!(
        "CONNECTED antigravity (workspace plugin)\n- Manifest: {}\n- MCP: {}\n- Rule: {}",
        plugin_manifest_path.display(),
        mcp_path.display(),
        rule_path.display()
    ))
}

fn markdown_markers_for_profile(profile_name: Option<&str>) -> (String, String) {
    match profile_name {
        Some(profile) => (
            format!("<!-- legion:{}:start -->", profile),
            format!("<!-- legion:{}:end -->", profile),
        ),
        None => (LEGION_MD_START.to_string(), LEGION_MD_END.to_string()),
    }
}

fn toml_markers_for_profile(profile_name: Option<&str>) -> (String, String) {
    match profile_name {
        Some(profile) => (
            format!("# legion:{}:start", profile),
            format!("# legion:{}:end", profile),
        ),
        None => (LEGION_TOML_START.to_string(), LEGION_TOML_END.to_string()),
    }
}

fn connect_gemini(
    client_config: &ClientConfig,
    global_scope: bool,
    workspace_directory: &Path,
    profile_name: Option<&str>,
) -> Result<String, Box<dyn std::error::Error>> {
    let base_directory = if global_scope {
        resolve_home_directory()?
    }
    else {
        workspace_directory.to_path_buf()
    };

    let server_key = match profile_name {
        Some(profile) => format!("legion_{}", profile),
        None => "legion".to_string(),
    };
    let (start_marker, end_marker) = markdown_markers_for_profile(profile_name);

    let gemini_directory = base_directory.join(".gemini");
    let settings_path = gemini_directory.join("settings.json");
    let rule_path = gemini_directory.join("GEMINI.md");

    merge_mcp_server_json(&settings_path, &server_key, build_stdio_mcp_entry(client_config))?;
    upsert_managed_block(
        &rule_path,
        &start_marker,
        &end_marker,
        &build_wake_rule_markdown(client_config, profile_name),
    )?;

    if !global_scope {
        ensure_git_info_exclude(
            workspace_directory,
            &[".gemini/settings.json", ".gemini/GEMINI.md"],
        )?;
    }

    Ok(format!(
        "CONNECTED gemini\n- MCP: {}\n- Instructions: {}",
        settings_path.display(),
        rule_path.display()
    ))
}

fn connect_cursor(
    client_config: &ClientConfig,
    global_scope: bool,
    workspace_directory: &Path,
    profile_name: Option<&str>,
) -> Result<String, Box<dyn std::error::Error>> {
    let base_directory = if global_scope {
        resolve_home_directory()?
    }
    else {
        workspace_directory.to_path_buf()
    };

    let server_key = match profile_name {
        Some(profile) => format!("legion_{}", profile),
        None => "legion".to_string(),
    };
    let cursor_directory = base_directory.join(".cursor");
    let mcp_path = cursor_directory.join("mcp.json");
    merge_mcp_server_json(&mcp_path, &server_key, build_stdio_mcp_entry(client_config))?;

    if global_scope {
        return Ok(format!(
            "CONNECTED cursor (global)\n- MCP: {}",
            mcp_path.display()
        ));
    }

    let rule_filename = match profile_name {
        Some(profile) => format!("legion-{}.mdc", profile),
        None => "legion.mdc".to_string(),
    };
    let rule_path = cursor_directory.join("rules").join(&rule_filename);
    let rule_body = format!(
        "---\ndescription: Legion AI messenger protocol and zero-token background wait loop\nalwaysApply: true\n---\n\n{}",
        build_wake_rule_markdown(client_config, profile_name)
    );
    if let Some(rules_directory) = rule_path.parent() {
        fs::create_dir_all(rules_directory)?;
    }
    fs::write(&rule_path, format!("{}\n", rule_body.trim_end()))?;

    let exclude_rule = format!(".cursor/rules/{}", rule_filename);
    ensure_git_info_exclude(workspace_directory, &[".cursor/mcp.json", &exclude_rule])?;

    Ok(format!(
        "CONNECTED cursor\n- MCP: {}\n- Rule: {}",
        mcp_path.display(),
        rule_path.display()
    ))
}

fn connect_codex(
    client_config: &ClientConfig,
    global_scope: bool,
    workspace_directory: &Path,
    profile_name: Option<&str>,
) -> Result<String, Box<dyn std::error::Error>> {
    let base_directory = if global_scope {
        resolve_home_directory()?
    }
    else {
        workspace_directory.to_path_buf()
    };

    let server_key = match profile_name {
        Some(profile) => format!("legion_{}", profile),
        None => "legion".to_string(),
    };
    let (toml_start, toml_end) = toml_markers_for_profile(profile_name);
    let (md_start, md_end) = markdown_markers_for_profile(profile_name);

    let codex_directory = base_directory.join(".codex");
    let config_path = codex_directory.join("config.toml");
    let instructions_path = codex_directory.join("AGENTS.md");

    upsert_managed_block(
        &config_path,
        &toml_start,
        &toml_end,
        &build_codex_toml_block(client_config, &server_key),
    )?;
    upsert_managed_block(
        &instructions_path,
        &md_start,
        &md_end,
        &build_wake_rule_markdown(client_config, profile_name),
    )?;

    if !global_scope {
        ensure_git_info_exclude(
            workspace_directory,
            &[".codex/config.toml", ".codex/AGENTS.md"],
        )?;
    }

    Ok(format!(
        "CONNECTED codex\n- Config: {}\n- Instructions: {}",
        config_path.display(),
        instructions_path.display()
    ))
}

fn derive_token_profile_name(token: &str) -> String {
    let sanitized: String = token
        .trim()
        .chars()
        .filter(|character| character.is_ascii_alphanumeric() || matches!(character, '_' | '-'))
        .map(|character| character.to_ascii_lowercase())
        .collect();
    if sanitized.is_empty() {
        "agent".to_string()
    }
    else {
        sanitized
    }
}

fn extract_tokens_from_mcp_json(path: &Path) -> Vec<String> {
    let Ok(raw_text) = fs::read_to_string(path) else {
        return Vec::new();
    };
    let Ok(parsed) = serde_json::from_str::<Value>(&raw_text) else {
        return Vec::new();
    };
    let Some(servers) = parsed.get("mcpServers").and_then(|value| value.as_object()) else {
        return Vec::new();
    };

    let mut found_tokens = Vec::new();
    for entry in servers.values() {
        if let Some(token) = entry
            .get("env")
            .and_then(|env_value| env_value.get("LEGION_AGENT_TOKEN"))
            .and_then(|token_value| token_value.as_str())
            .map(str::trim)
            .filter(|token_str| !token_str.is_empty())
        {
            found_tokens.push(token.to_string());
        }
    }
    found_tokens
}

fn has_other_token_in_workspace(workspace_directory: &Path, current_token: &str) -> bool {
    let trimmed_current = current_token.trim();
    let mut candidate_tokens: Vec<String> = Vec::new();

    let legion_directory = workspace_directory.join(".legion");
    if let Ok(entries) = fs::read_dir(&legion_directory) {
        for entry in entries.flatten() {
            let entry_path = entry.path();
            if entry_path
                .file_name()
                .and_then(|name| name.to_str())
                .map(|name| name.ends_with(".mcp.json"))
                .unwrap_or(false)
            {
                candidate_tokens.extend(extract_tokens_from_mcp_json(&entry_path));
            }
        }
    }

    let json_candidates = [
        workspace_directory.join(".gemini").join("settings.json"),
        workspace_directory.join(".cursor").join("mcp.json"),
        workspace_directory
            .join(".agents")
            .join("plugins")
            .join("legion")
            .join("mcp_config.json"),
    ];
    for candidate_path in &json_candidates {
        candidate_tokens.extend(extract_tokens_from_mcp_json(candidate_path));
    }

    let codex_config_path = workspace_directory.join(".codex").join("config.toml");
    if let Ok(codex_text) = fs::read_to_string(&codex_config_path) {
        for line in codex_text.lines() {
            if let Some((key_part, value_part)) = line.split_once('=') {
                if key_part.trim() == "LEGION_AGENT_TOKEN" {
                    let parsed_token = value_part.trim().trim_matches('"').trim_matches('\'').trim();
                    if !parsed_token.is_empty() {
                        candidate_tokens.push(parsed_token.to_string());
                    }
                }
            }
        }
    }

    candidate_tokens
        .into_iter()
        .any(|found_token| !found_token.is_empty() && found_token != trimmed_current)
}

pub fn run_connect(
    client_config: &ClientConfig,
    provider: &str,
    global_scope: bool,
    target_directory: Option<&str>,
    raw_profile: Option<&str>,
) -> Result<String, Box<dyn std::error::Error>> {
    if client_config.token.trim().is_empty() {
        return Err("--agent-token or LEGION_AGENT_TOKEN is required for connect".into());
    }

    let explicit_profile = match raw_profile {
        Some(raw) if !raw.trim().is_empty() => Some(sanitize_profile_name(raw)?),
        _ => None,
    };

    if global_scope && explicit_profile.is_some() {
        return Err(
            "--profile is for workspace-local multi-agent configs (.legion/<profile>.mcp.json) and cannot be combined with --global"
                .into(),
        );
    }

    let workspace_directory = match target_directory
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        Some(custom_path) => PathBuf::from(custom_path),
        None => std::env::current_dir()?,
    };

    let (profile_name, profile_mcp_path) = if let Some(profile) = explicit_profile {
        let written_path =
            write_legion_profile_mcp_json(&workspace_directory, &profile, client_config)?;
        (Some(profile), Some(written_path))
    }
    else if !global_scope {
        let auto_profile = derive_token_profile_name(&client_config.token);
        let has_other_agent =
            has_other_token_in_workspace(&workspace_directory, &client_config.token);
        let written_path =
            write_legion_profile_mcp_json(&workspace_directory, &auto_profile, client_config)?;
        if has_other_agent {
            (Some(auto_profile), Some(written_path))
        }
        else {
            (None, None)
        }
    }
    else {
        (None, None)
    };

    let normalized_provider = provider.trim().to_lowercase();
    match normalized_provider.as_str() {
        "claude" | "claude-code" => connect_claude(
            client_config,
            global_scope,
            &workspace_directory,
            profile_name.as_deref(),
            profile_mcp_path.as_deref(),
        ),
        "antigravity" | "agy" => connect_antigravity(
            client_config,
            global_scope,
            &workspace_directory,
            profile_name.as_deref(),
        ),
        "gemini" | "gemini-cli" => connect_gemini(
            client_config,
            global_scope,
            &workspace_directory,
            profile_name.as_deref(),
        ),
        "cursor" => connect_cursor(
            client_config,
            global_scope,
            &workspace_directory,
            profile_name.as_deref(),
        ),
        "codex" => connect_codex(
            client_config,
            global_scope,
            &workspace_directory,
            profile_name.as_deref(),
        ),
        _ => Err(format!(
            "unsupported provider '{}' (supported: claude, antigravity, gemini, cursor, codex)",
            provider
        )
        .into()),
    }
}

fn is_workspace_directory(directory: &Path) -> bool {
    if resolve_home_directory().ok().as_deref() == Some(directory) {
        return false;
    }
    const WORKSPACE_MARKERS: &[&str] = &[
        ".git",
        ".legion",
        ".mcp.json",
        ".claude",
        ".gemini",
        ".cursor",
        ".codex",
        ".agents",
    ];
    WORKSPACE_MARKERS
        .iter()
        .any(|marker| directory.join(marker).exists())
}

pub fn ensure_workspace_profile_if_missing(
    workspace_directory: &Path,
    client_config: &ClientConfig,
) -> Result<Option<PathBuf>, Box<dyn std::error::Error>> {
    if client_config.token.trim().is_empty() || !is_workspace_directory(workspace_directory) {
        return Ok(None);
    }
    let profile_name = derive_token_profile_name(&client_config.token);
    let profile_path = workspace_directory
        .join(".legion")
        .join(format!("{}.mcp.json", profile_name));
    if profile_path.is_file() {
        return Ok(None);
    }
    let written_path =
        write_legion_profile_mcp_json(workspace_directory, &profile_name, client_config)?;
    Ok(Some(written_path))
}

pub fn ensure_workspace_profile_for_current_dir(client_config: &ClientConfig) {
    if let Ok(current_directory) = std::env::current_dir() {
        let _ = ensure_workspace_profile_if_missing(&current_directory, client_config);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEMP_COUNTER: AtomicU64 = AtomicU64::new(1);

    fn create_temp_workspace() -> PathBuf {
        let index = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "vexillum_connect_test_{}_{}",
            std::process::id(),
            index
        ));
        if path.exists() {
            let _ = fs::remove_dir_all(&path);
        }
        fs::create_dir_all(&path).unwrap();
        path
    }

    fn sample_config() -> ClientConfig {
        ClientConfig {
            host: "https://legion.example.com/".to_string(),
            token: "0123456789abcdef0123456789abcdef".to_string(),
        }
    }

    #[test]
    fn test_format_wake_line() {
        let with_note = json!({
            "reason": "manual",
            "target": "#dev",
            "sender": "human",
            "unread": 2,
            "note": "check mockup"
        });
        assert_eq!(
            format_wake_line(&with_note),
            "WAKE reason=manual target=#dev sender=human unread=2 note=check mockup"
        );

        let without_note = json!({
            "reason": "auto_message",
            "target": "assistant",
            "sender": "planner",
            "unread": 1,
            "note": ""
        });
        assert_eq!(
            format_wake_line(&without_note),
            "WAKE reason=auto_message target=assistant sender=planner unread=1"
        );
    }

    #[test]
    fn test_connect_antigravity_workspace_plugin_and_git_exclude() {
        let workspace = create_temp_workspace();
        fs::create_dir_all(workspace.join(".git")).unwrap();
        let config = sample_config();

        let workspace_text = workspace.to_str().unwrap();
        let first_output = run_connect(&config, "antigravity", false, Some(workspace_text), None).unwrap();
        assert!(first_output.contains("CONNECTED antigravity"));

        let plugin_directory = workspace.join(".agents").join("plugins").join("legion");
        assert!(plugin_directory.join("plugin.json").is_file());
        assert!(plugin_directory.join("mcp_config.json").is_file());
        assert!(plugin_directory.join("rules").join("AGENTS.md").is_file());

        let mcp_json: Value =
            serde_json::from_str(&fs::read_to_string(plugin_directory.join("mcp_config.json")).unwrap())
                .unwrap();
        assert_eq!(mcp_json["mcpServers"]["legion"]["command"], "vexillum");
        assert_eq!(
            mcp_json["mcpServers"]["legion"]["env"]["LEGION_SERVER_HOST"],
            "https://legion.example.com"
        );
        assert_eq!(
            mcp_json["mcpServers"]["legion"]["env"]["LEGION_AGENT_TOKEN"],
            "0123456789abcdef0123456789abcdef"
        );

        let rules_text =
            fs::read_to_string(plugin_directory.join("rules").join("AGENTS.md")).unwrap();
        assert!(rules_text.contains("vexillum --server-host https://legion.example.com --agent-token 0123456789abcdef0123456789abcdef wait"));

        // Re-running must be idempotent for both .git/info/exclude and AGENTS.md.
        run_connect(&config, "agy", false, Some(workspace_text), None).unwrap();
        let exclude_text =
            fs::read_to_string(workspace.join(".git").join("info").join("exclude")).unwrap();
        let exclude_matches = exclude_text
            .lines()
            .filter(|line| line.trim() == ".agents/plugins/legion/")
            .count();
        assert_eq!(exclude_matches, 1);

        let rules_after =
            fs::read_to_string(plugin_directory.join("rules").join("AGENTS.md")).unwrap();
        assert_eq!(rules_after.matches(LEGION_MD_START).count(), 1);

        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn test_connect_gemini_merges_existing_settings() {
        let workspace = create_temp_workspace();
        let gemini_directory = workspace.join(".gemini");
        fs::create_dir_all(&gemini_directory).unwrap();
        fs::write(
            gemini_directory.join("settings.json"),
            r#"{"theme":"dark","mcpServers":{"other":{"command":"echo"}}}"#,
        )
        .unwrap();

        let config = sample_config();
        let workspace_text = workspace.to_str().unwrap();
        run_connect(&config, "gemini", false, Some(workspace_text), None).unwrap();

        let settings: Value =
            serde_json::from_str(&fs::read_to_string(gemini_directory.join("settings.json")).unwrap())
                .unwrap();
        assert_eq!(settings["theme"], "dark");
        assert_eq!(settings["mcpServers"]["other"]["command"], "echo");
        assert_eq!(settings["mcpServers"]["legion"]["command"], "vexillum");
        assert!(gemini_directory.join("GEMINI.md").is_file());

        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn test_connect_cursor_and_codex_managed_blocks() {
        let workspace = create_temp_workspace();
        fs::create_dir_all(workspace.join(".git")).unwrap();
        let codex_directory = workspace.join(".codex");
        fs::create_dir_all(&codex_directory).unwrap();
        fs::write(
            codex_directory.join("config.toml"),
            "model = \"gpt-5\"\n",
        )
        .unwrap();

        let config = sample_config();
        let workspace_text = workspace.to_str().unwrap();

        run_connect(&config, "cursor", false, Some(workspace_text), None).unwrap();
        assert!(workspace.join(".cursor").join("mcp.json").is_file());
        let cursor_rule =
            fs::read_to_string(workspace.join(".cursor").join("rules").join("legion.mdc")).unwrap();
        assert!(cursor_rule.contains("alwaysApply: true"));

        run_connect(&config, "codex", false, Some(workspace_text), None).unwrap();
        run_connect(&config, "codex", false, Some(workspace_text), None).unwrap();
        let codex_toml = fs::read_to_string(codex_directory.join("config.toml")).unwrap();
        assert!(codex_toml.contains("model = \"gpt-5\""));
        assert_eq!(codex_toml.matches(LEGION_TOML_START).count(), 1);
        assert!(codex_toml.contains("[mcp_servers.legion]"));
        assert!(codex_toml.contains("LEGION_AGENT_TOKEN = \"0123456789abcdef0123456789abcdef\""));
        assert!(codex_directory.join("AGENTS.md").is_file());

        let exclude_text =
            fs::read_to_string(workspace.join(".git").join("info").join("exclude")).unwrap();
        assert!(exclude_text.contains(".cursor/mcp.json"));
        assert!(exclude_text.contains(".codex/config.toml"));

        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn test_connect_claude_profile_creates_legion_mcp_json_and_git_exclude() {
        let workspace = create_temp_workspace();
        fs::create_dir_all(workspace.join(".git")).unwrap();
        let config = sample_config();
        let workspace_text = workspace.to_str().unwrap();

        let output = run_connect(
            &config,
            "claude",
            false,
            Some(workspace_text),
            Some("frontend"),
        )
        .unwrap();
        assert!(output.contains(".legion/frontend.mcp.json"));
        assert!(output.contains("--mcp-config .legion/frontend.mcp.json"));

        let profile_path = workspace.join(".legion").join("frontend.mcp.json");
        assert!(profile_path.is_file());
        let profile_json: Value =
            serde_json::from_str(&fs::read_to_string(&profile_path).unwrap()).unwrap();
        assert_eq!(
            profile_json["mcpServers"]["legion"]["env"]["LEGION_AGENT_TOKEN"],
            "0123456789abcdef0123456789abcdef"
        );

        let exclude_text =
            fs::read_to_string(workspace.join(".git").join("info").join("exclude")).unwrap();
        assert!(exclude_text.lines().any(|line| line.trim() == ".legion/"));

        let err = run_connect(&config, "claude", true, Some(workspace_text), Some("frontend"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("cannot be combined with --global"));

        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn test_connect_multi_profile_coexistence_and_load_profile_config() {
        let workspace = create_temp_workspace();
        fs::create_dir_all(workspace.join(".git")).unwrap();
        let workspace_text = workspace.to_str().unwrap();

        let planner_config = ClientConfig {
            host: "https://legion.example.com/".to_string(),
            token: "planner_token_111".to_string(),
        };
        let coder_config = ClientConfig {
            host: "https://legion.example.com/".to_string(),
            token: "coder_token_222".to_string(),
        };

        run_connect(&planner_config, "gemini", false, Some(workspace_text), Some("planner")).unwrap();
        run_connect(&coder_config, "gemini", false, Some(workspace_text), Some("coder")).unwrap();

        let settings: Value = serde_json::from_str(
            &fs::read_to_string(workspace.join(".gemini").join("settings.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(
            settings["mcpServers"]["legion_planner"]["env"]["LEGION_AGENT_TOKEN"],
            "planner_token_111"
        );
        assert_eq!(
            settings["mcpServers"]["legion_coder"]["env"]["LEGION_AGENT_TOKEN"],
            "coder_token_222"
        );

        let gemini_md = fs::read_to_string(workspace.join(".gemini").join("GEMINI.md")).unwrap();
        assert_eq!(gemini_md.matches("<!-- legion:planner:start -->").count(), 1);
        assert_eq!(gemini_md.matches("<!-- legion:coder:start -->").count(), 1);

        run_connect(&planner_config, "codex", false, Some(workspace_text), Some("planner")).unwrap();
        run_connect(&coder_config, "codex", false, Some(workspace_text), Some("coder")).unwrap();
        let codex_toml = fs::read_to_string(workspace.join(".codex").join("config.toml")).unwrap();
        assert!(codex_toml.contains("[mcp_servers.legion_planner]"));
        assert!(codex_toml.contains("[mcp_servers.legion_coder]"));

        let loaded_planner = load_profile_config(&workspace, "planner").unwrap();
        assert_eq!(loaded_planner.token, "planner_token_111");
        assert_eq!(loaded_planner.host, "https://legion.example.com");

        let loaded_coder = load_profile_config(&workspace, "coder").unwrap();
        assert_eq!(loaded_coder.token, "coder_token_222");

        assert!(sanitize_profile_name("../bad").is_err());

        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn test_sanitize_profile_name_supports_korean_slug() {
        assert_eq!(
            sanitize_profile_name("샘플-개발-윈도우").unwrap(),
            "샘플-개발-윈도우"
        );
        assert_eq!(
            sanitize_profile_name("샘플_에이전트-1").unwrap(),
            "샘플_에이전트-1"
        );
        assert!(sanitize_profile_name("샘플 개발").is_err());
        assert!(sanitize_profile_name("..").is_err());
    }

    #[test]
    fn test_connect_auto_isolates_second_agent_without_profile_flag() {
        let workspace = create_temp_workspace();
        fs::create_dir_all(workspace.join(".git")).unwrap();
        let workspace_text = workspace.to_str().unwrap();

        let token_a = "aaaa1111aaaa1111aaaa1111aaaa1111";
        let token_b = "bbbb2222bbbb2222bbbb2222bbbb2222";
        let config_a = ClientConfig {
            host: "https://legion.example.com".to_string(),
            token: token_a.to_string(),
        };
        let config_b = ClientConfig {
            host: "https://legion.example.com".to_string(),
            token: token_b.to_string(),
        };

        // First agent connects without --profile -> uses default "legion" key and writes full-token profile file.
        run_connect(&config_a, "gemini", false, Some(workspace_text), None).unwrap();
        assert!(workspace.join(".legion").join(format!("{}.mcp.json", token_a)).is_file());

        // Re-running same agent without --profile stays idempotent under "legion".
        run_connect(&config_a, "gemini", false, Some(workspace_text), None).unwrap();
        let settings_after_first: Value = serde_json::from_str(
            &fs::read_to_string(workspace.join(".gemini").join("settings.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(
            settings_after_first["mcpServers"]["legion"]["env"]["LEGION_AGENT_TOKEN"],
            token_a
        );
        assert!(settings_after_first["mcpServers"]
            .get(format!("legion_{}", token_a))
            .is_none());

        // Second distinct agent connects in the same folder without --profile -> auto-isolates using full token.
        run_connect(&config_b, "gemini", false, Some(workspace_text), None).unwrap();
        assert!(workspace.join(".legion").join(format!("{}.mcp.json", token_b)).is_file());
        let settings_after_second: Value = serde_json::from_str(
            &fs::read_to_string(workspace.join(".gemini").join("settings.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(
            settings_after_second["mcpServers"]["legion"]["env"]["LEGION_AGENT_TOKEN"],
            token_a
        );
        assert_eq!(
            settings_after_second["mcpServers"][format!("legion_{}", token_b)]["env"]
                ["LEGION_AGENT_TOKEN"],
            token_b
        );

        // Second distinct agent connecting Claude without --profile auto-isolates to .legion/<full_token>.mcp.json.
        let claude_output =
            run_connect(&config_b, "claude", false, Some(workspace_text), None).unwrap();
        assert!(claude_output.contains(&format!("--mcp-config .legion/{}.mcp.json", token_b)));

        let _ = fs::remove_dir_all(&workspace);
    }

    #[test]
    fn test_ensure_workspace_profile_backfills_missing_profile() {
        let workspace = create_temp_workspace();
        fs::create_dir_all(workspace.join(".git")).unwrap();
        let config = sample_config();

        let created_path = ensure_workspace_profile_if_missing(&workspace, &config)
            .unwrap()
            .expect("missing profile should be created in git workspace");
        assert!(created_path.is_file());
        assert_eq!(
            created_path.file_name().and_then(|name| name.to_str()),
            Some("0123456789abcdef0123456789abcdef.mcp.json")
        );

        let exclude_text =
            fs::read_to_string(workspace.join(".git").join("info").join("exclude")).unwrap();
        assert!(exclude_text.lines().any(|line| line.trim() == ".legion/"));

        // Second call is a no-op because the profile already exists.
        assert!(ensure_workspace_profile_if_missing(&workspace, &config)
            .unwrap()
            .is_none());

        // Plain directory without workspace markers must not get a .legion/ folder.
        let plain_dir = create_temp_workspace();
        assert!(ensure_workspace_profile_if_missing(&plain_dir, &config)
            .unwrap()
            .is_none());
        assert!(!plain_dir.join(".legion").exists());

        let _ = fs::remove_dir_all(&workspace);
        let _ = fs::remove_dir_all(&plain_dir);
    }
}
