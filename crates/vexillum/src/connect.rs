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

fn build_wake_rule_markdown(client_config: &ClientConfig) -> String {
    let normalized_host = client_config.host.trim().trim_end_matches('/');
    let trimmed_token = client_config.token.trim();
    let executable = resolve_vexillum_executable();
    format!(
        "## Legion Workspace Integration\n\
        - Available MCP tools: `send(to, msg, files?)`, `read(channel?, history?, from?, since?, until?, query?, limit?, before?)`, `channel()`, `file(id, save_to?)`.\n\
        - When a message contains `[file:<id>:<name>]`, call MCP `file(id)` only if addressed to you or explicitly requested.\n\
        - Zero-token real-time wake loop: run `{} --server-host {} --agent-token {} wait` in a background shell command without polling inside the LLM.\n\
        - When the background `wait` command exits with `WAKE ...`, immediately call `read()`, handle the task or reply via `send()`, and launch `{} wait` in the background again before going idle.",
        executable, normalized_host, trimmed_token, executable
    )
}

fn toml_escape_basic(input: &str) -> String {
    input
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
}

fn build_codex_toml_block(client_config: &ClientConfig) -> String {
    let normalized_host = toml_escape_basic(client_config.host.trim().trim_end_matches('/'));
    let trimmed_token = toml_escape_basic(client_config.token.trim());
    let executable = toml_escape_basic(&resolve_vexillum_executable());
    format!(
        "[mcp_servers.legion]\n\
        command = \"{}\"\n\
        args = [\"mcp\"]\n\
        \n\
        [mcp_servers.legion.env]\n\
        LEGION_SERVER_HOST = \"{}\"\n\
        LEGION_AGENT_TOKEN = \"{}\"",
        executable, normalized_host, trimmed_token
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
) -> Result<String, Box<dyn std::error::Error>> {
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
) -> Result<String, Box<dyn std::error::Error>> {
    let server_entry = build_stdio_mcp_entry(client_config);
    let wake_rule = build_wake_rule_markdown(client_config);

    if global_scope {
        let home_directory = resolve_home_directory()?;
        let config_directory = home_directory.join(".gemini").join("config");
        let mcp_path = config_directory.join("mcp_config.json");
        let rule_path = config_directory.join("rules").join("legion-wake.md");

        merge_mcp_server_json(&mcp_path, "legion", server_entry)?;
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
        .join("legion");
    fs::create_dir_all(&plugin_directory)?;

    let plugin_manifest_path = plugin_directory.join("plugin.json");
    let manifest_json = serde_json::to_string_pretty(&json!({ "name": "legion" }))?;
    fs::write(&plugin_manifest_path, format!("{}\n", manifest_json))?;

    let mcp_path = plugin_directory.join("mcp_config.json");
    merge_mcp_server_json(&mcp_path, "legion", server_entry)?;

    let rule_path = plugin_directory.join("rules").join("AGENTS.md");
    upsert_managed_block(&rule_path, LEGION_MD_START, LEGION_MD_END, &wake_rule)?;

    ensure_git_info_exclude(workspace_directory, &[".agents/plugins/legion/"])?;

    Ok(format!(
        "CONNECTED antigravity (workspace plugin)\n- Manifest: {}\n- MCP: {}\n- Rule: {}",
        plugin_manifest_path.display(),
        mcp_path.display(),
        rule_path.display()
    ))
}

fn connect_gemini(
    client_config: &ClientConfig,
    global_scope: bool,
    workspace_directory: &Path,
) -> Result<String, Box<dyn std::error::Error>> {
    let base_directory = if global_scope {
        resolve_home_directory()?
    }
    else {
        workspace_directory.to_path_buf()
    };

    let gemini_directory = base_directory.join(".gemini");
    let settings_path = gemini_directory.join("settings.json");
    let rule_path = gemini_directory.join("GEMINI.md");

    merge_mcp_server_json(&settings_path, "legion", build_stdio_mcp_entry(client_config))?;
    upsert_managed_block(
        &rule_path,
        LEGION_MD_START,
        LEGION_MD_END,
        &build_wake_rule_markdown(client_config),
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
) -> Result<String, Box<dyn std::error::Error>> {
    let base_directory = if global_scope {
        resolve_home_directory()?
    }
    else {
        workspace_directory.to_path_buf()
    };

    let cursor_directory = base_directory.join(".cursor");
    let mcp_path = cursor_directory.join("mcp.json");
    merge_mcp_server_json(&mcp_path, "legion", build_stdio_mcp_entry(client_config))?;

    if global_scope {
        return Ok(format!(
            "CONNECTED cursor (global)\n- MCP: {}",
            mcp_path.display()
        ));
    }

    let rule_path = cursor_directory.join("rules").join("legion.mdc");
    let rule_body = format!(
        "---\ndescription: Legion AI messenger protocol and zero-token background wait loop\nalwaysApply: true\n---\n\n{}",
        build_wake_rule_markdown(client_config)
    );
    if let Some(rules_directory) = rule_path.parent() {
        fs::create_dir_all(rules_directory)?;
    }
    fs::write(&rule_path, format!("{}\n", rule_body.trim_end()))?;

    ensure_git_info_exclude(
        workspace_directory,
        &[".cursor/mcp.json", ".cursor/rules/legion.mdc"],
    )?;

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
) -> Result<String, Box<dyn std::error::Error>> {
    let base_directory = if global_scope {
        resolve_home_directory()?
    }
    else {
        workspace_directory.to_path_buf()
    };

    let codex_directory = base_directory.join(".codex");
    let config_path = codex_directory.join("config.toml");
    let instructions_path = codex_directory.join("AGENTS.md");

    upsert_managed_block(
        &config_path,
        LEGION_TOML_START,
        LEGION_TOML_END,
        &build_codex_toml_block(client_config),
    )?;
    upsert_managed_block(
        &instructions_path,
        LEGION_MD_START,
        LEGION_MD_END,
        &build_wake_rule_markdown(client_config),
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

pub fn run_connect(
    client_config: &ClientConfig,
    provider: &str,
    global_scope: bool,
    target_directory: Option<&str>,
) -> Result<String, Box<dyn std::error::Error>> {
    if client_config.token.trim().is_empty() {
        return Err("--agent-token or LEGION_AGENT_TOKEN is required for connect".into());
    }

    let workspace_directory = match target_directory
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        Some(custom_path) => PathBuf::from(custom_path),
        None => std::env::current_dir()?,
    };

    let normalized_provider = provider.trim().to_lowercase();
    match normalized_provider.as_str() {
        "claude" | "claude-code" => {
            connect_claude(client_config, global_scope, &workspace_directory)
        }
        "antigravity" | "agy" => {
            connect_antigravity(client_config, global_scope, &workspace_directory)
        }
        "gemini" | "gemini-cli" => {
            connect_gemini(client_config, global_scope, &workspace_directory)
        }
        "cursor" => {
            connect_cursor(client_config, global_scope, &workspace_directory)
        }
        "codex" => {
            connect_codex(client_config, global_scope, &workspace_directory)
        }
        _ => Err(format!(
            "unsupported provider '{}' (supported: claude, antigravity, gemini, cursor, codex)",
            provider
        )
        .into()),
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
            host: "https://legion.vanillapunch.com/".to_string(),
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
        let first_output = run_connect(&config, "antigravity", false, Some(workspace_text)).unwrap();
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
            "https://legion.vanillapunch.com"
        );
        assert_eq!(
            mcp_json["mcpServers"]["legion"]["env"]["LEGION_AGENT_TOKEN"],
            "0123456789abcdef0123456789abcdef"
        );

        let rules_text =
            fs::read_to_string(plugin_directory.join("rules").join("AGENTS.md")).unwrap();
        assert!(rules_text.contains("vexillum --server-host https://legion.vanillapunch.com --agent-token 0123456789abcdef0123456789abcdef wait"));

        // Re-running must be idempotent for both .git/info/exclude and AGENTS.md.
        run_connect(&config, "agy", false, Some(workspace_text)).unwrap();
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
        run_connect(&config, "gemini", false, Some(workspace_text)).unwrap();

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

        run_connect(&config, "cursor", false, Some(workspace_text)).unwrap();
        assert!(workspace.join(".cursor").join("mcp.json").is_file());
        let cursor_rule =
            fs::read_to_string(workspace.join(".cursor").join("rules").join("legion.mdc")).unwrap();
        assert!(cursor_rule.contains("alwaysApply: true"));

        run_connect(&config, "codex", false, Some(workspace_text)).unwrap();
        run_connect(&config, "codex", false, Some(workspace_text)).unwrap();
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
}
