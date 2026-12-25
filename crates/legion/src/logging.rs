use chrono::Local;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::panic;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, Once, OnceLock};

pub const MAX_LOG_FILE_BYTES: u64 = 5 * 1024 * 1024;
pub const MAX_ROTATED_FILES: usize = 5;

static SERVER_LOGGER: OnceLock<Mutex<FileLogger>> = OnceLock::new();
static PANIC_HOOK_ONCE: Once = Once::new();

#[derive(Debug, Clone)]
pub struct FileLogger {
    log_path: PathBuf,
    max_bytes: u64,
    max_rotated_files: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogFileSummary {
    pub path: PathBuf,
    pub exists: bool,
    pub size_bytes: u64,
    pub error_count: usize,
    pub warn_count: usize,
    pub last_error_line: Option<String>,
}

impl FileLogger {
    pub fn new(log_path: PathBuf, max_bytes: u64, max_rotated_files: usize) -> Self {
        Self {
            log_path,
            max_bytes: max_bytes.max(1024),
            max_rotated_files,
        }
    }

    pub fn path(&self) -> &Path {
        &self.log_path
    }

    pub fn write_line(&self, level: &str, category: &str, message: &str) {
        let Some(parent_directory) = self.log_path.parent() else {
            return;
        };
        if fs::create_dir_all(parent_directory).is_err() {
            return;
        }
        self.rotate_if_needed();

        let timestamp = Local::now().format("%Y-%m-%d %H:%M:%S%.3f %:z");
        let safe_message = redact_secrets(message);
        let formatted_line = format!(
            "[{}] [{}] [{}] {}\n",
            timestamp,
            level.trim(),
            category.trim(),
            safe_message
        );
        if let Ok(mut file) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log_path)
        {
            let _ = file.write_all(formatted_line.as_bytes());
        }
    }

    fn rotate_if_needed(&self) {
        if self.max_rotated_files == 0 {
            return;
        }
        let Ok(metadata) = fs::metadata(&self.log_path) else {
            return;
        };
        if metadata.len() < self.max_bytes {
            return;
        }

        let oldest_path = rotated_log_path(&self.log_path, self.max_rotated_files);
        let _ = fs::remove_file(&oldest_path);

        let mut index = self.max_rotated_files;
        while index > 1 {
            let source_path = rotated_log_path(&self.log_path, index - 1);
            let destination_path = rotated_log_path(&self.log_path, index);
            if source_path.exists() {
                let _ = fs::rename(&source_path, &destination_path);
            }
            index -= 1;
        }

        let first_archive = rotated_log_path(&self.log_path, 1);
        let _ = fs::rename(&self.log_path, &first_archive);
    }
}

fn rotated_log_path(base_path: &Path, suffix_number: usize) -> PathBuf {
    PathBuf::from(format!("{}.{}", base_path.display(), suffix_number))
}

pub fn server_log_path(data_dir: &str) -> PathBuf {
    Path::new(data_dir).join("logs").join("legion.log")
}

pub fn init_server_logging(data_dir: &str) -> PathBuf {
    let target_path = server_log_path(data_dir);
    let _ = SERVER_LOGGER.get_or_init(|| {
        Mutex::new(FileLogger::new(
            target_path.clone(),
            MAX_LOG_FILE_BYTES,
            MAX_ROTATED_FILES,
        ))
    });

    PANIC_HOOK_ONCE.call_once(|| {
        let previous_hook = panic::take_hook();
        panic::set_hook(Box::new(move |panic_info| {
            let thread_binding = std::thread::current();
            let thread_name = thread_binding.name().unwrap_or("unnamed");
            let location = panic_info
                .location()
                .map(|loc| format!("{}:{}:{}", loc.file(), loc.line(), loc.column()))
                .unwrap_or_else(|| "unknown".to_string());
            let payload_text = if let Some(text) = panic_info.payload().downcast_ref::<&str>() {
                (*text).to_string()
            }
            else if let Some(text) = panic_info.payload().downcast_ref::<String>() {
                text.clone()
            }
            else {
                "non-string panic payload".to_string()
            };
            log_fatal(
                "panic",
                &format!(
                    "thread={} location={} message={}",
                    thread_name, location, payload_text
                ),
            );
            previous_hook(panic_info);
        }));
    });

    if let Some(logger_mutex) = SERVER_LOGGER.get() {
        if let Ok(logger) = logger_mutex.lock() {
            return logger.path().to_path_buf();
        }
    }
    target_path
}

fn write_global_log(level: &str, category: &str, message: &str) {
    let Some(logger_mutex) = SERVER_LOGGER.get() else {
        return;
    };
    if let Ok(logger) = logger_mutex.lock() {
        logger.write_line(level, category, message);
    }
}

pub fn log_info(category: &str, message: &str) {
    write_global_log("INFO", category, message);
}

pub fn log_warn(category: &str, message: &str) {
    write_global_log("WARN", category, message);
}

pub fn log_error(category: &str, message: &str) {
    write_global_log("ERROR", category, message);
}

pub fn log_fatal(category: &str, message: &str) {
    write_global_log("FATAL", category, message);
}

fn is_sensitive_key(key: &str) -> bool {
    let lower = key.trim().to_ascii_lowercase();
    lower.contains("token")
        || lower.contains("password")
        || lower.contains("passwd")
        || lower.contains("secret")
        || lower.contains("key")
        || lower.contains("auth")
}

pub fn sanitize_uri(raw_uri: &str) -> String {
    let single_line = raw_uri.replace('\r', "").replace('\n', "");
    let Some((base_path, query_string)) = single_line.split_once('?') else {
        return single_line;
    };
    let mut sanitized_pairs = Vec::new();
    for pair in query_string.split('&') {
        if let Some((key, _value)) = pair.split_once('=') {
            if is_sensitive_key(key) {
                sanitized_pairs.push(format!("{}=<redacted>", key));
            }
            else {
                sanitized_pairs.push(pair.to_string());
            }
        }
        else {
            sanitized_pairs.push(pair.to_string());
        }
    }
    format!("{}?{}", base_path, sanitized_pairs.join("&"))
}

pub fn redact_secrets(raw_message: &str) -> String {
    let single_line = raw_message.replace('\r', " ").replace('\n', " ");
    let mut sanitized_tokens = Vec::new();
    let mut mask_next_bearer_token = false;

    for token in single_line.split(' ') {
        if mask_next_bearer_token {
            mask_next_bearer_token = false;
            sanitized_tokens.push("<redacted>".to_string());
            continue;
        }
        if token.eq_ignore_ascii_case("bearer") {
            mask_next_bearer_token = true;
            sanitized_tokens.push(token.to_string());
            continue;
        }
        if token.contains('?') || (token.contains('&') && token.contains('=')) {
            sanitized_tokens.push(sanitize_uri(token));
            continue;
        }
        if let Some((key, _value)) = token.split_once('=') {
            if is_sensitive_key(key) {
                sanitized_tokens.push(format!("{}=<redacted>", key));
                continue;
            }
        }
        sanitized_tokens.push(token.to_string());
    }

    sanitized_tokens.join(" ")
}

pub fn summarize_log_file_at(log_path: &Path) -> LogFileSummary {
    let Ok(metadata) = fs::metadata(log_path) else {
        return LogFileSummary {
            path: log_path.to_path_buf(),
            exists: false,
            size_bytes: 0,
            error_count: 0,
            warn_count: 0,
            last_error_line: None,
        };
    };

    let mut error_count = 0usize;
    let mut warn_count = 0usize;
    let mut last_error_line: Option<String> = None;

    if let Ok(contents) = fs::read_to_string(log_path) {
        for line in contents.lines() {
            if line.contains("] [ERROR] ") || line.contains("] [FATAL] ") {
                error_count += 1;
                last_error_line = Some(line.to_string());
            }
            else if line.contains("] [WARN] ") {
                warn_count += 1;
            }
        }
    }

    LogFileSummary {
        path: log_path.to_path_buf(),
        exists: true,
        size_bytes: metadata.len(),
        error_count,
        warn_count,
        last_error_line,
    }
}

pub fn summarize_log_file(data_dir: &str) -> LogFileSummary {
    let path = server_log_path(data_dir);
    summarize_log_file_at(&path)
}

pub fn read_recent_log_lines_at(
    log_path: &Path,
    max_lines: usize,
    level_filter: Option<&str>,
) -> (u64, Vec<String>) {
    let clamped_lines = max_lines.clamp(1, 500);
    let Ok(mut file) = File::open(log_path) else {
        return (0, Vec::new());
    };
    let file_size = match file.metadata() {
        Ok(metadata) => metadata.len(),
        Err(_) => return (0, Vec::new()),
    };
    const TAIL_READ_BYTES: u64 = 262_144;
    let seek_offset = file_size.saturating_sub(TAIL_READ_BYTES);
    if file.seek(SeekFrom::Start(seek_offset)).is_err() {
        return (file_size, Vec::new());
    }
    let mut buffer = Vec::new();
    if file.read_to_end(&mut buffer).is_err() {
        return (file_size, Vec::new());
    }
    let lossy_text = String::from_utf8_lossy(&buffer);
    let mut raw_lines: Vec<&str> = lossy_text.lines().collect();
    if seek_offset > 0 && !raw_lines.is_empty() {
        raw_lines.remove(0);
    }

    let normalized_filter = level_filter
        .map(str::trim)
        .map(str::to_ascii_lowercase)
        .unwrap_or_else(|| "all".to_string());
    let mut matched: Vec<String> = Vec::new();
    for line in raw_lines {
        let keep = match normalized_filter.as_str() {
            "error" => line.contains("] [ERROR] ") || line.contains("] [FATAL] "),
            "warn" => line.contains("] [WARN] "),
            "slow" => line.contains("] [slow] "),
            _ => true,
        };
        if keep {
            matched.push(line.to_string());
        }
    }
    if matched.len() > clamped_lines {
        let drop_count = matched.len() - clamped_lines;
        matched.drain(0..drop_count);
    }
    (file_size, matched)
}

pub fn read_recent_log_lines(
    data_dir: &str,
    max_lines: usize,
    level_filter: Option<&str>,
) -> (PathBuf, u64, Vec<String>) {
    let path = server_log_path(data_dir);
    let (file_size, lines) = read_recent_log_lines_at(&path, max_lines, level_filter);
    (path, file_size, lines)
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    #[test]
    fn test_sanitize_uri_and_redact_secrets() {
        let uri = "/mcp?token=abc123def&channel=dev&secret=topsecret";
        assert_eq!(
            sanitize_uri(uri),
            "/mcp?token=<redacted>&channel=dev&secret=<redacted>"
        );

        let message = "Bearer supersecrettoken webhook https://hooks.example.com/notify?token=xyz password=pass123\nnextline";
        assert_eq!(
            redact_secrets(message),
            "Bearer <redacted> webhook https://hooks.example.com/notify?token=<redacted> password=<redacted> nextline"
        );
    }

    #[test]
    fn test_file_logger_rotation_and_summary() {
        let suffix = Uuid::new_v4().to_string();
        let temp_dir = std::env::temp_dir().join(format!("legion_log_test_{}", suffix));
        let log_path = temp_dir.join("logs").join("legion.log");
        let logger = FileLogger::new(log_path.clone(), 1024, 3);

        for index in 0..30 {
            let level = if index % 10 == 0 {
                "ERROR"
            }
            else if index % 5 == 0 {
                "WARN"
            }
            else {
                "INFO"
            };
            let padded_payload = format!(
                "event_{:02} {}",
                index,
                "x".repeat(80)
            );
            logger.write_line(level, "test", &padded_payload);
        }

        assert!(log_path.exists());
        assert!(rotated_log_path(&log_path, 1).exists());
        assert!(!rotated_log_path(&log_path, 4).exists());

        let summary = summarize_log_file_at(&log_path);
        assert!(summary.exists);
        assert!(summary.size_bytes > 0);
        if summary.error_count > 0 {
            assert!(summary.last_error_line.is_some());
        }

        let _ = fs::remove_dir_all(&temp_dir);
    }

    #[test]
    fn test_read_recent_log_lines_filters_levels() {
        let suffix = Uuid::new_v4().to_string();
        let temp_dir = std::env::temp_dir().join(format!("legion_log_tail_test_{}", suffix));
        let log_path = temp_dir.join("legion.log");
        let logger = FileLogger::new(log_path.clone(), 1024 * 1024, 2);

        logger.write_line("INFO", "startup", "server booted");
        logger.write_line("WARN", "slow", "GET /api/user/overview status=200 duration_ms=900");
        logger.write_line("ERROR", "http", "GET /api/fail status=500");
        logger.write_line("FATAL", "panic", "boom");

        let (size_bytes, all_lines) = read_recent_log_lines_at(&log_path, 50, Some("all"));
        assert!(size_bytes > 0);
        assert_eq!(all_lines.len(), 4);

        let (_, error_lines) = read_recent_log_lines_at(&log_path, 50, Some("error"));
        assert_eq!(error_lines.len(), 2);

        let (_, slow_lines) = read_recent_log_lines_at(&log_path, 50, Some("slow"));
        assert_eq!(slow_lines.len(), 1);
        assert!(slow_lines[0].contains("/api/user/overview"));

        let (_, limited_lines) = read_recent_log_lines_at(&log_path, 2, None);
        assert_eq!(limited_lines.len(), 2);

        let _ = fs::remove_dir_all(&temp_dir);
    }
}
