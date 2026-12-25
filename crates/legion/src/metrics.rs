use chrono::Local;
use serde::Serialize;
use std::collections::VecDeque;
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

const SLOW_REQUEST_THRESHOLD_MS: u64 = 300;
const MAX_SLOW_REQUEST_ENTRIES: usize = 20;
const MAX_LATENCY_SAMPLES: usize = 120;
const STORAGE_CACHE_TTL_SECS: u64 = 10;

#[derive(Debug, Clone, Serialize)]
pub struct SlowRequestEntry {
    pub timestamp: String,
    pub method: String,
    pub path: String,
    pub status: u16,
    pub duration_ms: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ProcessMetricsSnapshot {
    pub pid: u32,
    pub uptime_seconds: u64,
    pub started_at: String,
    pub cpu_percent: f64,
    pub rss_bytes: u64,
    pub open_fds: Option<u64>,
    pub max_fds: Option<u64>,
}

#[derive(Debug, Clone)]
struct StorageDiskCache {
    captured_at: Instant,
    db_bytes: u64,
    files_bytes: u64,
    files_disk_count: usize,
    logs_bytes: u64,
    logs_file_count: usize,
    other_bytes: u64,
}

pub struct ServerMetrics {
    started_at: Instant,
    started_at_iso: String,
    active_sse_clients: AtomicUsize,
    total_requests: AtomicU64,
    error_5xx_count: AtomicU64,
    slow_request_count: AtomicU64,
    recent_slow_requests: Mutex<VecDeque<SlowRequestEntry>>,
    recent_latencies_ms: Mutex<VecDeque<u64>>,
    cpu_sample: Mutex<Option<(Instant, f64)>>,
    storage_cache: Mutex<Option<StorageDiskCache>>,
}

pub struct SseConnectionGuard {
    metrics: Arc<ServerMetrics>,
}

impl Drop for SseConnectionGuard {
    fn drop(&mut self) {
        self.metrics
            .active_sse_clients
            .fetch_sub(1, Ordering::Relaxed);
    }
}

fn lock_metrics_mutex<'a, T>(mutex: &'a Mutex<T>, label: &str) -> MutexGuard<'a, T> {
    match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => {
            eprintln!("[legion] WARNING: recovered poisoned mutex ({})", label);
            poisoned.into_inner()
        }
    }
}

impl ServerMetrics {
    pub fn new() -> Self {
        Self {
            started_at: Instant::now(),
            started_at_iso: Local::now().to_rfc3339(),
            active_sse_clients: AtomicUsize::new(0),
            total_requests: AtomicU64::new(0),
            error_5xx_count: AtomicU64::new(0),
            slow_request_count: AtomicU64::new(0),
            recent_slow_requests: Mutex::new(VecDeque::new()),
            recent_latencies_ms: Mutex::new(VecDeque::new()),
            cpu_sample: Mutex::new(None),
            storage_cache: Mutex::new(None),
        }
    }

    pub fn track_sse_connection(self: &Arc<Self>) -> SseConnectionGuard {
        self.active_sse_clients.fetch_add(1, Ordering::Relaxed);
        SseConnectionGuard {
            metrics: self.clone(),
        }
    }

    pub fn active_sse_clients(&self) -> usize {
        self.active_sse_clients.load(Ordering::Relaxed)
    }

    pub fn record_request(
        &self,
        method: &str,
        path: &str,
        status: u16,
        duration_ms: u64,
        is_long_poll: bool,
    ) {
        self.total_requests.fetch_add(1, Ordering::Relaxed);
        if status >= 500 {
            self.error_5xx_count.fetch_add(1, Ordering::Relaxed);
        }
        if is_long_poll {
            return;
        }
        {
            let mut latencies = lock_metrics_mutex(&self.recent_latencies_ms, "metrics.latencies");
            if latencies.len() >= MAX_LATENCY_SAMPLES {
                latencies.pop_front();
            }
            latencies.push_back(duration_ms);
        }
        if duration_ms >= SLOW_REQUEST_THRESHOLD_MS {
            self.slow_request_count.fetch_add(1, Ordering::Relaxed);
            let mut slow_entries =
                lock_metrics_mutex(&self.recent_slow_requests, "metrics.slow_requests");
            if slow_entries.len() >= MAX_SLOW_REQUEST_ENTRIES {
                slow_entries.pop_front();
            }
            slow_entries.push_back(SlowRequestEntry {
                timestamp: Local::now().format("%Y-%m-%d %H:%M:%S").to_string(),
                method: method.to_string(),
                path: path.to_string(),
                status,
                duration_ms,
            });
        }
    }

    pub fn latency_summary(&self) -> (u64, u64, u64, u64, u64, Vec<SlowRequestEntry>) {
        let total = self.total_requests.load(Ordering::Relaxed);
        let error_5xx = self.error_5xx_count.load(Ordering::Relaxed);
        let slow_count = self.slow_request_count.load(Ordering::Relaxed);

        let samples: Vec<u64> = {
            let latencies = lock_metrics_mutex(&self.recent_latencies_ms, "metrics.latencies");
            latencies.iter().copied().collect()
        };
        let (avg_ms, p95_ms) = if samples.is_empty() {
            (0, 0)
        }
        else {
            let sum: u64 = samples.iter().copied().sum();
            let average = sum / (samples.len() as u64);
            let mut sorted = samples;
            sorted.sort_unstable();
            let percentile_index = ((sorted.len().saturating_sub(1)) * 95) / 100;
            let p95 = sorted[percentile_index];
            (average, p95)
        };

        let recent_slow: Vec<SlowRequestEntry> = {
            let slow_entries =
                lock_metrics_mutex(&self.recent_slow_requests, "metrics.slow_requests");
            slow_entries.iter().rev().cloned().collect()
        };

        (total, error_5xx, slow_count, avg_ms, p95_ms, recent_slow)
    }

    fn compute_delta_cpu_percent(&self, cumulative_cpu_seconds: f64) -> f64 {
        let now = Instant::now();
        let mut sample_guard = lock_metrics_mutex(&self.cpu_sample, "metrics.cpu_sample");
        let cpu_percent = match *sample_guard {
            Some((previous_time, previous_cpu_seconds)) => {
                let elapsed_seconds = now.duration_since(previous_time).as_secs_f64();
                let delta_cpu_seconds = cumulative_cpu_seconds - previous_cpu_seconds;
                if elapsed_seconds > 0.05 && delta_cpu_seconds >= 0.0 {
                    ((delta_cpu_seconds / elapsed_seconds) * 100.0).max(0.0)
                }
                else {
                    0.0
                }
            }
            None => 0.0,
        };
        *sample_guard = Some((now, cumulative_cpu_seconds));
        (cpu_percent * 10.0).round() / 10.0
    }

    pub fn collect_process_metrics(&self) -> ProcessMetricsSnapshot {
        let pid = std::process::id();
        let uptime_seconds = self.started_at.elapsed().as_secs();
        let (cpu_percent, rss_bytes, open_fds, max_fds) = self.read_platform_process_metrics(pid);
        ProcessMetricsSnapshot {
            pid,
            uptime_seconds,
            started_at: self.started_at_iso.clone(),
            cpu_percent,
            rss_bytes,
            open_fds,
            max_fds,
        }
    }

    #[cfg(target_os = "windows")]
    fn read_platform_process_metrics(
        &self,
        _pid: u32,
    ) -> (f64, u64, Option<u64>, Option<u64>) {
        let (cpu_seconds, rss_bytes, open_handles) = read_windows_self_metrics();
        let cpu_percent = self.compute_delta_cpu_percent(cpu_seconds);
        (cpu_percent, rss_bytes, open_handles, None)
    }

    #[cfg(target_os = "macos")]
    fn read_platform_process_metrics(
        &self,
        pid: u32,
    ) -> (f64, u64, Option<u64>, Option<u64>) {
        let mut rss_bytes: u64 = 0;
        let mut cpu_percent: f64 = 0.0;
        if let Ok(output) = std::process::Command::new("ps")
            .args(["-o", "rss=,%cpu=", "-p", &pid.to_string()])
            .output()
        {
            if output.status.success() {
                let text = String::from_utf8_lossy(&output.stdout);
                let parts: Vec<&str> = text.split_whitespace().collect();
                if let Some(rss_kib_text) = parts.first() {
                    if let Ok(rss_kib) = rss_kib_text.parse::<u64>() {
                        rss_bytes = rss_kib.saturating_mul(1024);
                    }
                }
                if let Some(cpu_text) = parts.get(1) {
                    if let Ok(parsed_cpu) = cpu_text.parse::<f64>() {
                        cpu_percent = (parsed_cpu * 10.0).round() / 10.0;
                    }
                }
            }
        }
        let open_fds = fs::read_dir("/dev/fd")
            .ok()
            .map(|entries| (entries.count() as u64).saturating_sub(1));
        let max_fds = read_unix_nofile_limit();
        (cpu_percent, rss_bytes, open_fds, max_fds)
    }

    #[cfg(target_os = "linux")]
    fn read_platform_process_metrics(
        &self,
        _pid: u32,
    ) -> (f64, u64, Option<u64>, Option<u64>) {
        let mut rss_bytes: u64 = 0;
        if let Ok(status_text) = fs::read_to_string("/proc/self/status") {
            for line in status_text.lines() {
                if let Some(rest) = line.strip_prefix("VmRSS:") {
                    if let Some(kb_text) = rest.split_whitespace().next() {
                        if let Ok(kb_value) = kb_text.parse::<u64>() {
                            rss_bytes = kb_value.saturating_mul(1024);
                        }
                    }
                    break;
                }
            }
        }

        let mut cumulative_cpu_seconds: f64 = 0.0;
        if let Ok(stat_text) = fs::read_to_string("/proc/self/stat") {
            if let Some(close_paren) = stat_text.rfind(')') {
                let after_comm = &stat_text[close_paren + 1..];
                let fields: Vec<&str> = after_comm.split_whitespace().collect();
                let user_ticks = fields
                    .get(11)
                    .and_then(|value| value.parse::<f64>().ok())
                    .unwrap_or(0.0);
                let system_ticks = fields
                    .get(12)
                    .and_then(|value| value.parse::<f64>().ok())
                    .unwrap_or(0.0);
                cumulative_cpu_seconds = (user_ticks + system_ticks) / 100.0;
            }
        }
        let cpu_percent = self.compute_delta_cpu_percent(cumulative_cpu_seconds);

        let open_fds = fs::read_dir("/proc/self/fd")
            .ok()
            .map(|entries| (entries.count() as u64).saturating_sub(1));

        let mut max_fds: Option<u64> = None;
        if let Ok(limits_text) = fs::read_to_string("/proc/self/limits") {
            for line in limits_text.lines() {
                if let Some(rest) = line.strip_prefix("Max open files") {
                    if let Some(soft_limit_text) = rest.split_whitespace().next() {
                        if let Ok(parsed_limit) = soft_limit_text.parse::<u64>() {
                            max_fds = Some(parsed_limit);
                        }
                    }
                    break;
                }
            }
        }
        (cpu_percent, rss_bytes, open_fds, max_fds)
    }

    #[cfg(not(any(target_os = "windows", target_os = "macos", target_os = "linux")))]
    fn read_platform_process_metrics(
        &self,
        _pid: u32,
    ) -> (f64, u64, Option<u64>, Option<u64>) {
        (0.0, 0, None, None)
    }

    pub fn collect_disk_storage(
        &self,
        data_dir: Option<&Path>,
    ) -> (u64, u64, usize, u64, usize, u64) {
        let Some(root_dir) = data_dir else {
            return (0, 0, 0, 0, 0, 0);
        };
        let cache_ttl = Duration::from_secs(STORAGE_CACHE_TTL_SECS);
        {
            let cache_guard = lock_metrics_mutex(&self.storage_cache, "metrics.storage_cache");
            if let Some(ref cached) = *cache_guard {
                if cached.captured_at.elapsed() < cache_ttl {
                    return (
                        cached.db_bytes,
                        cached.files_bytes,
                        cached.files_disk_count,
                        cached.logs_bytes,
                        cached.logs_file_count,
                        cached.other_bytes,
                    );
                }
            }
        }

        let mut db_bytes: u64 = 0;
        for file_name in ["legion.db", "legion.db-wal", "legion.db-shm"] {
            if let Ok(metadata) = fs::metadata(root_dir.join(file_name)) {
                if metadata.is_file() {
                    db_bytes = db_bytes.saturating_add(metadata.len());
                }
            }
        }

        let (files_bytes, files_disk_count) = sum_directory_bytes_and_files(&root_dir.join("files"));
        let (logs_bytes, logs_file_count) = sum_directory_bytes_and_files(&root_dir.join("logs"));

        let mut other_bytes: u64 = 0;
        if let Ok(entries) = fs::read_dir(root_dir) {
            for entry_result in entries.flatten() {
                let entry_name = entry_result.file_name().to_string_lossy().to_string();
                if matches!(
                    entry_name.as_str(),
                    "legion.db" | "legion.db-wal" | "legion.db-shm" | "channels" | "files" | "logs"
                ) {
                    continue;
                }
                let entry_path = entry_result.path();
                if entry_path.is_dir() {
                    let (dir_bytes, _) = sum_directory_bytes_and_files(&entry_path);
                    other_bytes = other_bytes.saturating_add(dir_bytes);
                }
                else if let Ok(metadata) = entry_result.metadata() {
                    other_bytes = other_bytes.saturating_add(metadata.len());
                }
            }
        }

        let fresh_cache = StorageDiskCache {
            captured_at: Instant::now(),
            db_bytes,
            files_bytes,
            files_disk_count,
            logs_bytes,
            logs_file_count,
            other_bytes,
        };
        let mut cache_guard = lock_metrics_mutex(&self.storage_cache, "metrics.storage_cache");
        *cache_guard = Some(fresh_cache);

        (
            db_bytes,
            files_bytes,
            files_disk_count,
            logs_bytes,
            logs_file_count,
            other_bytes,
        )
    }
}

fn sum_directory_bytes_and_files(directory_path: &Path) -> (u64, usize) {
    if !directory_path.is_dir() {
        return (0, 0);
    }
    let mut total_bytes: u64 = 0;
    let mut file_count: usize = 0;
    let mut pending_dirs = vec![directory_path.to_path_buf()];
    while let Some(current_dir) = pending_dirs.pop() {
        let Ok(entries) = fs::read_dir(&current_dir) else {
            continue;
        };
        for entry_result in entries.flatten() {
            let entry_path = entry_result.path();
            if entry_path.is_dir() {
                pending_dirs.push(entry_path);
            }
            else if let Ok(metadata) = entry_result.metadata() {
                total_bytes = total_bytes.saturating_add(metadata.len());
                file_count += 1;
            }
        }
    }
    (total_bytes, file_count)
}

#[cfg(target_os = "macos")]
fn read_unix_nofile_limit() -> Option<u64> {
    let output = std::process::Command::new("sh")
        .args(["-c", "ulimit -n"])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout);
    let trimmed = text.trim();
    if trimmed == "unlimited" {
        return None;
    }
    trimmed.parse::<u64>().ok()
}

#[cfg(target_os = "windows")]
fn read_windows_self_metrics() -> (f64, u64, Option<u64>) {
    #[repr(C)]
    #[derive(Clone, Copy)]
    struct FileTime {
        low_date_time: u32,
        high_date_time: u32,
    }

    #[repr(C)]
    struct ProcessMemoryCounters {
        cb: u32,
        page_fault_count: u32,
        peak_working_set_size: usize,
        working_set_size: usize,
        quota_peak_paged_pool_usage: usize,
        quota_paged_pool_usage: usize,
        quota_peak_non_paged_pool_usage: usize,
        quota_non_paged_pool_usage: usize,
        pagefile_usage: usize,
        peak_pagefile_usage: usize,
    }

    extern "system" {
        fn GetCurrentProcess() -> *mut std::ffi::c_void;
        fn GetProcessTimes(
            process: *mut std::ffi::c_void,
            creation_time: *mut FileTime,
            exit_time: *mut FileTime,
            kernel_time: *mut FileTime,
            user_time: *mut FileTime,
        ) -> i32;
        fn GetProcessHandleCount(
            process: *mut std::ffi::c_void,
            handle_count: *mut u32,
        ) -> i32;
        fn K32GetProcessMemoryInfo(
            process: *mut std::ffi::c_void,
            counters: *mut ProcessMemoryCounters,
            cb: u32,
        ) -> i32;
    }

    let file_time_to_seconds = |file_time: FileTime| -> f64 {
        let combined = ((file_time.high_date_time as u64) << 32) | (file_time.low_date_time as u64);
        (combined as f64) / 10_000_000.0
    };

    unsafe {
        let process_handle = GetCurrentProcess();
        let mut creation_time = FileTime {
            low_date_time: 0,
            high_date_time: 0,
        };
        let mut exit_time = FileTime {
            low_date_time: 0,
            high_date_time: 0,
        };
        let mut kernel_time = FileTime {
            low_date_time: 0,
            high_date_time: 0,
        };
        let mut user_time = FileTime {
            low_date_time: 0,
            high_date_time: 0,
        };
        let cpu_seconds = if GetProcessTimes(
            process_handle,
            &mut creation_time,
            &mut exit_time,
            &mut kernel_time,
            &mut user_time,
        ) != 0
        {
            file_time_to_seconds(kernel_time) + file_time_to_seconds(user_time)
        }
        else {
            0.0
        };

        let mut counters: ProcessMemoryCounters = std::mem::zeroed();
        let counters_size = std::mem::size_of::<ProcessMemoryCounters>() as u32;
        counters.cb = counters_size;
        let rss_bytes = if K32GetProcessMemoryInfo(process_handle, &mut counters, counters_size) != 0
        {
            counters.working_set_size as u64
        }
        else {
            0
        };

        let mut handle_count: u32 = 0;
        let open_handles = if GetProcessHandleCount(process_handle, &mut handle_count) != 0 {
            Some(handle_count as u64)
        }
        else {
            None
        };

        (cpu_seconds, rss_bytes, open_handles)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_collect_process_metrics_reports_pid_and_rss() {
        let metrics = ServerMetrics::new();
        let snapshot = metrics.collect_process_metrics();
        assert!(snapshot.pid > 0);
        assert!(snapshot.rss_bytes > 0);
    }

    #[test]
    fn test_record_request_tracks_avg_p95_and_slow_entries() {
        let metrics = ServerMetrics::new();
        metrics.record_request("GET", "/api/user/overview", 200, 40, false);
        metrics.record_request("GET", "/api/user/messages", 200, 60, false);
        metrics.record_request("POST", "/api/user/messages", 200, 420, false);
        metrics.record_request("GET", "/api/user/events", 200, 5000, true);
        metrics.record_request("GET", "/api/user/overview", 500, 350, false);

        let (total, error_5xx, slow_count, avg_ms, p95_ms, recent_slow) = metrics.latency_summary();
        assert_eq!(total, 5);
        assert_eq!(error_5xx, 1);
        assert_eq!(slow_count, 2);
        assert!(avg_ms > 0);
        assert!(p95_ms >= 350);
        assert_eq!(recent_slow.len(), 2);
        assert_eq!(recent_slow[0].status, 500);
        assert_eq!(recent_slow[1].duration_ms, 420);
    }
}
