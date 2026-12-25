#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::Duration;
use tauri::image::Image;
use tauri::menu::{CheckMenuItemBuilder, MenuBuilder, MenuItemBuilder, PredefinedMenuItem};
use tauri::tray::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent};
use tauri::webview::{NewWindowResponse, WebviewWindowBuilder};
use tauri::window::Color;
use tauri::{AppHandle, Manager, PhysicalPosition, PhysicalSize, WebviewUrl, WebviewWindow, WindowEvent};
use tauri_plugin_opener::OpenerExt;
use url::Url;

const DEFAULT_WINDOW_WIDTH: f64 = 1380.0;
const DEFAULT_WINDOW_HEIGHT: f64 = 880.0;
const MAIN_WINDOW_LABEL: &str = "main";
const TRAY_ICON_BYTES: &[u8] = include_bytes!("../icons/icon.png");
const DESKTOP_SHELL_INIT_SCRIPT: &str = include_str!("titlebar.js");

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ServerBookmark {
    name: String,
    url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TabletConfig {
    #[serde(default)]
    servers: Vec<ServerBookmark>,
    #[serde(default)]
    last_server_url: Option<String>,
    #[serde(default = "default_window_width")]
    window_width: f64,
    #[serde(default = "default_window_height")]
    window_height: f64,
    #[serde(default)]
    window_x: Option<i32>,
    #[serde(default)]
    window_y: Option<i32>,
    #[serde(default)]
    window_maximized: bool,
    #[serde(default)]
    always_on_top: bool,
}

fn default_window_width() -> f64 {
    DEFAULT_WINDOW_WIDTH
}

fn default_window_height() -> f64 {
    DEFAULT_WINDOW_HEIGHT
}

impl Default for TabletConfig {
    fn default() -> Self {
        Self {
            servers: Vec::new(),
            last_server_url: None,
            window_width: DEFAULT_WINDOW_WIDTH,
            window_height: DEFAULT_WINDOW_HEIGHT,
            window_x: None,
            window_y: None,
            window_maximized: false,
            always_on_top: false,
        }
    }
}

struct SharedState {
    config_path: PathBuf,
    config: Mutex<TabletConfig>,
    active_origin: Mutex<Option<String>>,
    pending_bootstrap_password: Mutex<Option<(String, String)>>,
    is_quitting: AtomicBool,
}

fn lock_mutex_recover<'a, T>(mutex: &'a Mutex<T>) -> std::sync::MutexGuard<'a, T> {
    match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => {
            eprintln!("[tablet] WARNING: recovered poisoned mutex");
            poisoned.into_inner()
        }
    }
}

fn normalize_server_url(raw_url: &str) -> Result<String, String> {
    let trimmed_url = raw_url.trim().trim_end_matches('/');
    if trimmed_url.is_empty() {
        return Err("서버 주소를 입력해 주세요.".to_string());
    }
    let parsed_url = Url::parse(trimmed_url)
        .map_err(|parse_error| format!("올바르지 않은 URL입니다: {}", parse_error))?;
    match parsed_url.scheme() {
        "http" | "https" => {}
        _ => {
            return Err("http:// 또는 https:// 주소만 지원합니다.".to_string());
        }
    }
    if parsed_url.host_str().is_none() {
        return Err("유효한 호스트 이름이 필요합니다.".to_string());
    }
    Ok(trimmed_url.to_string())
}

fn extract_origin_key(parsed_url: &Url) -> String {
    let scheme = parsed_url.scheme().to_ascii_lowercase();
    let host = parsed_url.host_str().unwrap_or("").to_ascii_lowercase();
    let port = parsed_url.port_or_known_default().unwrap_or(0);
    format!("{}://{}:{}", scheme, host, port)
}

fn is_internal_launcher_url(parsed_url: &Url) -> bool {
    let scheme = parsed_url.scheme();
    if scheme == "about" || scheme == "data" || scheme == "blob" {
        return true;
    }
    if scheme == "tauri" {
        return true;
    }
    let host = parsed_url.host_str().unwrap_or("").to_ascii_lowercase();
    if (scheme == "http" || scheme == "https") && host == "tauri.localhost" {
        return true;
    }
    false
}

fn is_window_on_launcher(window: &WebviewWindow) -> bool {
    match window.url() {
        Ok(current_url) => is_internal_launcher_url(&current_url),
        Err(_) => false,
    }
}

fn launcher_url() -> Url {
    #[cfg(target_os = "windows")]
    {
        Url::parse("http://tauri.localhost/index.html").expect("valid windows launcher URL")
    }
    #[cfg(not(target_os = "windows"))]
    {
        Url::parse("tauri://localhost/index.html").expect("valid launcher URL")
    }
}

fn format_window_title(config: &TabletConfig, server_url: Option<&str>) -> String {
    let Some(target_url) = server_url else {
        return "Tablet".to_string();
    };
    if let Some(bookmark) = config.servers.iter().find(|item| item.url == target_url) {
        let trimmed_name = bookmark.name.trim();
        if !trimmed_name.is_empty() {
            return format!("Tablet — {}", trimmed_name);
        }
    }
    if let Ok(parsed_url) = Url::parse(target_url) {
        if let Some(host_text) = parsed_url.host_str() {
            return format!("Tablet — {}", host_text);
        }
    }
    "Tablet".to_string()
}

fn load_config_from_disk(config_path: &PathBuf) -> TabletConfig {
    let Ok(raw_text) = fs::read_to_string(config_path) else {
        return TabletConfig::default();
    };
    serde_json::from_str::<TabletConfig>(&raw_text).unwrap_or_default()
}

fn save_config_to_disk(config_path: &PathBuf, config: &TabletConfig) -> Result<(), String> {
    if let Some(parent_directory) = config_path.parent() {
        fs::create_dir_all(parent_directory)
            .map_err(|io_error| format!("설정 폴더 생성 실패: {}", io_error))?;
    }
    let serialized = serde_json::to_string_pretty(config)
        .map_err(|serialize_error| format!("설정 직렬화 실패: {}", serialize_error))?;
    fs::write(config_path, serialized)
        .map_err(|io_error| format!("설정 파일 저장 실패: {}", io_error))
}

fn capture_window_geometry_in_memory(window: &WebviewWindow, state: &SharedState) {
    let is_maximized = window.is_maximized().unwrap_or(false);
    let is_minimized = window.is_minimized().unwrap_or(false);
    let mut config_guard = lock_mutex_recover(&state.config);
    config_guard.window_maximized = is_maximized;
    if is_maximized || is_minimized {
        return;
    }
    if let Ok(size) = window.inner_size() {
        let scale_factor = window.scale_factor().unwrap_or(1.0);
        if size.width >= 320 && size.height >= 320 {
            config_guard.window_width = (size.width as f64 / scale_factor).clamp(480.0, 3840.0);
            config_guard.window_height = (size.height as f64 / scale_factor).clamp(400.0, 2160.0);
        }
    }
    if let Ok(position) = window.outer_position() {
        if (-2000..=10000).contains(&position.x) && (-2000..=10000).contains(&position.y) {
            config_guard.window_x = Some(position.x);
            config_guard.window_y = Some(position.y);
        }
    }
}

fn persist_window_geometry(window: &WebviewWindow, state: &SharedState) {
    capture_window_geometry_in_memory(window, state);
    let config_snapshot = lock_mutex_recover(&state.config).clone();
    let _ = save_config_to_disk(&state.config_path, &config_snapshot);
}

fn show_and_focus_main_window(app_handle: &AppHandle) {
    if let Some(main_window) = app_handle.get_webview_window(MAIN_WINDOW_LABEL) {
        let _ = main_window.unminimize();
        let _ = main_window.show();
        let _ = main_window.set_focus();
    }
}

fn reload_main_window(app_handle: &AppHandle) {
    let Some(main_window) = app_handle.get_webview_window(MAIN_WINDOW_LABEL) else {
        return;
    };
    let current_url_option = main_window.url().ok();
    if let Some(ref current_url) = current_url_option {
        if is_internal_launcher_url(current_url) {
            let _ = main_window.reload();
            show_and_focus_main_window(app_handle);
            return;
        }
        let scheme = current_url.scheme();
        if (scheme == "http" || scheme == "https") && main_window.reload().is_ok() {
            show_and_focus_main_window(app_handle);
            return;
        }
    }
    let state = app_handle.state::<SharedState>();
    let last_server_url_option = lock_mutex_recover(&state.config).last_server_url.clone();
    if let Some(last_server_url) = last_server_url_option {
        if let Ok(parsed_last_url) = Url::parse(&last_server_url) {
            let parsed_scheme = parsed_last_url.scheme();
            if parsed_scheme == "http" || parsed_scheme == "https" {
                let origin_key = extract_origin_key(&parsed_last_url);
                {
                    let mut origin_guard = lock_mutex_recover(&state.active_origin);
                    *origin_guard = Some(origin_key);
                }
                let _ = main_window.navigate(parsed_last_url);
                show_and_focus_main_window(app_handle);
                return;
            }
        }
    }
    let _ = main_window.reload();
    show_and_focus_main_window(app_handle);
}

fn open_external_url_detached(app_handle: &AppHandle, raw_url: &str) -> Result<(), String> {
    let trimmed_url = raw_url.trim();
    if trimmed_url.is_empty() {
        return Err("URL is empty".to_string());
    }
    let parsed_url = Url::parse(trimmed_url)
        .map_err(|parse_error| format!("Invalid URL: {}", parse_error))?;
    let scheme = parsed_url.scheme();
    if scheme != "http" && scheme != "https" && scheme != "mailto" {
        return Err("Unsupported URL scheme".to_string());
    }
    let validated_url = parsed_url.to_string();
    let app_handle_clone = app_handle.clone();
    std::thread::spawn(move || {
        let opener_result = app_handle_clone
            .opener()
            .open_url(&validated_url, None::<&str>);
        if opener_result.is_err() {
            #[cfg(target_os = "windows")]
            {
                let _ = std::process::Command::new("explorer.exe")
                    .arg(&validated_url)
                    .spawn();
            }
        }
    });
    Ok(())
}

fn should_allow_in_app_navigation(
    app_handle: &AppHandle,
    target_url: &Url,
    is_new_window: bool,
) -> bool {
    if is_new_window && target_url.scheme() == "about" {
        return false;
    }
    if is_internal_launcher_url(target_url) {
        return true;
    }
    let state = app_handle.state::<SharedState>();
    let active_origin_snapshot = lock_mutex_recover(&state.active_origin).clone();
    if let Some(expected_origin) = active_origin_snapshot {
        let target_origin = extract_origin_key(target_url);
        if target_origin == expected_origin {
            return true;
        }
    }
    let scheme = target_url.scheme();
    if scheme == "http" || scheme == "https" || scheme == "mailto" {
        let _ = open_external_url_detached(app_handle, target_url.as_str());
        return false;
    }
    !is_new_window
}

#[tauri::command]
fn get_app_config(
    window: WebviewWindow,
    state: tauri::State<'_, SharedState>,
) -> Result<TabletConfig, String> {
    if !is_window_on_launcher(&window) {
        return Err("FORBIDDEN".to_string());
    }
    Ok(lock_mutex_recover(&state.config).clone())
}

#[tauri::command]
async fn connect_server(
    app_handle: AppHandle,
    window: WebviewWindow,
    state: tauri::State<'_, SharedState>,
    url: String,
    password: Option<String>,
) -> Result<TabletConfig, String> {
    if !is_window_on_launcher(&window) {
        return Err("FORBIDDEN".to_string());
    }

    let normalized_url = normalize_server_url(&url)?;
    let parsed_url = Url::parse(&normalized_url)
        .map_err(|parse_error| format!("URL 파싱 오류: {}", parse_error))?;
    let origin_key = extract_origin_key(&parsed_url);

    let http_client = Client::builder()
        .timeout(Duration::from_secs(8))
        .build()
        .map_err(|client_error| format!("HTTP 클라이언트 초기화 실패: {}", client_error))?;

    let status_endpoint = format!("{}/api/auth/status", normalized_url);
    let status_response = http_client
        .get(&status_endpoint)
        .send()
        .await
        .map_err(|request_error| format!("서버에 연결할 수 없습니다: {}", request_error))?;
    if !status_response.status().is_success() {
        return Err(format!(
            "서버 응답 오류 (HTTP {})",
            status_response.status().as_u16()
        ));
    }
    let status_json: Value = status_response
        .json()
        .await
        .map_err(|json_error| format!("서버 상태 응답 해석 실패: {}", json_error))?;
    let fetched_name = status_json
        .get("legion_name")
        .and_then(|value| value.as_str())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| parsed_url.host_str().unwrap_or("Legion").to_string());

    let trimmed_password = password
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);

    if let Some(ref candidate_password) = trimmed_password {
        let overview_endpoint = format!("{}/api/user/overview", normalized_url);
        let auth_response = http_client
            .get(&overview_endpoint)
            .bearer_auth(candidate_password)
            .send()
            .await
            .map_err(|request_error| format!("로그인 확인 요청 실패: {}", request_error))?;
        let auth_status = auth_response.status();
        if auth_status == reqwest::StatusCode::UNAUTHORIZED || auth_status == reqwest::StatusCode::FORBIDDEN {
            return Err("비밀번호가 올바르지 않습니다.".to_string());
        }
        if !auth_status.is_success() {
            return Err(format!("로그인 확인 실패 (HTTP {})", auth_status.as_u16()));
        }
    }

    let updated_config = {
        let mut config_guard = lock_mutex_recover(&state.config);
        if let Some(existing) = config_guard
            .servers
            .iter_mut()
            .find(|item| item.url == normalized_url)
        {
            existing.name = fetched_name.clone();
        }
        else {
            config_guard.servers.push(ServerBookmark {
                name: fetched_name.clone(),
                url: normalized_url.clone(),
            });
        }
        config_guard.last_server_url = Some(normalized_url.clone());
        config_guard.clone()
    };

    save_config_to_disk(&state.config_path, &updated_config)?;

    {
        let mut origin_guard = lock_mutex_recover(&state.active_origin);
        *origin_guard = Some(origin_key.clone());
    }
    {
        let mut password_guard = lock_mutex_recover(&state.pending_bootstrap_password);
        *password_guard = trimmed_password.map(|secret_value| (origin_key, secret_value));
    }

    if let Some(main_window) = app_handle.get_webview_window(MAIN_WINDOW_LABEL) {
        let title_text = format_window_title(&updated_config, Some(&normalized_url));
        let _ = main_window.set_title(&title_text);
        main_window
            .navigate(parsed_url)
            .map_err(|navigate_error| format!("페이지 이동 실패: {}", navigate_error))?;
        let _ = main_window.show();
        let _ = main_window.set_focus();
    }

    Ok(updated_config)
}

#[tauri::command]
fn remove_server(
    window: WebviewWindow,
    state: tauri::State<'_, SharedState>,
    url: String,
) -> Result<TabletConfig, String> {
    if !is_window_on_launcher(&window) {
        return Err("FORBIDDEN".to_string());
    }
    let trimmed_url = url.trim().trim_end_matches('/');
    let updated_config = {
        let mut config_guard = lock_mutex_recover(&state.config);
        config_guard.servers.retain(|item| item.url != trimmed_url);
        if config_guard.last_server_url.as_deref() == Some(trimmed_url) {
            config_guard.last_server_url = None;
        }
        config_guard.clone()
    };
    save_config_to_disk(&state.config_path, &updated_config)?;
    Ok(updated_config)
}

#[tauri::command]
fn tablet_window_drag(window: WebviewWindow) {
    let _ = window.start_dragging();
}

#[tauri::command]
fn tablet_window_minimize(window: WebviewWindow) {
    let _ = window.minimize();
}

#[tauri::command]
fn tablet_window_toggle_maximize(window: WebviewWindow) -> bool {
    let currently_maximized = window.is_maximized().unwrap_or(false);
    if currently_maximized {
        let _ = window.unmaximize();
        return false;
    }
    let _ = window.maximize();
    true
}

#[tauri::command]
fn tablet_window_close(window: WebviewWindow, state: tauri::State<'_, SharedState>) {
    persist_window_geometry(&window, &state);
    let _ = window.hide();
}

#[tauri::command]
fn tablet_window_is_maximized(window: WebviewWindow) -> bool {
    window.is_maximized().unwrap_or(false)
}

#[tauri::command]
fn tablet_window_reload(app_handle: AppHandle) {
    reload_main_window(&app_handle);
}

#[tauri::command]
fn tablet_open_external_url(app_handle: AppHandle, url: String) -> Result<(), String> {
    open_external_url_detached(&app_handle, &url)
}

#[tauri::command]
fn tablet_open_server_switcher(window: WebviewWindow) {
    let _ = window.set_title("Tablet");
    let _ = window.navigate(launcher_url());
    let _ = window.unminimize();
    let _ = window.show();
    let _ = window.set_focus();
}

#[tauri::command]
fn tablet_take_bootstrap_password(
    window: WebviewWindow,
    state: tauri::State<'_, SharedState>,
) -> Option<String> {
    let Ok(current_url) = window.url() else {
        return None;
    };
    let current_origin = extract_origin_key(&current_url);
    let mut password_guard = lock_mutex_recover(&state.pending_bootstrap_password);
    let matches_origin = password_guard
        .as_ref()
        .map_or(false, |(expected_origin, _)| expected_origin == &current_origin);
    if matches_origin {
        password_guard.take().map(|(_, password_value)| password_value)
    }
    else {
        None
    }
}

fn setup_system_tray(app_handle: &AppHandle, initial_always_on_top: bool) -> tauri::Result<()> {
    let open_item = MenuItemBuilder::with_id("open", "열기").build(app_handle)?;
    let switch_server_item =
        MenuItemBuilder::with_id("switch_server", "서버 전환...").build(app_handle)?;
    let reload_item = MenuItemBuilder::with_id("reload", "새로고침").build(app_handle)?;
    let always_on_top_item = CheckMenuItemBuilder::with_id("always_on_top", "최상단 고정")
        .checked(initial_always_on_top)
        .build(app_handle)?;
    let separator_item = PredefinedMenuItem::separator(app_handle)?;
    let quit_item = MenuItemBuilder::with_id("quit", "종료").build(app_handle)?;

    let tray_menu = MenuBuilder::new(app_handle)
        .items(&[
            &open_item,
            &switch_server_item,
            &reload_item,
            &always_on_top_item,
            &separator_item,
            &quit_item,
        ])
        .build()?;

    let tray_icon_image = Image::from_bytes(TRAY_ICON_BYTES)?;
    let always_on_top_handle = always_on_top_item.clone();

    TrayIconBuilder::with_id("tablet-tray")
        .icon(tray_icon_image)
        .tooltip("Tablet — Legion Desktop Client")
        .menu(&tray_menu)
        .show_menu_on_left_click(false)
        .on_menu_event(move |app, event| {
            let event_id = event.id().as_ref();
            match event_id {
                "open" => {
                    show_and_focus_main_window(app);
                }
                "switch_server" => {
                    if let Some(main_window) = app.get_webview_window(MAIN_WINDOW_LABEL) {
                        let _ = main_window.set_title("Tablet");
                        let _ = main_window.navigate(launcher_url());
                        show_and_focus_main_window(app);
                    }
                }
                "reload" => {
                    reload_main_window(app);
                }
                "always_on_top" => {
                    let state = app.state::<SharedState>();
                    let next_value = {
                        let mut config_guard = lock_mutex_recover(&state.config);
                        config_guard.always_on_top = !config_guard.always_on_top;
                        let saved_snapshot = config_guard.clone();
                        let _ = save_config_to_disk(&state.config_path, &saved_snapshot);
                        config_guard.always_on_top
                    };
                    let _ = always_on_top_handle.set_checked(next_value);
                    if let Some(main_window) = app.get_webview_window(MAIN_WINDOW_LABEL) {
                        let _ = main_window.set_always_on_top(next_value);
                    }
                }
                "quit" => {
                    let state = app.state::<SharedState>();
                    state.is_quitting.store(true, Ordering::SeqCst);
                    if let Some(main_window) = app.get_webview_window(MAIN_WINDOW_LABEL) {
                        persist_window_geometry(&main_window, &state);
                    }
                    app.exit(0);
                }
                _ => {}
            }
        })
        .on_tray_icon_event(|tray, event| {
            if let TrayIconEvent::Click {
                button: MouseButton::Left,
                button_state: MouseButtonState::Up,
                ..
            } = event
            {
                let app_handle = tray.app_handle();
                show_and_focus_main_window(app_handle);
            }
        })
        .build(app_handle)?;

    Ok(())
}

fn main() {
    tauri::Builder::default()
        .plugin(tauri_plugin_single_instance::init(|app, _arguments, _working_dir| {
            show_and_focus_main_window(app);
        }))
        .plugin(tauri_plugin_opener::init())
        .invoke_handler(tauri::generate_handler![
            get_app_config,
            connect_server,
            remove_server,
            tablet_window_drag,
            tablet_window_minimize,
            tablet_window_toggle_maximize,
            tablet_window_close,
            tablet_window_is_maximized,
            tablet_window_reload,
            tablet_open_external_url,
            tablet_open_server_switcher,
            tablet_take_bootstrap_password
        ])
        .setup(|app| {
            let config_directory = app
                .path()
                .app_config_dir()
                .unwrap_or_else(|_| PathBuf::from("."));
            let config_path = config_directory.join("config.json");
            let loaded_config = load_config_from_disk(&config_path);

            let (initial_webview_url, initial_origin, initial_title) =
                match loaded_config.last_server_url.as_deref() {
                    Some(raw_last_url) => match Url::parse(raw_last_url) {
                        Ok(parsed_last_url)
                            if parsed_last_url.scheme() == "http"
                                || parsed_last_url.scheme() == "https" =>
                        {
                            let origin_key = extract_origin_key(&parsed_last_url);
                            let title_text = format_window_title(&loaded_config, Some(raw_last_url));
                            (
                                WebviewUrl::External(parsed_last_url),
                                Some(origin_key),
                                title_text,
                            )
                        }
                        _ => (
                            WebviewUrl::App("index.html".into()),
                            None,
                            "Tablet".to_string(),
                        ),
                    },
                    None => (
                        WebviewUrl::App("index.html".into()),
                        None,
                        "Tablet".to_string(),
                    ),
                };

            let initial_width = loaded_config.window_width.clamp(480.0, 3840.0);
            let initial_height = loaded_config.window_height.clamp(400.0, 2160.0);
            let initial_x = loaded_config.window_x;
            let initial_y = loaded_config.window_y;
            let initial_maximized = loaded_config.window_maximized;
            let initial_always_on_top = loaded_config.always_on_top;

            app.manage(SharedState {
                config_path,
                config: Mutex::new(loaded_config),
                active_origin: Mutex::new(initial_origin),
                pending_bootstrap_password: Mutex::new(None),
                is_quitting: AtomicBool::new(false),
            });

            setup_system_tray(app.handle(), initial_always_on_top)?;

            let navigation_app_handle = app.handle().clone();
            let new_window_app_handle = app.handle().clone();
            let window_icon_image = Image::from_bytes(TRAY_ICON_BYTES)?;

            let main_window = WebviewWindowBuilder::new(
                app,
                MAIN_WINDOW_LABEL,
                initial_webview_url,
            )
            .title(initial_title)
            .icon(window_icon_image)?
            .inner_size(initial_width, initial_height)
            .min_inner_size(420.0, 560.0)
            .background_color(Color(18, 17, 19, 255))
            .decorations(false)
            .resizable(true)
            .shadow(true)
            .disable_drag_drop_handler()
            .initialization_script(DESKTOP_SHELL_INIT_SCRIPT)
            .zoom_hotkeys_enabled(true)
            .visible(false)
            .on_navigation(move |target_url| {
                should_allow_in_app_navigation(&navigation_app_handle, target_url, false)
            })
            .on_new_window(move |target_url, _features| {
                if should_allow_in_app_navigation(&new_window_app_handle, &target_url, true) {
                    NewWindowResponse::Allow
                }
                else {
                    NewWindowResponse::Deny
                }
            })
            .build()?;

            if let (Some(saved_x), Some(saved_y)) = (initial_x, initial_y) {
                if (-2000..=10000).contains(&saved_x) && (-2000..=10000).contains(&saved_y) {
                    let _ = main_window.set_position(PhysicalPosition::new(saved_x, saved_y));
                }
            }
            if initial_always_on_top {
                let _ = main_window.set_always_on_top(true);
            }
            if initial_maximized {
                let _ = main_window.maximize();
            }

            let event_window = main_window.clone();
            let event_app_handle = app.handle().clone();
            main_window.on_window_event(move |event| {
                let state = event_app_handle.state::<SharedState>();
                match event {
                    WindowEvent::CloseRequested { api, .. } => {
                        if !state.is_quitting.load(Ordering::SeqCst) {
                            api.prevent_close();
                            persist_window_geometry(&event_window, &state);
                            let _ = event_window.hide();
                        }
                    }
                    WindowEvent::Resized(PhysicalSize { .. }) | WindowEvent::Moved(PhysicalPosition { .. }) => {
                        capture_window_geometry_in_memory(&event_window, &state);
                    }
                    _ => {}
                }
            });

            let _ = main_window.show();
            let _ = main_window.set_focus();

            Ok(())
        })
        .run(tauri::generate_context!())
        .expect("error while running Tablet application");
}
