fn main() {
    tauri_build::try_build(
        tauri_build::Attributes::new().app_manifest(
            tauri_build::AppManifest::new().commands(&[
                "get_app_config",
                "connect_server",
                "remove_server",
                "tablet_window_drag",
                "tablet_window_minimize",
                "tablet_window_toggle_maximize",
                "tablet_window_close",
                "tablet_window_is_maximized",
                "tablet_window_reload",
                "tablet_open_external_url",
                "tablet_open_server_switcher",
                "tablet_take_bootstrap_password",
            ]),
        ),
    )
    .expect("failed to run tauri build");
}
