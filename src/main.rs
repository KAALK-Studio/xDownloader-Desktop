#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod db;
mod engine;
mod http_runner;
mod http_security;
mod localization;
mod models;
mod rate_limiter;
mod storage;
mod torrent_engine;
mod ui_bridge;

slint::include_modules!();

use crate::db::Database;
use crate::engine::DownloadEngine;
use slint::ComponentHandle;

fn main() {
    let db = Database::open().expect("Failed to open xDownloader SQLite database");
    let engine = DownloadEngine::new(db);

    let window = MainWindow::new().expect("Failed to create MainWindow");
    let tray = AppTray::new().expect("Failed to create SystemTrayIcon");

    let _sync_timer = ui_bridge::setup(&window, &tray, engine.clone());

    tray.show().expect("Failed to display tray icon");
    window.show().expect("Failed to display MainWindow");

    let _ = slint::run_event_loop_until_quit();
    engine.shutdown_and_exit();
}
