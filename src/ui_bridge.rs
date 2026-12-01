use crate::engine::DownloadEngine;
use crate::http_runner::percent_decode_lossy;
use crate::localization::{strings_for, AppStrings as LocalizedStrings};
use crate::models::{
    format_eta_seconds, format_transfer_bytes, format_transfer_rate, AccentColor, AppLanguage,
    AppSettings, DownloadSourceType, DownloadStatus, DownloadTask, DownloadTaskWithDetails,
    LayoutMode, LiveTransferMetrics, PendingHttpPrompt, QueueOrderOption, RibbonState, SortOption,
    SpeedMonitorHistory, SpeedUnit, StagedTorrentPreview, StatusFilter, ThemeMode, TorrentFileItem,
};
use crate::storage;
use crate::torrent_engine::{
    extract_magnet_display_name, extract_magnet_info_hash, extract_magnet_trackers,
};
use crate::{
    AppState, AppStrings, AppTheme, AppTray, DownloadRowData, MainWindow, StagedTorrentData,
    TorrentTreeRowData,
};
use slint::{
    CloseRequestResponse, ComponentHandle, Image, ModelRc, Rgba8Pixel, SharedPixelBuffer,
    SharedString, Timer, TimerMode, VecModel, Weak,
};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

#[derive(Clone)]
struct UiItemView {
    id: String,
    file_name: String,
    source_host: String,
    source_url: String,
    save_path: String,
    source_type: DownloadSourceType,
    status: DownloadStatus,
    downloaded_label: String,
    total_label: String,
    total_bytes_approx: u64,
    progress: f32,
    speed_label: String,
    eta_label: String,
    segments: i32,
    trackers: Vec<String>,
    torrent_files: Vec<TorrentFileItem>,
    is_seeding: bool,
    force_started: bool,
    status_note: Option<String>,
}

struct BridgeState {
    engine: Arc<DownloadEngine>,
    settings: AppSettings,
    expanded_menu_section: i32,
    active_ribbon_tab: i32,
    search_active: bool,
    search_query: String,
    selected_ids: HashSet<String>,
    inspected_item_id: Option<String>,
    fetching_details_item_id: Option<String>,
    details_metadata_error: Option<String>,
    change_location_target_ids: Vec<String>,
    change_location_draft: String,
    edit_trackers_item_id: Option<String>,
    edit_trackers_draft: String,
    delete_target_ids: Vec<String>,
    active_dialog: i32,
    add_links_draft: String,
    add_segments_draft: i32,
    add_torrent_error: Option<String>,
    staged_torrents: Vec<StagedTorrentPreview>,
    magnet_fetch_generation: HashMap<String, u64>,
    next_gen: u64,
    last_applied_language: Option<AppLanguage>,
    window_visible: bool,
    local_dirty: bool,
}

pub fn setup(
    window: &MainWindow,
    tray: &AppTray,
    engine: Arc<DownloadEngine>,
) -> Timer {
    let icon = build_app_icon();
    window.set_app_icon(icon.clone());
    tray.set_tray_icon_image(icon);

    let initial_settings = engine.db.get_settings();
    let state = Arc::new(Mutex::new(BridgeState {
        engine: engine.clone(),
        settings: initial_settings.clone(),
        expanded_menu_section: 0,
        active_ribbon_tab: 0,
        search_active: false,
        search_query: String::new(),
        selected_ids: HashSet::new(),
        inspected_item_id: None,
        fetching_details_item_id: None,
        details_metadata_error: None,
        change_location_target_ids: Vec::new(),
        change_location_draft: initial_settings.default_download_folder.clone(),
        edit_trackers_item_id: None,
        edit_trackers_draft: String::new(),
        delete_target_ids: Vec::new(),
        active_dialog: 0,
        add_links_draft: String::new(),
        add_segments_draft: initial_settings.default_segments,
        add_torrent_error: None,
        staged_torrents: Vec::new(),
        magnet_fetch_generation: HashMap::new(),
        next_gen: 1,
        last_applied_language: None,
        window_visible: true,
        local_dirty: true,
    }));

    wire_app_state_callbacks(window, tray, &state);
    wire_window_and_tray_lifecycle(window, tray, &state);
    sync_all(window, tray, &state);

    let timer = Timer::default();
    let win_weak = window.as_weak();
    let tray_weak = tray.as_weak();
    let state_tick = state.clone();
    timer.start(TimerMode::Repeated, Duration::from_millis(250), move || {
        let Some(win) = win_weak.upgrade() else {
            return;
        };
        let Some(tr) = tray_weak.upgrade() else {
            return;
        };
        let should_sync = {
            let mut g = match state_tick.lock() {
                Ok(g) => g,
                Err(_) => return,
            };
            let eng_dirty = g.engine.take_dirty_flag();
            let loc_dirty = g.local_dirty;
            g.local_dirty = false;
            eng_dirty || loc_dirty
        };
        if should_sync {
            sync_all(&win, &tr, &state_tick);
        }
    });
    timer
}

fn wire_window_and_tray_lifecycle(
    window: &MainWindow,
    tray: &AppTray,
    state: &Arc<Mutex<BridgeState>>,
) {
    let win_weak = window.as_weak();
    let tray_weak = tray.as_weak();
    let state_close = state.clone();
    window.window().on_close_requested(move || {
        let (minimize_to_tray, engine) = match state_close.lock() {
            Ok(mut g) => {
                if g.settings.minimize_to_tray {
                    g.window_visible = false;
                    g.local_dirty = true;
                }
                (g.settings.minimize_to_tray, g.engine.clone())
            }
            Err(_) => return CloseRequestResponse::HideWindow,
        };

        if minimize_to_tray {
            CloseRequestResponse::HideWindow
        } else {
            engine.shutdown_and_exit();
            if let Some(tr) = tray_weak.upgrade() {
                let _ = tr.hide();
            }
            if let Some(win) = win_weak.upgrade() {
                let _ = win.hide();
            }
            let _ = slint::quit_event_loop();
            CloseRequestResponse::HideWindow
        }
    });

    {
        let win_weak = window.as_weak();
        let state_c = state.clone();
        tray.on_toggle_window(move || {
            let Some(win) = win_weak.upgrade() else {
                return;
            };
            let make_visible = match state_c.lock() {
                Ok(mut g) => {
                    g.window_visible = !g.window_visible;
                    g.local_dirty = true;
                    g.window_visible
                }
                Err(_) => true,
            };
            if make_visible {
                let _ = win.show();
            } else {
                let _ = win.hide();
            }
        });
    }

    {
        let state_c = state.clone();
        tray.on_start_all(move || {
            if let Ok(g) = state_c.lock() {
                g.engine.start_all_eligible();
            }
        });
    }

    {
        let state_c = state.clone();
        tray.on_stop_all(move || {
            if let Ok(g) = state_c.lock() {
                g.engine.stop_all_active();
            }
        });
    }

    {
        let win_weak = window.as_weak();
        let tray_weak = tray.as_weak();
        let state_c = state.clone();
        tray.on_exit_app(move || {
            perform_exit(&win_weak, &tray_weak, &state_c);
        });
    }
}

fn perform_exit(
    win_weak: &Weak<MainWindow>,
    tray_weak: &Weak<AppTray>,
    state: &Arc<Mutex<BridgeState>>,
) {
    let engine = match state.lock() {
        Ok(g) => g.engine.clone(),
        Err(_) => return,
    };
    engine.shutdown_and_exit();
    if let Some(tr) = tray_weak.upgrade() {
        let _ = tr.hide();
    }
    if let Some(win) = win_weak.upgrade() {
        let _ = win.hide();
    }
    let _ = slint::quit_event_loop();
}

fn persist_and_sync(
    win_weak: &Weak<MainWindow>,
    tray_weak: &Weak<AppTray>,
    state: &Arc<Mutex<BridgeState>>,
) {
    if let (Some(win), Some(tr)) = (win_weak.upgrade(), tray_weak.upgrade()) {
        sync_all(&win, &tr, state);
    }
}

fn on_ribbon_command_executed(g: &mut BridgeState) {
    if g.settings.auto_hide_ribbon && g.settings.ribbon_state == RibbonState::Expanded {
        g.settings.ribbon_state = RibbonState::Collapsed;
        g.engine.apply_settings(g.settings.clone());
    }
}

fn wire_app_state_callbacks(
    window: &MainWindow,
    tray: &AppTray,
    state: &Arc<Mutex<BridgeState>>,
) {
    let app_state = window.global::<AppState>();
    let win_weak = window.as_weak();
    let tray_weak = tray.as_weak();

    // Menu & settings callbacks
    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_toggle_menu_section(move |sec| {
            if let Ok(mut g) = s.lock() {
                g.expanded_menu_section = if g.expanded_menu_section == sec { -1 } else { sec };
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_browse_default_folder(move || {
            let start_dir = s
                .lock()
                .ok()
                .map(|g| PathBuf::from(&g.settings.default_download_folder))
                .unwrap_or_else(storage::default_download_folder);
            let mut dialog = rfd::FileDialog::new();
            if start_dir.exists() {
                dialog = dialog.set_directory(&start_dir);
            }
            if let Some(folder) = dialog.pick_folder() {
                let path_str = folder.to_string_lossy().to_string();
                if let Ok(mut g) = s.lock() {
                    g.settings.default_download_folder = path_str;
                    g.engine.apply_settings(g.settings.clone());
                    g.local_dirty = true;
                }
                persist_and_sync(&ww, &tw, &s);
            }
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_toggle_auto_start(move |v| {
            if let Ok(mut g) = s.lock() {
                g.settings.auto_start_queue = v;
                g.engine.apply_settings(g.settings.clone());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_toggle_minimize_to_tray(move |v| {
            if let Ok(mut g) = s.lock() {
                g.settings.minimize_to_tray = v;
                g.engine.apply_settings(g.settings.clone());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_adjust_default_segments(move |delta| {
            if let Ok(mut g) = s.lock() {
                g.settings.default_segments = (g.settings.default_segments + delta).clamp(1, 32);
                g.engine.apply_settings(g.settings.clone());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_adjust_max_concurrent(move |delta| {
            if let Ok(mut g) = s.lock() {
                g.settings.max_concurrent = (g.settings.max_concurrent + delta).clamp(1, 32);
                g.engine.apply_settings(g.settings.clone());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_select_language(move |idx| {
            if let Ok(mut g) = s.lock() {
                g.settings.language = if idx == 1 {
                    AppLanguage::Persian
                } else {
                    AppLanguage::English
                };
                g.engine.apply_settings(g.settings.clone());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_select_theme_mode(move |idx| {
            if let Ok(mut g) = s.lock() {
                g.settings.theme_mode = match idx {
                    0 => ThemeMode::System,
                    1 => ThemeMode::Light,
                    _ => ThemeMode::Dark,
                };
                g.engine.apply_settings(g.settings.clone());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_select_accent(move |idx| {
            if let Ok(mut g) = s.lock() {
                g.settings.accent = AccentColor::from_index(idx);
                g.engine.apply_settings(g.settings.clone());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_toggle_show_ribbon(move |enabled| {
            if let Ok(mut g) = s.lock() {
                g.settings.show_ribbon = enabled;
                if enabled && g.settings.auto_hide_ribbon {
                    g.settings.ribbon_state = RibbonState::Collapsed;
                } else if enabled && g.settings.ribbon_state == RibbonState::Collapsed {
                    g.settings.ribbon_state = RibbonState::Expanded;
                }
                g.engine.apply_settings(g.settings.clone());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_toggle_expand_ribbon(move |enabled| {
            if let Ok(mut g) = s.lock() {
                g.settings.ribbon_state = if enabled {
                    RibbonState::Expanded
                } else {
                    RibbonState::Collapsed
                };
                g.engine.apply_settings(g.settings.clone());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_toggle_auto_hide_ribbon(move |enabled| {
            if let Ok(mut g) = s.lock() {
                g.settings.auto_hide_ribbon = enabled;
                if enabled {
                    g.settings.ribbon_state = RibbonState::Collapsed;
                }
                g.engine.apply_settings(g.settings.clone());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_toggle_show_status_bar(move |enabled| {
            if let Ok(mut g) = s.lock() {
                g.settings.show_status_bar = enabled;
                g.engine.apply_settings(g.settings.clone());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_toggle_show_button_labels(move |enabled| {
            if let Ok(mut g) = s.lock() {
                g.settings.show_button_labels = enabled;
                g.engine.apply_settings(g.settings.clone());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_toggle_show_button_icons(move |enabled| {
            if let Ok(mut g) = s.lock() {
                g.settings.show_button_icons = enabled;
                g.engine.apply_settings(g.settings.clone());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_toggle_scheduler(move |enabled| {
            if let Ok(mut g) = s.lock() {
                g.settings.scheduler_enabled = enabled;
                if enabled {
                    g.expanded_menu_section = 2;
                }
                g.engine.apply_settings(g.settings.clone());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_adjust_schedule_start(move |delta| {
            if let Ok(mut g) = s.lock() {
                let cur = g.settings.schedule_start_hour * 60 + g.settings.schedule_start_minute;
                let total = ((cur + delta) % 1440 + 1440) % 1440;
                g.settings.schedule_start_hour = total / 60;
                g.settings.schedule_start_minute = total % 60;
                g.engine.apply_settings(g.settings.clone());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_adjust_schedule_end(move |delta| {
            if let Ok(mut g) = s.lock() {
                let cur = g.settings.schedule_end_hour * 60 + g.settings.schedule_end_minute;
                let total = ((cur + delta) % 1440 + 1440) % 1440;
                g.settings.schedule_end_hour = total / 60;
                g.settings.schedule_end_minute = total % 60;
                g.engine.apply_settings(g.settings.clone());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_toggle_speed_limiter(move |enabled| {
            if let Ok(mut g) = s.lock() {
                g.settings.speed_limiter_enabled = enabled;
                if enabled {
                    g.expanded_menu_section = 3;
                }
                g.engine.apply_settings(g.settings.clone());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_adjust_download_limit(move |delta| {
            if let Ok(mut g) = s.lock() {
                let max_val = if g.settings.download_limit_unit == SpeedUnit::KbS {
                    50000
                } else {
                    500
                };
                g.settings.download_limit_value =
                    (g.settings.download_limit_value + delta).clamp(1, max_val);
                g.engine.apply_settings(g.settings.clone());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_select_download_limit_unit(move |unit_idx| {
            if let Ok(mut g) = s.lock() {
                let new_unit = if unit_idx == 1 {
                    SpeedUnit::MbS
                } else {
                    SpeedUnit::KbS
                };
                if new_unit != g.settings.download_limit_unit {
                    g.settings.download_limit_value = if new_unit == SpeedUnit::KbS {
                        (g.settings.download_limit_value * 1024).clamp(1, 50000)
                    } else {
                        (g.settings.download_limit_value / 1024).clamp(1, 500)
                    };
                    g.settings.download_limit_unit = new_unit;
                    g.engine.apply_settings(g.settings.clone());
                    g.local_dirty = true;
                }
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_adjust_upload_limit(move |delta| {
            if let Ok(mut g) = s.lock() {
                let max_val = if g.settings.upload_limit_unit == SpeedUnit::KbS {
                    50000
                } else {
                    500
                };
                g.settings.upload_limit_value =
                    (g.settings.upload_limit_value + delta).clamp(1, max_val);
                g.engine.apply_settings(g.settings.clone());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_select_upload_limit_unit(move |unit_idx| {
            if let Ok(mut g) = s.lock() {
                let new_unit = if unit_idx == 1 {
                    SpeedUnit::MbS
                } else {
                    SpeedUnit::KbS
                };
                if new_unit != g.settings.upload_limit_unit {
                    g.settings.upload_limit_value = if new_unit == SpeedUnit::KbS {
                        (g.settings.upload_limit_value * 1024).clamp(1, 50000)
                    } else {
                        (g.settings.upload_limit_value / 1024).clamp(1, 500)
                    };
                    g.settings.upload_limit_unit = new_unit;
                    g.engine.apply_settings(g.settings.clone());
                    g.local_dirty = true;
                }
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    app_state.on_open_studio_website(move || {
        let _ = open::that("https://hoorband.com");
    });

    {
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        let s = state.clone();
        app_state.on_exit_app(move || {
            perform_exit(&ww, &tw, &s);
        });
    }

    // Ribbon callbacks
    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_select_ribbon_tab(move |tab| {
            if let Ok(mut g) = s.lock() {
                g.active_ribbon_tab = tab;
                if g.settings.ribbon_state == RibbonState::Collapsed {
                    g.settings.ribbon_state = RibbonState::Expanded;
                    g.engine.apply_settings(g.settings.clone());
                }
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_toggle_ribbon_pin(move || {
            if let Ok(mut g) = s.lock() {
                g.settings.ribbon_state = if g.settings.ribbon_state == RibbonState::Pinned {
                    RibbonState::Expanded
                } else {
                    g.settings.ribbon_state = RibbonState::Pinned;
                    g.settings.auto_hide_ribbon = false;
                    RibbonState::Pinned
                };
                g.engine.apply_settings(g.settings.clone());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_toggle_ribbon_collapse(move || {
            if let Ok(mut g) = s.lock() {
                g.settings.ribbon_state = if g.settings.ribbon_state == RibbonState::Collapsed {
                    RibbonState::Expanded
                } else {
                    RibbonState::Collapsed
                };
                g.engine.apply_settings(g.settings.clone());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_open_dialog(move |dlg| {
            if let Ok(mut g) = s.lock() {
                g.active_dialog = dlg;
                if dlg == 1 {
                    g.add_segments_draft = g.settings.default_segments;
                    g.add_torrent_error = None;
                }
                on_ribbon_command_executed(&mut g);
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_change_location_selected(move || {
            if let Ok(mut g) = s.lock() {
                let ids: Vec<String> = g.selected_ids.iter().cloned().collect();
                if !ids.is_empty() {
                    let first_path = g
                        .engine
                        .db
                        .get_task(&ids[0])
                        .map(|t| t.save_path)
                        .unwrap_or_else(|| g.settings.default_download_folder.clone());
                    g.change_location_target_ids = ids;
                    g.change_location_draft = first_path;
                    g.active_dialog = 3;
                    on_ribbon_command_executed(&mut g);
                    g.local_dirty = true;
                }
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_redownload_selected(move || {
            if let Ok(mut g) = s.lock() {
                let ids: Vec<String> = g.selected_ids.iter().cloned().collect();
                if !ids.is_empty() {
                    g.engine.redownload(ids);
                }
                on_ribbon_command_executed(&mut g);
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_force_recheck_selected(move || {
            if let Ok(mut g) = s.lock() {
                let ids: Vec<String> = g.selected_ids.iter().cloned().collect();
                if !ids.is_empty() {
                    g.engine.force_recheck(ids);
                }
                on_ribbon_command_executed(&mut g);
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_edit_trackers_selected(move || {
            if let Ok(mut g) = s.lock() {
                let tasks = g.engine.db.get_all_tasks();
                if let Some(entry) = tasks.into_iter().find(|d| {
                    g.selected_ids.contains(&d.task.id)
                        && d.task.source_type != DownloadSourceType::Http
                }) {
                    g.edit_trackers_item_id = Some(entry.task.id);
                    g.edit_trackers_draft = entry.task.trackers.join("\n");
                    g.active_dialog = 4;
                    on_ribbon_command_executed(&mut g);
                    g.local_dirty = true;
                }
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_remove_selected(move || {
            if let Ok(mut g) = s.lock() {
                let ids: Vec<String> = g.selected_ids.iter().cloned().collect();
                if !ids.is_empty() {
                    g.engine.remove_tasks(ids, false);
                }
                on_ribbon_command_executed(&mut g);
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_delete_files_selected(move || {
            if let Ok(mut g) = s.lock() {
                let ids: Vec<String> = g.selected_ids.iter().cloned().collect();
                if !ids.is_empty() {
                    g.delete_target_ids = ids;
                    g.active_dialog = 5;
                    on_ribbon_command_executed(&mut g);
                    g.local_dirty = true;
                }
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_start_selected(move || {
            if let Ok(mut g) = s.lock() {
                let ids: Vec<String> = g.selected_ids.iter().cloned().collect();
                for id in ids {
                    g.engine.start_task(id, false);
                }
                on_ribbon_command_executed(&mut g);
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_force_start_selected(move || {
            if let Ok(mut g) = s.lock() {
                let ids: Vec<String> = g.selected_ids.iter().cloned().collect();
                for id in ids {
                    g.engine.start_task(id, true);
                }
                on_ribbon_command_executed(&mut g);
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_pause_selected(move || {
            if let Ok(mut g) = s.lock() {
                let ids: Vec<String> = g.selected_ids.iter().cloned().collect();
                for id in ids {
                    g.engine.pause_task(id);
                }
                on_ribbon_command_executed(&mut g);
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_stop_selected(move || {
            if let Ok(mut g) = s.lock() {
                let ids: Vec<String> = g.selected_ids.iter().cloned().collect();
                for id in ids {
                    g.engine.stop_task(id);
                }
                on_ribbon_command_executed(&mut g);
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_start_all(move || {
            if let Ok(mut g) = s.lock() {
                g.engine.start_all_eligible();
                on_ribbon_command_executed(&mut g);
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_stop_all(move || {
            if let Ok(mut g) = s.lock() {
                g.engine.stop_all_active();
                on_ribbon_command_executed(&mut g);
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_select_queue_order(move |ord| {
            if let Ok(mut g) = s.lock() {
                let opt = match ord {
                    1 => QueueOrderOption::Name,
                    2 => QueueOrderOption::Size,
                    3 => QueueOrderOption::Type,
                    _ => QueueOrderOption::OrderAdded,
                };
                let mut tasks: Vec<DownloadTask> =
                    g.engine.db.get_all_tasks().into_iter().map(|d| d.task).collect();
                match opt {
                    QueueOrderOption::OrderAdded => {}
                    QueueOrderOption::Name => {
                        tasks.sort_by_key(|t| t.file_name.to_ascii_lowercase());
                    }
                    QueueOrderOption::Size => {
                        tasks.sort_by(|a, b| b.total_bytes.cmp(&a.total_bytes));
                    }
                    QueueOrderOption::Type => {
                        tasks.sort_by(|a, b| {
                            a.source_type
                                .as_str()
                                .cmp(b.source_type.as_str())
                                .then_with(|| {
                                    a.file_name
                                        .to_ascii_lowercase()
                                        .cmp(&b.file_name.to_ascii_lowercase())
                                })
                        });
                    }
                }
                let ids: Vec<String> = tasks.into_iter().map(|t| t.id).collect();
                g.engine.reorder_tasks(&ids);
                g.settings.queue_order = opt;
                g.engine.apply_settings(g.settings.clone());
                on_ribbon_command_executed(&mut g);
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_select_status_filter(move |idx| {
            if let Ok(mut g) = s.lock() {
                g.settings.status_filter = match idx {
                    1 => StatusFilter::Active,
                    2 => StatusFilter::Paused,
                    3 => StatusFilter::Completed,
                    4 => StatusFilter::Failed,
                    _ => StatusFilter::All,
                };
                g.engine.apply_settings(g.settings.clone());
                on_ribbon_command_executed(&mut g);
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_select_sort_option(move |idx| {
            if let Ok(mut g) = s.lock() {
                g.settings.sort_option = match idx {
                    1 => SortOption::Name,
                    2 => SortOption::Size,
                    3 => SortOption::Type,
                    4 => SortOption::Progress,
                    _ => SortOption::DateAdded,
                };
                g.engine.apply_settings(g.settings.clone());
                on_ribbon_command_executed(&mut g);
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_select_layout_mode(move |idx| {
            if let Ok(mut g) = s.lock() {
                g.settings.layout_mode = if idx == 1 {
                    LayoutMode::Grid
                } else {
                    LayoutMode::List
                };
                g.engine.apply_settings(g.settings.clone());
                on_ribbon_command_executed(&mut g);
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_toggle_search(move || {
            if let Ok(mut g) = s.lock() {
                g.search_active = !g.search_active;
                if !g.search_active {
                    g.search_query.clear();
                }
                on_ribbon_command_executed(&mut g);
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_update_search_query(move |q| {
            if let Ok(mut g) = s.lock() {
                g.search_query = q.to_string();
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_refresh_queue(move || {
            if let Ok(mut g) = s.lock() {
                g.selected_ids.clear();
                g.search_query.clear();
                g.settings.status_filter = StatusFilter::All;
                g.settings.sort_option = SortOption::DateAdded;
                g.settings.queue_order = QueueOrderOption::OrderAdded;
                g.engine.apply_settings(g.settings.clone());
                g.engine.schedule_reconcile();
                on_ribbon_command_executed(&mut g);
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    // Workspace & Item callbacks
    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_workspace_interacted(move || {
            let changed = if let Ok(mut g) = s.lock() {
                if g.settings.auto_hide_ribbon && g.settings.ribbon_state == RibbonState::Expanded {
                    g.settings.ribbon_state = RibbonState::Collapsed;
                    g.engine.apply_settings(g.settings.clone());
                    g.local_dirty = true;
                    true
                } else {
                    false
                }
            } else {
                false
            };
            if changed {
                persist_and_sync(&ww, &tw, &s);
            }
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_toggle_select_all_visible(move || {
            if let Ok(mut g) = s.lock() {
                let snap = g.engine.snapshot();
                let visible = compute_visible_items(&snap, &g.settings, &g.search_query);
                let all_sel =
                    !visible.is_empty() && visible.iter().all(|i| g.selected_ids.contains(&i.id));
                if all_sel {
                    g.selected_ids.clear();
                } else {
                    g.selected_ids = visible.into_iter().map(|i| i.id).collect();
                }
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_clear_selection(move || {
            if let Ok(mut g) = s.lock() {
                g.selected_ids.clear();
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_click_item(move |id| {
            let id_str = id.to_string();
            let should_prefetch = if let Ok(mut g) = s.lock() {
                g.inspected_item_id = Some(id_str.clone());
                g.active_dialog = 2;
                g.details_metadata_error = None;
                let details_opt = g.engine.db.get_all_tasks().into_iter().find(|d| d.task.id == id_str);
                let need = details_opt
                    .map(|d| d.task.source_type != DownloadSourceType::Http && d.torrent_files.is_empty())
                    .unwrap_or(false);
                if need {
                    g.fetching_details_item_id = Some(id_str.clone());
                } else {
                    g.fetching_details_item_id = None;
                }
                g.local_dirty = true;
                need
            } else {
                false
            };
            persist_and_sync(&ww, &tw, &s);
            if should_prefetch {
                trigger_details_prefetch(&s, &id_str);
            }
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_toggle_select_item(move |id| {
            if let Ok(mut g) = s.lock() {
                let id_str = id.to_string();
                if !g.selected_ids.remove(&id_str) {
                    g.selected_ids.insert(id_str);
                }
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_enter_selection_item(move |id| {
            if let Ok(mut g) = s.lock() {
                g.selected_ids.insert(id.to_string());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        app_state.on_toggle_item_status(move |id| {
            if let Ok(g) = s.lock() {
                let id_str = id.to_string();
                if let Some(task) = g.engine.db.get_task(&id_str) {
                    match task.status {
                        DownloadStatus::Downloading => g.engine.stop_task(id_str),
                        DownloadStatus::Completed if task.source_type != DownloadSourceType::Http => {
                            if task.is_seeding {
                                g.engine.stop_task(id_str);
                            } else {
                                g.engine.start_task(id_str, false);
                            }
                        }
                        DownloadStatus::Completed => {}
                        _ => g.engine.start_task(id_str, false),
                    }
                }
            }
        });
    }

    {
        let s = state.clone();
        app_state.on_pause_item(move |id| {
            if let Ok(g) = s.lock() {
                g.engine.pause_task(id.to_string());
            }
        });
    }

    {
        let s = state.clone();
        app_state.on_stop_item(move |id| {
            if let Ok(g) = s.lock() {
                g.engine.stop_task(id.to_string());
            }
        });
    }

    {
        let s = state.clone();
        app_state.on_force_start_item(move |id| {
            if let Ok(g) = s.lock() {
                g.engine.start_task(id.to_string(), true);
            }
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_open_change_location_item(move |id| {
            if let Ok(mut g) = s.lock() {
                let id_str = id.to_string();
                let cur_path = g
                    .engine
                    .db
                    .get_task(&id_str)
                    .map(|t| t.save_path)
                    .unwrap_or_else(|| g.settings.default_download_folder.clone());
                g.change_location_target_ids = vec![id_str];
                g.change_location_draft = cur_path;
                g.active_dialog = 3;
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        app_state.on_open_item_folder(move |id| {
            if let Ok(g) = s.lock() {
                if let Some(task) = g.engine.db.get_task(id.as_str()) {
                    let target = storage::resolve_save_directory(&task.save_path);
                    let _ = open::that(target);
                }
            }
        });
    }

    {
        let s = state.clone();
        app_state.on_redownload_item(move |id| {
            if let Ok(g) = s.lock() {
                g.engine.redownload(vec![id.to_string()]);
            }
        });
    }

    {
        let s = state.clone();
        app_state.on_force_recheck_item(move |id| {
            if let Ok(g) = s.lock() {
                g.engine.force_recheck(vec![id.to_string()]);
            }
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_open_edit_trackers_item(move |id| {
            if let Ok(mut g) = s.lock() {
                let id_str = id.to_string();
                if let Some(task) = g.engine.db.get_task(&id_str) {
                    g.edit_trackers_item_id = Some(id_str);
                    g.edit_trackers_draft = task.trackers.join("\n");
                    g.active_dialog = 4;
                    g.local_dirty = true;
                }
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_move_item_top(move |id| {
            move_task_order(&s, id.as_str(), MoveKind::Top);
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_move_item_bottom(move |id| {
            move_task_order(&s, id.as_str(), MoveKind::Bottom);
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_move_item_up(move |id| {
            move_task_order(&s, id.as_str(), MoveKind::Up);
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_move_item_down(move |id| {
            move_task_order(&s, id.as_str(), MoveKind::Down);
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_remove_item(move |id| {
            if let Ok(mut g) = s.lock() {
                g.engine.remove_tasks(vec![id.to_string()], false);
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_delete_files_item(move |id| {
            if let Ok(mut g) = s.lock() {
                g.delete_target_ids = vec![id.to_string()];
                g.active_dialog = 5;
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    // Dialog callbacks
    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_dismiss_dialog(move || {
            if let Ok(mut g) = s.lock() {
                g.active_dialog = 0;
                g.fetching_details_item_id = None;
                g.details_metadata_error = None;
                g.add_torrent_error = None;
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_update_add_links(move |text| {
            update_add_links_and_sync(&s, text.to_string());
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_paste_add_links(move || {
            if let Ok(mut cb) = arboard::Clipboard::new() {
                if let Ok(clip) = cb.get_text() {
                    let clean = clip.trim().to_string();
                    if !clean.is_empty() {
                        let next = s
                            .lock()
                            .ok()
                            .map(|g| {
                                let existing = g.add_links_draft.trim_end();
                                if existing.is_empty() {
                                    clean
                                } else {
                                    format!("{}\n{}", existing, clean)
                                }
                            })
                            .unwrap_or_default();
                        update_add_links_and_sync(&s, next);
                        persist_and_sync(&ww, &tw, &s);
                    }
                }
            }
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_pick_torrent_file(move || {
            if let Some(path) = rfd::FileDialog::new()
                .add_filter("BitTorrent File", &["torrent"])
                .pick_file()
            {
                let path_str = path.to_string_lossy().to_string();
                let bytes = storage::read_bytes_bounded(&path, 16 * 1024 * 1024);
                let parsed = bytes
                    .as_deref()
                    .and_then(|b| s.lock().ok().and_then(|g| g.engine.parse_torrent_bytes(b)));
                if let Some(p) = parsed {
                    let key = if !p.info_hash_hex.is_empty() {
                        format!("torrent:{}", p.info_hash_hex)
                    } else {
                        format!("torrent:{}", Uuid::new_v4())
                    };
                    let staged_file = storage::staged_torrent_file(&key.replace(':', "_"));
                    let wrote = std::fs::write(&staged_file, &p.bencoded_bytes).is_ok();
                    let files: Vec<TorrentFileItem> = p
                        .files
                        .iter()
                        .map(|f| TorrentFileItem {
                            task_id: key.clone(),
                            file_index: f.file_index,
                            relative_path: f.relative_path.clone(),
                            size_bytes: f.size_bytes,
                            downloaded_bytes: 0,
                            selected: true,
                        })
                        .collect();
                    let preview = StagedTorrentPreview {
                        key: key.clone(),
                        title: p.name,
                        source_uri: path_str,
                        staged_torrent_path: if wrote {
                            Some(staged_file.to_string_lossy().to_string())
                        } else {
                            None
                        },
                        info_hash: if p.info_hash_hex.is_empty() {
                            None
                        } else {
                            Some(p.info_hash_hex)
                        },
                        trackers: p.trackers,
                        files,
                        total_bytes: p.total_bytes,
                        is_magnet: false,
                        is_fetching_metadata: false,
                        metadata_error: None,
                    };
                    if let Ok(mut g) = s.lock() {
                        g.staged_torrents.retain(|x| x.key != key);
                        g.staged_torrents.push(preview);
                        g.add_torrent_error = None;
                        g.local_dirty = true;
                    }
                } else if let Ok(mut g) = s.lock() {
                    let str_tbl = strings_for(g.settings.language);
                    g.add_torrent_error = Some(str_tbl.invalid_torrent_file.to_string());
                    g.local_dirty = true;
                }
                persist_and_sync(&ww, &tw, &s);
            }
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_import_links_file(move || {
            if let Some(path) = rfd::FileDialog::new()
                .add_filter("Links List", &["txt", "json"])
                .pick_file()
            {
                if let Some(bytes) = storage::read_bytes_bounded(&path, 2 * 1024 * 1024) {
                    let text = String::from_utf8_lossy(&bytes).trim().to_string();
                    if !text.is_empty() {
                        let next = s
                            .lock()
                            .ok()
                            .map(|g| {
                                let existing = g.add_links_draft.trim_end();
                                if existing.is_empty() {
                                    text
                                } else {
                                    format!("{}\n{}", existing, text)
                                }
                            })
                            .unwrap_or_default();
                        update_add_links_and_sync(&s, next);
                        persist_and_sync(&ww, &tw, &s);
                    }
                }
            }
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_adjust_add_segments(move |delta| {
            if let Ok(mut g) = s.lock() {
                g.add_segments_draft = (g.add_segments_draft + delta).clamp(1, 32);
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_confirm_add_downloads(move |start_immediately| {
            confirm_add_downloads(&s, start_immediately);
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_remove_staged_torrent(move |key| {
            if let Ok(mut g) = s.lock() {
                let key_str = key.to_string();
                g.magnet_fetch_generation.remove(&key_str);
                let removed = g.staged_torrents.iter().find(|p| p.key == key_str).cloned();
                g.staged_torrents.retain(|p| p.key != key_str);
                if let Some(item) = removed {
                    if item.is_magnet {
                        g.add_links_draft = g
                            .add_links_draft
                            .lines()
                            .filter(|line| {
                                let tr = line.trim();
                                !(detect_source_type(tr) == DownloadSourceType::Magnet
                                    && magnet_key_for(tr) == key_str)
                            })
                            .collect::<Vec<_>>()
                            .join("\n");
                    }
                    if let Some(path) = item.staged_torrent_path {
                        let _ = std::fs::remove_file(path);
                    }
                }
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_retry_staged_torrent(move |key| {
            let key_str = key.to_string();
            let uri_opt = s
                .lock()
                .ok()
                .and_then(|g| {
                    g.staged_torrents
                        .iter()
                        .find(|p| p.key == key_str && p.is_magnet)
                        .map(|p| p.source_uri.clone())
                });
            if let Some(uri) = uri_opt {
                start_magnet_preview_fetch(&s, &key_str, &uri, 0);
                persist_and_sync(&ww, &tw, &s);
            }
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_toggle_staged_torrent_file(move |key, fid| {
            mutate_staged_files(&s, key.as_str(), |files| {
                for f in files.iter_mut() {
                    if format!("{}:{}", key, f.file_index) == fid.as_str() {
                        f.selected = !f.selected;
                    }
                }
            });
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_toggle_staged_torrent_folder(move |key, folder_prefix| {
            let prefix = format!("{}/", folder_prefix);
            mutate_staged_files(&s, key.as_str(), |files| {
                let matching: Vec<bool> = files
                    .iter()
                    .filter(|f| f.relative_path.starts_with(&prefix))
                    .map(|f| f.selected)
                    .collect();
                let target = !(!matching.is_empty() && matching.iter().all(|&b| b));
                for f in files.iter_mut() {
                    if f.relative_path.starts_with(&prefix) {
                        f.selected = target;
                    }
                }
            });
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_select_all_staged_files(move |key| {
            mutate_staged_files(&s, key.as_str(), |files| {
                for f in files.iter_mut() {
                    f.selected = true;
                }
            });
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_select_none_staged_files(move |key| {
            mutate_staged_files(&s, key.as_str(), |files| {
                for f in files.iter_mut() {
                    f.selected = false;
                }
            });
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_invert_staged_files(move |key| {
            mutate_staged_files(&s, key.as_str(), |files| {
                for f in files.iter_mut() {
                    f.selected = !f.selected;
                }
            });
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_retry_details_metadata(move |item_id| {
            let id_str = item_id.to_string();
            if let Ok(mut g) = s.lock() {
                g.fetching_details_item_id = Some(id_str.clone());
                g.details_metadata_error = None;
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
            trigger_details_prefetch(&s, &id_str);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_adjust_details_segments(move |item_id, delta| {
            if let Ok(mut g) = s.lock() {
                if let Some(task) = g.engine.db.get_task(item_id.as_str()) {
                    let next = (task.segments + delta).clamp(1, 32);
                    g.engine.update_segments_count(&task.id, next);
                    g.local_dirty = true;
                }
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_toggle_details_torrent_file(move |item_id, fid| {
            mutate_details_files(&s, item_id.as_str(), |files| {
                for f in files.iter_mut() {
                    if format!("{}:{}", item_id, f.file_index) == fid.as_str() {
                        f.selected = !f.selected;
                    }
                }
            });
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_toggle_details_torrent_folder(move |item_id, folder_prefix| {
            let prefix = format!("{}/", folder_prefix);
            mutate_details_files(&s, item_id.as_str(), |files| {
                let matching: Vec<bool> = files
                    .iter()
                    .filter(|f| f.relative_path.starts_with(&prefix))
                    .map(|f| f.selected)
                    .collect();
                let target = !(!matching.is_empty() && matching.iter().all(|&b| b));
                for f in files.iter_mut() {
                    if f.relative_path.starts_with(&prefix) {
                        f.selected = target;
                    }
                }
            });
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_select_all_details_files(move |item_id| {
            mutate_details_files(&s, item_id.as_str(), |files| {
                for f in files.iter_mut() {
                    f.selected = true;
                }
            });
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_select_none_details_files(move |item_id| {
            mutate_details_files(&s, item_id.as_str(), |files| {
                for f in files.iter_mut() {
                    f.selected = false;
                }
            });
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_invert_details_files(move |item_id| {
            mutate_details_files(&s, item_id.as_str(), |files| {
                for f in files.iter_mut() {
                    f.selected = !f.selected;
                }
            });
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        app_state.on_update_change_location_draft(move |draft| {
            if let Ok(mut g) = s.lock() {
                g.change_location_draft = draft.to_string();
            }
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_browse_change_location_folder(move || {
            if let Some(folder) = rfd::FileDialog::new().pick_folder() {
                if let Ok(mut g) = s.lock() {
                    g.change_location_draft = folder.to_string_lossy().to_string();
                    g.local_dirty = true;
                }
                persist_and_sync(&ww, &tw, &s);
            }
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_confirm_change_location(move || {
            if let Ok(mut g) = s.lock() {
                let path = g.change_location_draft.trim().to_string();
                let final_path = if path.is_empty() {
                    g.settings.default_download_folder.clone()
                } else {
                    path
                };
                let ids = std::mem::take(&mut g.change_location_target_ids);
                if !ids.is_empty() {
                    g.engine.update_location(&ids, &final_path);
                }
                g.active_dialog = 0;
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        app_state.on_update_edit_trackers_draft(move |draft| {
            if let Ok(mut g) = s.lock() {
                g.edit_trackers_draft = draft.to_string();
            }
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_confirm_edit_trackers(move || {
            if let Ok(mut g) = s.lock() {
                if let Some(item_id) = g.edit_trackers_item_id.take() {
                    let trackers: Vec<String> = g
                        .edit_trackers_draft
                        .lines()
                        .map(|l| l.trim().to_string())
                        .filter(|l| !l.is_empty())
                        .collect();
                    g.engine.update_trackers(item_id, trackers);
                }
                g.active_dialog = 0;
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_confirm_delete_with_files(move || {
            if let Ok(mut g) = s.lock() {
                let ids = std::mem::take(&mut g.delete_target_ids);
                if !ids.is_empty() {
                    g.engine.remove_tasks(ids, true);
                }
                g.active_dialog = 0;
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_copy_export_list(move || {
            if let Ok(mut g) = s.lock() {
                let preview = g
                    .engine
                    .db
                    .get_all_tasks()
                    .into_iter()
                    .map(|d| d.task.source_url)
                    .collect::<Vec<_>>()
                    .join("\n");
                if !preview.is_empty() {
                    if let Ok(mut cb) = arboard::Clipboard::new() {
                        let _ = cb.set_text(preview);
                    }
                }
                g.active_dialog = 0;
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_save_export_list(move || {
            let preview = s
                .lock()
                .ok()
                .map(|g| {
                    g.engine
                        .db
                        .get_all_tasks()
                        .into_iter()
                        .map(|d| d.task.source_url)
                        .collect::<Vec<_>>()
                        .join("\n")
                })
                .unwrap_or_default();
            if !preview.is_empty() {
                if let Some(path) = rfd::FileDialog::new()
                    .set_file_name("xdownloader-queue.txt")
                    .add_filter("Text File", &["txt"])
                    .save_file()
                {
                    let _ = std::fs::write(path, preview);
                }
            }
            if let Ok(mut g) = s.lock() {
                g.active_dialog = 0;
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    // HTTP Prompt callbacks
    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_submit_http_auth(move |tid, user, pass| {
            if let Ok(mut g) = s.lock() {
                g.engine
                    .submit_http_auth(tid.to_string(), user.to_string(), pass.to_string());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_approve_http_security(move |tid| {
            if let Ok(mut g) = s.lock() {
                g.engine.approve_http_security_prompt(tid.to_string());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }

    {
        let s = state.clone();
        let ww = win_weak.clone();
        let tw = tray_weak.clone();
        app_state.on_dismiss_http_prompt(move |tid| {
            if let Ok(mut g) = s.lock() {
                g.engine.dismiss_http_prompt(tid.as_str());
                g.local_dirty = true;
            }
            persist_and_sync(&ww, &tw, &s);
        });
    }
}

enum MoveKind {
    Top,
    Bottom,
    Up,
    Down,
}

fn move_task_order(state: &Arc<Mutex<BridgeState>>, id: &str, kind: MoveKind) {
    if let Ok(mut g) = state.lock() {
        let mut ids: Vec<String> = g
            .engine
            .db
            .get_all_tasks()
            .into_iter()
            .map(|d| d.task.id)
            .collect();
        let Some(idx) = ids.iter().position(|x| x == id) else {
            return;
        };
        match kind {
            MoveKind::Top => {
                if idx == 0 {
                    return;
                }
                let item = ids.remove(idx);
                ids.insert(0, item);
            }
            MoveKind::Bottom => {
                if idx + 1 >= ids.len() {
                    return;
                }
                let item = ids.remove(idx);
                ids.push(item);
            }
            MoveKind::Up => {
                if idx == 0 {
                    return;
                }
                ids.swap(idx, idx - 1);
            }
            MoveKind::Down => {
                if idx + 1 >= ids.len() {
                    return;
                }
                ids.swap(idx, idx + 1);
            }
        }
        g.settings.sort_option = SortOption::DateAdded;
        g.settings.queue_order = QueueOrderOption::OrderAdded;
        g.engine.apply_settings(g.settings.clone());
        g.engine.reorder_tasks(&ids);
        g.local_dirty = true;
    }
}

fn mutate_staged_files<F>(state: &Arc<Mutex<BridgeState>>, key: &str, mut f: F)
where
    F: FnMut(&mut Vec<TorrentFileItem>),
{
    if let Ok(mut g) = state.lock() {
        for preview in &mut g.staged_torrents {
            if preview.key == key {
                f(&mut preview.files);
            }
        }
        g.local_dirty = true;
    }
}

fn mutate_details_files<F>(state: &Arc<Mutex<BridgeState>>, item_id: &str, mut f: F)
where
    F: FnMut(&mut Vec<TorrentFileItem>),
{
    if let Ok(mut g) = state.lock() {
        let mut files = g.engine.db.get_torrent_files(item_id);
        if files.is_empty() {
            return;
        }
        f(&mut files);
        g.engine
            .update_torrent_files_selection(item_id.to_string(), files);
        g.local_dirty = true;
    }
}

fn trigger_details_prefetch(state: &Arc<Mutex<BridgeState>>, item_id: &str) {
    let engine = match state.lock() {
        Ok(g) => g.engine.clone(),
        Err(_) => return,
    };
    let state_c = state.clone();
    let id_owned = item_id.to_string();
    engine.runtime_handle().spawn(async move {
        let ok = engine.prefetch_task_metadata(&id_owned).await;
        if let Ok(mut g) = state_c.lock() {
            if g.fetching_details_item_id.as_deref() == Some(id_owned.as_str()) {
                g.fetching_details_item_id = None;
                if !ok {
                    let msg = strings_for(g.settings.language).metadata_unavailable.to_string();
                    g.details_metadata_error = Some(msg);
                } else {
                    g.details_metadata_error = None;
                }
                g.local_dirty = true;
            }
        }
    });
}

fn update_add_links_and_sync(state: &Arc<Mutex<BridgeState>>, next_draft: String) {
    let to_fetch: Vec<(String, String)> = {
        let mut g = match state.lock() {
            Ok(g) => g,
            Err(_) => return,
        };
        g.add_links_draft = next_draft.clone();
        g.add_torrent_error = None;

        let parsed_magnets: Vec<(String, String)> = parse_mixed_links(&next_draft)
            .into_iter()
            .filter(|l| detect_source_type(l) == DownloadSourceType::Magnet)
            .map(|l| (magnet_key_for(&l), l))
            .collect();

        let magnet_keys: HashSet<String> =
            parsed_magnets.iter().map(|(k, _)| k.clone()).collect();
        g.magnet_fetch_generation
            .retain(|k, _| magnet_keys.contains(k));

        let existing_by_key: HashMap<String, StagedTorrentPreview> = g
            .staged_torrents
            .iter()
            .cloned()
            .map(|p| (p.key.clone(), p))
            .collect();

        let mut fetch_list = Vec::new();
        let mut updated_magnets = Vec::new();
        for (idx, (key, uri)) in parsed_magnets.into_iter().enumerate() {
            if let Some(ex) = existing_by_key.get(&key) {
                updated_magnets.push(ex.clone());
            } else {
                fetch_list.push((key.clone(), uri.clone()));
                updated_magnets.push(StagedTorrentPreview {
                    key,
                    title: extract_display_name(&uri, DownloadSourceType::Magnet, idx + 1),
                    source_uri: uri.clone(),
                    staged_torrent_path: None,
                    info_hash: extract_magnet_info_hash(&uri),
                    trackers: extract_magnet_trackers(&uri),
                    files: Vec::new(),
                    total_bytes: 0,
                    is_magnet: true,
                    is_fetching_metadata: true,
                    metadata_error: None,
                });
            }
        }

        let local_torrents: Vec<StagedTorrentPreview> = g
            .staged_torrents
            .iter()
            .filter(|p| !p.is_magnet)
            .cloned()
            .collect();
        g.staged_torrents = local_torrents;
        g.staged_torrents.extend(updated_magnets);
        g.local_dirty = true;
        fetch_list
    };

    for (key, uri) in to_fetch {
        start_magnet_preview_fetch(state, &key, &uri, 350);
    }
}

fn start_magnet_preview_fetch(
    state: &Arc<Mutex<BridgeState>>,
    key: &str,
    magnet_uri: &str,
    debounce_ms: u64,
) {
    let (engine, my_gen) = {
        let mut g = match state.lock() {
            Ok(g) => g,
            Err(_) => return,
        };
        g.next_gen += 1;
        let gen_id = g.next_gen;
        g.magnet_fetch_generation.insert(key.to_string(), gen_id);
        for item in &mut g.staged_torrents {
            if item.key == key {
                item.is_fetching_metadata = true;
                item.metadata_error = None;
            }
        }
        g.local_dirty = true;
        (g.engine.clone(), gen_id)
    };

    let state_c = state.clone();
    let key_owned = key.to_string();
    let uri_owned = magnet_uri.to_string();
    engine.runtime_handle().spawn(async move {
        if debounce_ms > 0 {
            tokio::time::sleep(Duration::from_millis(debounce_ms)).await;
        }
        let still_valid = state_c
            .lock()
            .ok()
            .and_then(|g| g.magnet_fetch_generation.get(&key_owned).copied())
            == Some(my_gen);
        if !still_valid {
            return;
        }

        let parsed = engine.fetch_magnet_metadata(&uri_owned, 25).await;
        let mut g = match state_c.lock() {
            Ok(g) => g,
            Err(_) => return,
        };
        if g.magnet_fetch_generation.get(&key_owned).copied() != Some(my_gen) {
            return;
        }

        match parsed {
            None => {
                let err_msg = strings_for(g.settings.language).metadata_unavailable.to_string();
                for item in &mut g.staged_torrents {
                    if item.key == key_owned {
                        item.is_fetching_metadata = false;
                        item.metadata_error = Some(err_msg.clone());
                    }
                }
                g.local_dirty = true;
            }
            Some(p) => {
                for item in &mut g.staged_torrents {
                    if item.key == key_owned {
                        let prev_sel: HashMap<usize, bool> = item
                            .files
                            .iter()
                            .map(|f| (f.file_index, f.selected))
                            .collect();
                        if !p.name.trim().is_empty() {
                            item.title = p.name.clone();
                        }
                        if !p.info_hash_hex.is_empty() {
                            item.info_hash = Some(p.info_hash_hex.clone());
                        }
                        if !p.trackers.is_empty() {
                            item.trackers = p.trackers.clone();
                        }
                        item.files = p
                            .files
                            .iter()
                            .map(|f| TorrentFileItem {
                                task_id: key_owned.clone(),
                                file_index: f.file_index,
                                relative_path: f.relative_path.clone(),
                                size_bytes: f.size_bytes,
                                downloaded_bytes: 0,
                                selected: *prev_sel.get(&f.file_index).unwrap_or(&true),
                            })
                            .collect();
                        item.total_bytes = p.total_bytes;
                        item.is_fetching_metadata = false;
                        item.metadata_error = None;
                    }
                }
                g.local_dirty = true;
            }
        }
    });
}

fn confirm_add_downloads(state: &Arc<Mutex<BridgeState>>, start_immediately: bool) {
    let mut g = match state.lock() {
        Ok(g) => g,
        Err(_) => return,
    };

    let non_magnet_entries: Vec<String> = parse_mixed_links(&g.add_links_draft)
        .into_iter()
        .filter(|l| detect_source_type(l) != DownloadSourceType::Magnet)
        .collect();

    let staged = std::mem::take(&mut g.staged_torrents);
    let total_new = non_magnet_entries.len() + staged.len();
    if total_new == 0 {
        return;
    }

    g.magnet_fetch_generation.clear();
    let existing_count = g.engine.db.get_all_tasks().len() as i32;
    let base_sort = -existing_count - (total_new as i32);
    let default_segments = g.add_segments_draft.clamp(1, 32);
    let default_folder = g.settings.default_download_folder.clone();

    g.active_dialog = 0;
    g.add_links_draft.clear();
    g.add_torrent_error = None;

    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);

    let mut entities = Vec::with_capacity(total_new);
    let mut preselected: HashMap<String, Vec<TorrentFileItem>> = HashMap::new();
    let mut offset = 0i32;

    for s_item in staged {
        let task_id = Uuid::new_v4().to_string();
        let source_type = if s_item.is_magnet {
            DownloadSourceType::Magnet
        } else {
            DownloadSourceType::Torrent
        };
        let copied_torrent_path = s_item
            .staged_torrent_path
            .as_deref()
            .and_then(|src| {
                let src_p = PathBuf::from(src);
                if src_p.exists() {
                    let dst = storage::torrent_file_for_task(&task_id);
                    if std::fs::copy(&src_p, &dst).is_ok() {
                        Some(dst.to_string_lossy().to_string())
                    } else {
                        None
                    }
                } else {
                    None
                }
            });

        let mut file_entities = Vec::new();
        for f in s_item.files {
            file_entities.push(TorrentFileItem {
                task_id: task_id.clone(),
                file_index: f.file_index,
                relative_path: f.relative_path,
                size_bytes: f.size_bytes,
                downloaded_bytes: 0,
                selected: f.selected,
            });
        }
        let selected_total: u64 = file_entities
            .iter()
            .filter(|f| f.selected)
            .map(|f| f.size_bytes)
            .sum();
        let resolved_total = if !file_entities.is_empty() {
            selected_total
        } else {
            s_item.total_bytes
        };
        if !file_entities.is_empty() {
            preselected.insert(task_id.clone(), file_entities);
        }

        entities.push(DownloadTask {
            id: task_id,
            sort_order: base_sort + offset,
            file_name: s_item.title,
            source_host: if s_item.is_magnet {
                "Magnet / DHT Swarm".to_string()
            } else {
                "Local .torrent file".to_string()
            },
            source_url: s_item.source_uri,
            source_type,
            status: DownloadStatus::Queued,
            save_path: default_folder.clone(),
            downloaded_bytes: 0,
            total_bytes: resolved_total,
            segments: default_segments,
            accept_ranges: false,
            e_tag: None,
            last_modified: None,
            trackers: s_item.trackers,
            info_hash: s_item.info_hash,
            torrent_file_path: copied_torrent_path,
            exported_paths: Vec::new(),
            is_seeding: false,
            force_started: false,
            status_note: None,
            created_at_ms: now_ms + offset as i64,
        });
        offset += 1;
    }

    for raw in non_magnet_entries {
        let task_id = Uuid::new_v4().to_string();
        let source_type = detect_source_type(&raw);
        let name = extract_display_name(&raw, source_type, (offset + 1) as usize);
        let host = extract_source_host(&raw, source_type);
        entities.push(DownloadTask {
            id: task_id,
            sort_order: base_sort + offset,
            file_name: name,
            source_host: host,
            source_url: raw,
            source_type,
            status: DownloadStatus::Queued,
            save_path: default_folder.clone(),
            downloaded_bytes: 0,
            total_bytes: 0,
            segments: default_segments,
            accept_ranges: false,
            e_tag: None,
            last_modified: None,
            trackers: Vec::new(),
            info_hash: None,
            torrent_file_path: None,
            exported_paths: Vec::new(),
            is_seeding: false,
            force_started: false,
            status_note: None,
            created_at_ms: now_ms + offset as i64,
        });
        offset += 1;
    }

    g.engine.add_tasks(entities, preselected, start_immediately);
    storage::cleanup_staged_torrents(&HashSet::new());
    g.local_dirty = true;
}

fn sync_all(window: &MainWindow, tray: &AppTray, state: &Arc<Mutex<BridgeState>>) {
    let mut g = match state.lock() {
        Ok(g) => g,
        Err(_) => return,
    };

    let snap = g.engine.snapshot();
    g.settings = snap.settings.clone();

    let valid_ids: HashSet<String> = snap.tasks.iter().map(|t| t.task.id.clone()).collect();
    g.selected_ids.retain(|id| valid_ids.contains(id));
    if let Some(ref insp) = g.inspected_item_id {
        if !valid_ids.contains(insp) {
            g.inspected_item_id = None;
            if g.active_dialog == 2 {
                g.active_dialog = 0;
            }
        }
    }

    let settings = g.settings.clone();
    let strings = strings_for(settings.language);
    let system_dark = window.get_system_is_dark();
    let is_dark = match settings.theme_mode {
        ThemeMode::System => system_dark,
        ThemeMode::Light => false,
        ThemeMode::Dark => true,
    };

    let theme = window.global::<AppTheme>();
    theme.set_is_dark(is_dark);
    theme.set_accent_index(settings.accent.index());
    theme.set_is_rtl(settings.language.is_rtl());

    if g.last_applied_language != Some(settings.language) {
        apply_localized_strings(window, strings);
        g.last_applied_language = Some(settings.language);
    }

    let app_strings = window.global::<AppStrings>();
    app_strings.set_accent_label_text(SharedString::from(
        strings.accent_label(settings.accent, settings.language),
    ));

    let app_state = window.global::<AppState>();
    app_state.set_expanded_menu_section(g.expanded_menu_section);
    app_state.set_active_ribbon_tab(g.active_ribbon_tab);
    app_state.set_ribbon_state(match settings.ribbon_state {
        RibbonState::Collapsed => 0,
        RibbonState::Expanded => 1,
        RibbonState::Pinned => 2,
    });
    app_state.set_show_ribbon(settings.show_ribbon);
    app_state.set_auto_hide_ribbon(settings.auto_hide_ribbon);
    app_state.set_show_status_bar(settings.show_status_bar);
    app_state.set_show_button_labels(settings.show_button_labels);
    app_state.set_show_button_icons(settings.show_button_icons);

    app_state.set_theme_mode(match settings.theme_mode {
        ThemeMode::System => 0,
        ThemeMode::Light => 1,
        ThemeMode::Dark => 2,
    });
    app_state.set_language_index(match settings.language {
        AppLanguage::English => 0,
        AppLanguage::Persian => 1,
    });
    app_state.set_default_download_folder(SharedString::from(
        settings.default_download_folder.as_str(),
    ));
    app_state.set_auto_start_queue(settings.auto_start_queue);
    app_state.set_minimize_to_tray(settings.minimize_to_tray);
    app_state.set_default_segments(settings.default_segments);
    app_state.set_max_concurrent(settings.max_concurrent);

    app_state.set_scheduler_enabled(settings.scheduler_enabled);
    let sched_start = format!(
        "{:02}:{:02}",
        settings.schedule_start_hour, settings.schedule_start_minute
    );
    let sched_end = format!(
        "{:02}:{:02}",
        settings.schedule_end_hour, settings.schedule_end_minute
    );
    app_state.set_schedule_start_formatted(SharedString::from(sched_start.as_str()));
    app_state.set_schedule_end_formatted(SharedString::from(sched_end.as_str()));

    app_state.set_speed_limiter_enabled(settings.speed_limiter_enabled);
    app_state.set_download_limit_value(settings.download_limit_value);
    app_state.set_download_limit_unit(if settings.download_limit_unit == SpeedUnit::MbS {
        1
    } else {
        0
    });
    app_state.set_upload_limit_value(settings.upload_limit_value);
    app_state.set_upload_limit_unit(if settings.upload_limit_unit == SpeedUnit::MbS {
        1
    } else {
        0
    });

    // Speed Monitor 8s chart paths
    let hist = &snap.speed.speed_history;
    let readout = format!(
        "\u{2193} {} \u{00B7} \u{2191} {}",
        format_transfer_rate(hist.current_avg_download_bps),
        format_transfer_rate(hist.current_avg_upload_bps)
    );
    let scale_text = format!(
        "{}: {}",
        strings.speed_scale_label,
        format_transfer_rate(hist.peak_scale_bps)
    );
    let (dl_line, dl_fill, ul_line, ul_fill) = build_speed_chart_paths(hist);
    app_state.set_speed_monitor_readout(SharedString::from(readout));
    app_state.set_speed_monitor_scale_text(SharedString::from(scale_text));
    app_state.set_speed_dl_line_path(SharedString::from(dl_line));
    app_state.set_speed_dl_fill_path(SharedString::from(dl_fill));
    app_state.set_speed_ul_line_path(SharedString::from(ul_line));
    app_state.set_speed_ul_fill_path(SharedString::from(ul_fill));

    // Items + Status Bar
    let all_items: Vec<UiItemView> = snap
        .tasks
        .iter()
        .map(|d| to_ui_item(d, snap.speed.per_task.get(&d.task.id), strings))
        .collect();

    let downloading_count = all_items
        .iter()
        .filter(|i| i.status == DownloadStatus::Downloading)
        .count();
    let seeding_count = all_items.iter().filter(|i| i.is_seeding).count();
    let active_count = downloading_count + seeding_count;
    let total_count = all_items.len();
    let selected_count = g.selected_ids.len();

    let count_text = if selected_count > 0 {
        format!(
            "{} {} \u{00B7} {} {} \u{00B7} {} {}",
            selected_count,
            strings.selected_short,
            active_count,
            strings.active_word,
            total_count,
            strings.total_word
        )
    } else {
        format!(
            "{} {} \u{00B7} {} {}",
            active_count, strings.active_word, total_count, strings.total_word
        )
    };
    app_strings.set_status_count_text(SharedString::from(count_text));
    app_strings.set_status_dl_speed(SharedString::from(format_transfer_rate(
        snap.speed.total_download_bps,
    )));
    app_strings.set_status_ul_speed(SharedString::from(format_transfer_rate(
        snap.speed.total_upload_bps,
    )));

    let sched_text = if settings.scheduler_enabled {
        format!("{}: {}-{}", strings.sched_prefix, sched_start, sched_end)
    } else {
        strings.no_schedule.to_string()
    };
    app_strings.set_status_sched_text(SharedString::from(sched_text));

    let limit_summary = if !settings.speed_limiter_enabled {
        strings.unlimited.to_string()
    } else {
        format!(
            "\u{2193}{} {} \u{00B7} \u{2191}{} {}",
            settings.download_limit_value,
            settings.download_limit_unit.label(),
            settings.upload_limit_value,
            settings.upload_limit_unit.label()
        )
    };
    app_strings.set_status_limit_text(SharedString::from(format!(
        "{}: {}",
        strings.limit_prefix, limit_summary
    )));

    app_state.set_status_has_active(active_count > 0);
    app_state.set_status_has_downloading(downloading_count > 0);
    app_state.set_status_has_uploading((downloading_count + seeding_count) > 0);
    app_state.set_status_has_selection(selected_count > 0);
    app_state.set_status_has_limit(settings.speed_limiter_enabled);

    // Filter + Sort visible list
    let visible = compute_visible_items(&snap, &settings, &g.search_query);
    let visible_rows: Vec<DownloadRowData> = visible
        .iter()
        .map(|item| to_slint_row(item, g.selected_ids.contains(&item.id), strings))
        .collect();
    app_state.set_visible_items(ModelRc::new(VecModel::from(visible_rows)));

    app_state.set_status_filter(match settings.status_filter {
        StatusFilter::All => 0,
        StatusFilter::Active => 1,
        StatusFilter::Paused => 2,
        StatusFilter::Completed => 3,
        StatusFilter::Failed => 4,
    });
    app_state.set_sort_option(match settings.sort_option {
        SortOption::DateAdded => 0,
        SortOption::Name => 1,
        SortOption::Size => 2,
        SortOption::Type => 3,
        SortOption::Progress => 4,
    });
    app_state.set_queue_order(match settings.queue_order {
        QueueOrderOption::OrderAdded => 0,
        QueueOrderOption::Name => 1,
        QueueOrderOption::Size => 2,
        QueueOrderOption::Type => 3,
    });
    app_state.set_layout_mode(if settings.layout_mode == LayoutMode::Grid {
        1
    } else {
        0
    });
    app_state.set_search_active(g.search_active);
    app_state.set_search_query(SharedString::from(g.search_query.as_str()));

    let header_title = if selected_count > 0 {
        format!("{} {}", selected_count, strings.selected_count_suffix)
    } else {
        strings.downloads_title.to_string()
    };
    let header_meta = format!(
        "{} {} \u{00B7} {}",
        visible.len(),
        strings.items_label,
        strings.sort_option_label(settings.sort_option)
    );
    app_state.set_workspace_header_title(SharedString::from(header_title));
    app_state.set_workspace_header_meta(SharedString::from(header_meta));

    let has_sel = selected_count > 0;
    let all_vis_sel =
        !visible.is_empty() && visible.iter().all(|i| g.selected_ids.contains(&i.id));
    let selected_items: Vec<&UiItemView> = all_items
        .iter()
        .filter(|i| g.selected_ids.contains(&i.id))
        .collect();
    let has_torrent_sel = selected_items
        .iter()
        .any(|i| i.source_type != DownloadSourceType::Http);

    let start_hi = !selected_items.is_empty()
        && selected_items
            .iter()
            .all(|i| (i.status == DownloadStatus::Downloading || i.is_seeding) && !i.force_started);
    let force_hi = !selected_items.is_empty()
        && selected_items
            .iter()
            .all(|i| (i.status == DownloadStatus::Downloading || i.is_seeding) && i.force_started);
    let pause_hi = !selected_items.is_empty()
        && selected_items
            .iter()
            .all(|i| i.status == DownloadStatus::Paused);
    let stop_hi = !selected_items.is_empty()
        && selected_items.iter().all(|i| {
            i.status == DownloadStatus::Stopped
                || (i.status == DownloadStatus::Completed
                    && i.source_type != DownloadSourceType::Http
                    && !i.is_seeding)
        });

    app_state.set_has_selection(has_sel);
    app_state.set_all_visible_selected(all_vis_sel);
    app_state.set_has_torrent_selected(has_torrent_sel);
    app_state.set_ribbon_start_highlighted(start_hi);
    app_state.set_ribbon_force_highlighted(force_hi);
    app_state.set_ribbon_pause_highlighted(pause_hi);
    app_state.set_ribbon_stop_highlighted(stop_hi);

    // Dialog states
    app_state.set_active_dialog(g.active_dialog);
    if g.active_dialog == 1 {
        app_state.set_add_links_draft(SharedString::from(g.add_links_draft.as_str()));
        app_state.set_add_segments_draft(g.add_segments_draft);
        app_state.set_add_torrent_error(SharedString::from(
            g.add_torrent_error.as_deref().unwrap_or_default(),
        ));

        let parsed = parse_mixed_links(&g.add_links_draft);
        let non_magnet_types: Vec<DownloadSourceType> = parsed
            .iter()
            .map(|l| detect_source_type(l))
            .filter(|t| *t != DownloadSourceType::Magnet)
            .collect();
        let http_count = non_magnet_types
            .iter()
            .filter(|t| **t == DownloadSourceType::Http)
            .count();
        let magnet_count = g.staged_torrents.iter().filter(|p| p.is_magnet).count();
        let torrent_count = non_magnet_types
            .iter()
            .filter(|t| **t == DownloadSourceType::Torrent)
            .count()
            + g.staged_torrents.iter().filter(|p| !p.is_magnet).count();
        let total_detected = http_count + magnet_count + torrent_count;
        app_state.set_add_detected_count(total_detected as i32);
        let summary_text = if total_detected == 0 {
            strings.links_summary_empty.to_string()
        } else {
            format!(
                "{} {} \u{00B7} {} HTTP \u{00B7} {} Magnet \u{00B7} {} Torrent",
                total_detected, strings.detected_suffix, http_count, magnet_count, torrent_count
            )
        };
        app_state.set_add_summary_text(SharedString::from(summary_text));

        let staged_models: Vec<StagedTorrentData> = g
            .staged_torrents
            .iter()
            .map(|p| {
                let tracker_summary = if p.trackers.is_empty() {
                    format!("{}: {}", strings.trackers_label, strings.none_label)
                } else {
                    let hosts: Vec<String> = p
                        .trackers
                        .iter()
                        .take(2)
                        .map(|u| {
                            u.split("://")
                                .nth(1)
                                .unwrap_or(u)
                                .split('/')
                                .next()
                                .unwrap_or(u)
                                .to_string()
                        })
                        .collect();
                    let extra = if p.trackers.len() > 2 {
                        format!(" +{}", p.trackers.len() - 2)
                    } else {
                        String::new()
                    };
                    format!(
                        "{} ({}): {}{}",
                        strings.trackers_label,
                        p.trackers.len(),
                        hosts.join(", "),
                        extra
                    )
                };
                let sel_bytes: u64 = p
                    .files
                    .iter()
                    .filter(|f| f.selected)
                    .map(|f| f.size_bytes)
                    .sum();
                let tree_rows = build_torrent_tree_rows(&p.files, &p.key);
                StagedTorrentData {
                    key: SharedString::from(p.key.as_str()),
                    title: SharedString::from(p.title.as_str()),
                    tracker_summary: SharedString::from(tracker_summary),
                    total_size_label: SharedString::from(if p.total_bytes > 0 {
                        format_transfer_bytes(p.total_bytes)
                    } else {
                        String::new()
                    }),
                    is_magnet: p.is_magnet,
                    is_fetching: p.is_fetching_metadata,
                    metadata_error: SharedString::from(
                        p.metadata_error.as_deref().unwrap_or_default(),
                    ),
                    selected_summary: SharedString::from(if !p.files.is_empty() {
                        format!(
                            "{}: {}",
                            strings.selected_size_prefix,
                            format_transfer_bytes(sel_bytes)
                        )
                    } else {
                        String::new()
                    }),
                    has_files: !tree_rows.is_empty(),
                    files: ModelRc::new(VecModel::from(tree_rows)),
                }
            })
            .collect();
        app_state.set_staged_torrents(ModelRc::new(VecModel::from(staged_models)));
    } else if g.active_dialog == 2 {
        if let Some(ref insp_id) = g.inspected_item_id {
            if let Some(item) = all_items.iter().find(|i| &i.id == insp_id) {
                let pct = (item.progress * 100.0).round() as i32;
                app_state.set_details_id(SharedString::from(item.id.as_str()));
                app_state.set_details_title(SharedString::from(item.file_name.as_str()));
                app_state.set_details_subtitle(SharedString::from(format!(
                    "{} \u{00B7} {}",
                    item.source_type.label(),
                    strings.download_status_label(item.status)
                )));
                app_state.set_details_progress(item.progress);
                app_state.set_details_progress_left(SharedString::from(format!(
                    "{} / {} \u{00B7} {}",
                    item.downloaded_label, item.total_label, item.speed_label
                )));
                app_state.set_details_progress_right(SharedString::from(format!("{}%", pct)));
                app_state.set_details_host(SharedString::from(item.source_host.as_str()));
                app_state.set_details_save_path(SharedString::from(item.save_path.as_str()));
                app_state.set_details_source_url(SharedString::from(item.source_url.as_str()));
                let loc_note = strings
                    .localize_status_note(item.status_note.as_deref())
                    .unwrap_or_default();
                app_state.set_details_note(SharedString::from(loc_note));
                let trackers_sum = if item.trackers.is_empty() {
                    strings.none_label.to_string()
                } else {
                    format!("{} ({})", item.trackers.len(), item.trackers[0])
                };
                app_state.set_details_trackers_summary(SharedString::from(trackers_sum));
                app_state.set_details_segments(item.segments);
                app_state.set_details_status(status_to_int(item.status));
                app_state.set_details_is_seeding(item.is_seeding);
                app_state.set_details_is_torrent_or_magnet(
                    item.source_type != DownloadSourceType::Http,
                );
                app_state.set_details_fetching_metadata(
                    g.fetching_details_item_id.as_deref() == Some(item.id.as_str()),
                );
                app_state.set_details_metadata_error(SharedString::from(
                    g.details_metadata_error.as_deref().unwrap_or_default(),
                ));

                let sel_count = item.torrent_files.iter().filter(|f| f.selected).count();
                let sel_bytes: u64 = item
                    .torrent_files
                    .iter()
                    .filter(|f| f.selected)
                    .map(|f| f.size_bytes)
                    .sum();
                app_state.set_details_files_header(SharedString::from(format!(
                    "({}/{})",
                    sel_count,
                    item.torrent_files.len()
                )));
                app_state.set_details_files_size_label(SharedString::from(format!(
                    "{}: {}",
                    strings.selected_size_prefix,
                    format_transfer_bytes(sel_bytes)
                )));
                let tree = build_torrent_tree_rows(&item.torrent_files, &item.id);
                app_state.set_details_torrent_files(ModelRc::new(VecModel::from(tree)));
            }
        }
    } else if g.active_dialog == 3 {
        app_state.set_change_location_subtitle(SharedString::from(format!(
            "{} {} {}",
            strings.change_location_subtitle_prefix,
            g.change_location_target_ids.len(),
            strings.items_label
        )));
        app_state.set_change_location_draft(SharedString::from(
            g.change_location_draft.as_str(),
        ));
    } else if g.active_dialog == 4 {
        app_state.set_edit_trackers_draft(SharedString::from(g.edit_trackers_draft.as_str()));
    } else if g.active_dialog == 5 {
        app_state.set_delete_files_prompt(SharedString::from(format!(
            "{} {} {}",
            strings.delete_files_prompt_prefix,
            g.delete_target_ids.len(),
            strings.delete_files_prompt_suffix
        )));
    } else if g.active_dialog == 6 {
        let preview = snap
            .tasks
            .iter()
            .map(|d| d.task.source_url.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        app_state.set_export_subtitle(SharedString::from(format!(
            "{} {}",
            snap.tasks.len(),
            strings.export_subtitle_suffix
        )));
        app_state.set_export_preview_text(SharedString::from(preview));
    }

    // Active HTTP Prompt
    if let Some(prompt) = snap.pending_prompts.first() {
        match prompt {
            PendingHttpPrompt::AuthRequired {
                task_id,
                file_name,
                host,
                realm,
                is_proxy,
                wrong_credentials,
                previous_username,
                ..
            } => {
                let prev_tid = app_state.get_prompt_task_id().to_string();
                let prev_kind = app_state.get_active_http_prompt_kind();
                app_state.set_active_http_prompt_kind(1);
                app_state.set_prompt_task_id(SharedString::from(task_id.as_str()));
                app_state.set_prompt_title(SharedString::from(if *is_proxy {
                    strings.http_proxy_auth_title
                } else {
                    strings.http_auth_title
                }));
                app_state.set_prompt_subtitle(SharedString::from(format!(
                    "{} {}",
                    strings.http_auth_subtitle_prefix, host
                )));
                app_state.set_prompt_file_name(SharedString::from(file_name.as_str()));
                app_state.set_prompt_host(SharedString::from(host.as_str()));
                app_state.set_prompt_realm(SharedString::from(
                    realm.as_deref().unwrap_or_default(),
                ));
                app_state.set_prompt_wrong_credentials(*wrong_credentials);
                if prev_kind != 1 || prev_tid != *task_id {
                    app_state.set_prompt_username_draft(SharedString::from(
                        previous_username.as_str(),
                    ));
                    app_state.set_prompt_password_draft(SharedString::from(""));
                }
            }
            PendingHttpPrompt::InsecureRedirect {
                task_id,
                file_name,
                from_url,
                to_url,
                ..
            } => {
                app_state.set_active_http_prompt_kind(2);
                app_state.set_prompt_task_id(SharedString::from(task_id.as_str()));
                app_state.set_prompt_file_name(SharedString::from(file_name.as_str()));
                app_state.set_prompt_from_url(SharedString::from(from_url.as_str()));
                app_state.set_prompt_to_url(SharedString::from(to_url.as_str()));
            }
            PendingHttpPrompt::UntrustedSsl {
                task_id,
                file_name,
                host,
                reason,
                cert_sha256,
                cert_issuer,
                ..
            } => {
                app_state.set_active_http_prompt_kind(3);
                app_state.set_prompt_task_id(SharedString::from(task_id.as_str()));
                app_state.set_prompt_file_name(SharedString::from(file_name.as_str()));
                app_state.set_prompt_host(SharedString::from(host.as_str()));
                app_state.set_prompt_ssl_reason(SharedString::from(reason.as_str()));
                app_state.set_prompt_ssl_issuer(SharedString::from(
                    cert_issuer.as_deref().unwrap_or_default(),
                ));
                app_state.set_prompt_ssl_fingerprint(SharedString::from(
                    cert_sha256.as_deref().unwrap_or_default(),
                ));
            }
        }
    } else {
        app_state.set_active_http_prompt_kind(0);
    }

    // Tray updates
    let tray_tip = if active_count > 0 {
        format!(
            "{} - {} {} | \u{2193} {} | \u{2191} {}",
            strings.app_name,
            active_count,
            strings.active_word,
            format_transfer_rate(snap.speed.total_download_bps),
            format_transfer_rate(snap.speed.total_upload_bps)
        )
    } else {
        strings.app_name.to_string()
    };
    tray.set_tray_tooltip(SharedString::from(tray_tip));
    tray.set_show_label(SharedString::from(if g.window_visible {
        strings.tray_hide_window
    } else {
        strings.tray_show_window
    }));
    tray.set_start_all_label(SharedString::from(strings.start_all));
    tray.set_stop_all_label(SharedString::from(strings.stop_all));
    tray.set_exit_label(SharedString::from(strings.exit));
}

fn apply_localized_strings(window: &MainWindow, s: &LocalizedStrings) {
    let target = window.global::<AppStrings>();
    target.set_app_name(SharedString::from(s.app_name));
    target.set_menu_brand_title(SharedString::from(s.menu_brand_title));
    target.set_app_subtitle(SharedString::from(s.app_subtitle));
    target.set_downloads_title(SharedString::from(s.downloads_title));
    target.set_selected_count_suffix(SharedString::from(s.selected_count_suffix));
    target.set_items_label(SharedString::from(s.items_label));
    target.set_select_all(SharedString::from(s.select_all));
    target.set_clear(SharedString::from(s.clear));
    target.set_no_matching_downloads(SharedString::from(s.no_matching_downloads));
    target.set_empty_subtitle(SharedString::from(s.empty_subtitle));
    target.set_show_all_downloads(SharedString::from(s.show_all_downloads));
    target.set_search_placeholder(SharedString::from(s.search_placeholder));
    target.set_tab_download(SharedString::from(s.tab_download));
    target.set_tab_queue(SharedString::from(s.tab_queue));
    target.set_tab_view(SharedString::from(s.tab_view));
    target.set_add(SharedString::from(s.add));
    target.set_add_links_desc(SharedString::from(s.add_links_desc));
    target.set_export_label(SharedString::from(s.export_label));
    target.set_export_desc(SharedString::from(s.export_desc));
    target.set_location(SharedString::from(s.location));
    target.set_location_desc(SharedString::from(s.location_desc));
    target.set_redownload(SharedString::from(s.redownload));
    target.set_recheck(SharedString::from(s.recheck));
    target.set_trackers(SharedString::from(s.trackers));
    target.set_remove(SharedString::from(s.remove));
    target.set_delete_files(SharedString::from(s.delete_files));
    target.set_start(SharedString::from(s.start));
    target.set_force_start(SharedString::from(s.force_start));
    target.set_pause(SharedString::from(s.pause));
    target.set_stop(SharedString::from(s.stop));
    target.set_start_all(SharedString::from(s.start_all));
    target.set_stop_all(SharedString::from(s.stop_all));
    target.set_order(SharedString::from(s.order));
    target.set_filter(SharedString::from(s.filter));
    target.set_sort(SharedString::from(s.sort));
    target.set_search(SharedString::from(s.search));
    target.set_list_view(SharedString::from(s.list_view));
    target.set_grid_view(SharedString::from(s.grid_view));
    target.set_reset(SharedString::from(s.reset));
    target.set_filter_all(SharedString::from(s.filter_all));
    target.set_filter_active(SharedString::from(s.filter_active));
    target.set_filter_paused(SharedString::from(s.filter_paused));
    target.set_filter_completed(SharedString::from(s.filter_completed));
    target.set_filter_failed(SharedString::from(s.filter_failed));
    target.set_sort_order_added(SharedString::from(s.sort_order_added));
    target.set_sort_name(SharedString::from(s.sort_name));
    target.set_sort_size(SharedString::from(s.sort_size));
    target.set_sort_type(SharedString::from(s.sort_type));
    target.set_sort_progress(SharedString::from(s.sort_progress));
    target.set_details(SharedString::from(s.details));
    target.set_retry(SharedString::from(s.retry));
    target.set_start_seeding(SharedString::from(s.start_seeding));
    target.set_stop_seeding(SharedString::from(s.stop_seeding));
    target.set_set_location(SharedString::from(s.set_location));
    target.set_open_folder(SharedString::from(s.open_folder));
    target.set_force_recheck(SharedString::from(s.force_recheck));
    target.set_edit_trackers(SharedString::from(s.edit_trackers));
    target.set_move_to_top(SharedString::from(s.move_to_top));
    target.set_move_to_bottom(SharedString::from(s.move_to_bottom));
    target.set_select(SharedString::from(s.select));
    target.set_deselect(SharedString::from(s.deselect));
    target.set_seeding(SharedString::from(s.seeding));
    target.set_settings(SharedString::from(s.settings));
    target.set_appearance(SharedString::from(s.appearance));
    target.set_scheduler(SharedString::from(s.scheduler));
    target.set_speed_limiter(SharedString::from(s.speed_limiter));
    target.set_speed_monitor(SharedString::from(s.speed_monitor));
    target.set_speed_avg_window(SharedString::from(s.speed_avg_window));
    target.set_speed_scale_label(SharedString::from(s.speed_scale_label));
    target.set_download_folder(SharedString::from(s.download_folder));
    target.set_browse(SharedString::from(s.browse));
    target.set_auto_start_queue(SharedString::from(s.auto_start_queue));
    target.set_minimize_to_tray(SharedString::from(s.minimize_to_tray));
    target.set_language_label(SharedString::from(s.language_label));
    target.set_show_ribbon(SharedString::from(s.show_ribbon));
    target.set_expand_ribbon_label(SharedString::from(s.expand_ribbon_label));
    target.set_auto_hide_ribbon(SharedString::from(s.auto_hide_ribbon));
    target.set_show_status_bar(SharedString::from(s.show_status_bar));
    target.set_show_button_labels(SharedString::from(s.show_button_labels));
    target.set_show_button_icons(SharedString::from(s.show_button_icons));
    target.set_segments(SharedString::from(s.segments));
    target.set_parallel_slots(SharedString::from(s.parallel_slots));
    target.set_theme_label(SharedString::from(s.theme_label));
    target.set_theme_system(SharedString::from(s.theme_system));
    target.set_theme_light(SharedString::from(s.theme_light));
    target.set_theme_dark(SharedString::from(s.theme_dark));
    target.set_accent_color(SharedString::from(s.accent_color));
    target.set_start_time(SharedString::from(s.start_time));
    target.set_end_time(SharedString::from(s.end_time));
    target.set_download_label(SharedString::from(s.download_label));
    target.set_upload_label(SharedString::from(s.upload_label));
    target.set_cap_label(SharedString::from(s.cap_label));
    target.set_exit(SharedString::from(s.exit));
    target.set_developed_by_prefix(SharedString::from(s.developed_by_prefix));
    target.set_studio_name(SharedString::from(s.studio_name));
    target.set_copyright_notice(SharedString::from(s.copyright_notice));
    target.set_add_downloads_title(SharedString::from(s.add_downloads_title));
    target.set_add_downloads_subtitle(SharedString::from(s.add_downloads_subtitle));
    target.set_links_field_label(SharedString::from(s.links_field_label));
    target.set_paste(SharedString::from(s.paste));
    target.set_torrent(SharedString::from(s.torrent));
    target.set_import_file(SharedString::from(s.import_file));
    target.set_queue_action(SharedString::from(s.queue_action));
    target.set_close(SharedString::from(s.close));
    target.set_cancel(SharedString::from(s.cancel));
    target.set_apply(SharedString::from(s.apply));
    target.set_save(SharedString::from(s.save));
    target.set_done(SharedString::from(s.done));
    target.set_copy_all(SharedString::from(s.copy_all));
    target.set_segments_per_file(SharedString::from(s.segments_per_file));
    target.set_host_label(SharedString::from(s.host_label));
    target.set_save_path_label(SharedString::from(s.save_path_label));
    target.set_source_label(SharedString::from(s.source_label));
    target.set_note_label(SharedString::from(s.note_label));
    target.set_trackers_label(SharedString::from(s.trackers_label));
    target.set_files_label(SharedString::from(s.files_label));
    target.set_select_none(SharedString::from(s.select_none));
    target.set_invert(SharedString::from(s.invert));
    target.set_change_location_title(SharedString::from(s.change_location_title));
    target.set_folder_path_label(SharedString::from(s.folder_path_label));
    target.set_browse_device_folder(SharedString::from(s.browse_device_folder));
    target.set_edit_trackers_title(SharedString::from(s.edit_trackers_title));
    target.set_edit_trackers_subtitle(SharedString::from(s.edit_trackers_subtitle));
    target.set_announce_urls_label(SharedString::from(s.announce_urls_label));
    target.set_delete_files_title(SharedString::from(s.delete_files_title));
    target.set_delete_files_subtitle(SharedString::from(s.delete_files_subtitle));
    target.set_export_queue_title(SharedString::from(s.export_queue_title));
    target.set_queue_empty(SharedString::from(s.queue_empty));
    target.set_fetching_metadata(SharedString::from(s.fetching_metadata));
    target.set_metadata_unavailable(SharedString::from(s.metadata_unavailable));
    target.set_queued_torrents_header(SharedString::from(s.queued_torrents_header));
    target.set_http_realm_prefix(SharedString::from(s.http_realm_prefix));
    target.set_http_username_label(SharedString::from(s.http_username_label));
    target.set_http_username_placeholder(SharedString::from(s.http_username_placeholder));
    target.set_http_password_label(SharedString::from(s.http_password_label));
    target.set_http_password_placeholder(SharedString::from(s.http_password_placeholder));
    target.set_http_auth_wrong_credentials(SharedString::from(s.http_auth_wrong_credentials));
    target.set_http_sign_in_download(SharedString::from(s.http_sign_in_download));
    target.set_unsafe_redirect_title(SharedString::from(s.unsafe_redirect_title));
    target.set_unsafe_redirect_subtitle(SharedString::from(s.unsafe_redirect_subtitle));
    target.set_unsafe_redirect_description(SharedString::from(s.unsafe_redirect_description));
    target.set_unsafe_redirect_from_label(SharedString::from(s.unsafe_redirect_from_label));
    target.set_unsafe_redirect_to_label(SharedString::from(s.unsafe_redirect_to_label));
    target.set_untrusted_ssl_title(SharedString::from(s.untrusted_ssl_title));
    target.set_untrusted_ssl_subtitle(SharedString::from(s.untrusted_ssl_subtitle));
    target.set_untrusted_ssl_description(SharedString::from(s.untrusted_ssl_description));
    target.set_ssl_reason_label(SharedString::from(s.ssl_reason_label));
    target.set_ssl_issuer_label(SharedString::from(s.ssl_issuer_label));
    target.set_ssl_fingerprint_label(SharedString::from(s.ssl_fingerprint_label));
    target.set_continue_anyway(SharedString::from(s.continue_anyway));
}

fn to_ui_item(
    details: &DownloadTaskWithDetails,
    live: Option<&LiveTransferMetrics>,
    strings: &LocalizedStrings,
) -> UiItemView {
    let entity = &details.task;
    let dl_bytes = live.map(|l| l.downloaded_bytes).unwrap_or(entity.downloaded_bytes);
    let total_bytes = live.map(|l| l.total_bytes).unwrap_or(entity.total_bytes);
    let progress = if entity.status == DownloadStatus::Completed {
        1.0
    } else if total_bytes > 0 {
        ((dl_bytes as f64) / (total_bytes as f64)).clamp(0.0, 1.0) as f32
    } else {
        0.0
    };
    let dl_speed = live.map(|l| l.download_speed_bps).unwrap_or(0);
    let ul_speed = live.map(|l| l.upload_speed_bps).unwrap_or(0);

    let speed_label = if entity.status == DownloadStatus::Completed && entity.is_seeding {
        format!("\u{2191} {}", format_transfer_rate(ul_speed))
    } else if entity.status == DownloadStatus::Downloading {
        format_transfer_rate(dl_speed)
    } else {
        "0 B/s".to_string()
    };

    let eta_label = if entity.status == DownloadStatus::Completed && entity.is_seeding {
        if entity.force_started {
            "Seeding (Force)".to_string()
        } else {
            strings.seeding.to_string()
        }
    } else if entity.status == DownloadStatus::Completed {
        strings.status_completed.to_string()
    } else if entity.status == DownloadStatus::Downloading && total_bytes > 0 {
        format_eta_seconds(total_bytes.saturating_sub(dl_bytes), dl_speed)
    } else {
        strings.download_status_label(entity.status).to_string()
    };

    UiItemView {
        id: entity.id.clone(),
        file_name: entity.file_name.clone(),
        source_host: entity.source_host.clone(),
        source_url: entity.source_url.clone(),
        save_path: entity.save_path.clone(),
        source_type: entity.source_type,
        status: entity.status,
        downloaded_label: format_transfer_bytes(dl_bytes),
        total_label: if total_bytes > 0 {
            format_transfer_bytes(total_bytes)
        } else {
            "-".to_string()
        },
        total_bytes_approx: total_bytes,
        progress,
        speed_label,
        eta_label,
        segments: entity.segments,
        trackers: entity.trackers.clone(),
        torrent_files: details.torrent_files.clone(),
        is_seeding: entity.is_seeding,
        force_started: entity.force_started,
        status_note: live
            .and_then(|l| l.note.clone())
            .or_else(|| entity.status_note.clone()),
    }
}

fn compute_visible_items(
    snap: &crate::engine::EngineStateSnapshot,
    settings: &AppSettings,
    search_query: &str,
) -> Vec<UiItemView> {
    let strings = strings_for(settings.language);
    let q = search_query.trim().to_ascii_lowercase();
    let mut filtered: Vec<UiItemView> = snap
        .tasks
        .iter()
        .map(|d| to_ui_item(d, snap.speed.per_task.get(&d.task.id), strings))
        .filter(|item| {
            let status_match = match settings.status_filter {
                StatusFilter::All => true,
                StatusFilter::Active => {
                    item.status == DownloadStatus::Downloading || item.is_seeding
                }
                StatusFilter::Paused => matches!(
                    item.status,
                    DownloadStatus::Paused | DownloadStatus::Stopped | DownloadStatus::Queued
                ),
                StatusFilter::Completed => item.status == DownloadStatus::Completed,
                StatusFilter::Failed => item.status == DownloadStatus::Failed,
            };
            let search_match = q.is_empty()
                || item.file_name.to_ascii_lowercase().contains(&q)
                || item.source_host.to_ascii_lowercase().contains(&q)
                || item.source_type.label().to_ascii_lowercase().contains(&q);
            status_match && search_match
        })
        .collect();

    match settings.sort_option {
        SortOption::DateAdded => {}
        SortOption::Name => filtered.sort_by_key(|i| i.file_name.to_ascii_lowercase()),
        SortOption::Size => filtered.sort_by(|a, b| b.total_bytes_approx.cmp(&a.total_bytes_approx)),
        SortOption::Type => filtered.sort_by(|a, b| {
            a.source_type
                .as_str()
                .cmp(b.source_type.as_str())
                .then_with(|| {
                    a.file_name
                        .to_ascii_lowercase()
                        .cmp(&b.file_name.to_ascii_lowercase())
                })
        }),
        SortOption::Progress => filtered.sort_by(|a, b| {
            b.progress
                .partial_cmp(&a.progress)
                .unwrap_or(std::cmp::Ordering::Equal)
        }),
    }
    filtered
}

fn status_to_int(s: DownloadStatus) -> i32 {
    match s {
        DownloadStatus::Downloading => 0,
        DownloadStatus::Paused => 1,
        DownloadStatus::Stopped => 2,
        DownloadStatus::Queued => 3,
        DownloadStatus::Completed => 4,
        DownloadStatus::Failed => 5,
    }
}

fn to_slint_row(item: &UiItemView, selected: bool, strings: &LocalizedStrings) -> DownloadRowData {
    let pct = (item.progress * 100.0).round() as i32;
    let loc_note = strings.localize_status_note(item.status_note.as_deref());

    let transfer_summary = if let Some(note) = loc_note.filter(|_| item.status == DownloadStatus::Failed) {
        note.to_string()
    } else if item.status == DownloadStatus::Downloading && item.force_started {
        format!(
            "{} / {} \u{00B7} {} \u{00B7} {}",
            item.downloaded_label, item.total_label, item.speed_label, strings.force_tag
        )
    } else if item.status == DownloadStatus::Downloading {
        format!(
            "{} / {} \u{00B7} {} \u{00B7} {}",
            item.downloaded_label, item.total_label, item.speed_label, item.eta_label
        )
    } else if item.status == DownloadStatus::Paused {
        format!(
            "{} / {} \u{00B7} {} \u{00B7} {}",
            item.downloaded_label, item.total_label, item.speed_label, strings.status_paused
        )
    } else if item.status == DownloadStatus::Stopped {
        format!(
            "{} / {} \u{00B7} {}",
            item.downloaded_label, item.total_label, strings.stopped_tag
        )
    } else if item.status == DownloadStatus::Queued {
        if let Some(note) = loc_note.filter(|n| !n.trim().is_empty()) {
            format!("{} \u{00B7} {}", item.total_label, note)
        } else {
            format!(
                "{} \u{00B7} {} \u{00B7} {}",
                item.total_label,
                item.source_type.label(),
                strings.status_queued
            )
        }
    } else if item.status == DownloadStatus::Completed && item.is_seeding {
        format!(
            "{} \u{00B7} {} \u{00B7} {}",
            item.total_label, item.speed_label, strings.seeding
        )
    } else if item.status == DownloadStatus::Completed {
        loc_note
            .map(|n| n.to_string())
            .unwrap_or_else(|| format!("{} \u{00B7} {}", item.total_label, item.source_type.label()))
    } else {
        format!(
            "{} / {} \u{00B7} {}",
            item.downloaded_label, item.total_label, strings.status_failed
        )
    };

    let grid_status_summary = if item.status == DownloadStatus::Downloading || item.is_seeding {
        item.speed_label.clone()
    } else if item.status == DownloadStatus::Queued {
        loc_note
            .filter(|n| !n.trim().is_empty())
            .unwrap_or_else(|| strings.download_status_label(item.status))
            .to_string()
    } else {
        strings.download_status_label(item.status).to_string()
    };

    let lower = item.file_name.to_ascii_lowercase();
    let icon_kind = if item.source_type == DownloadSourceType::Magnet {
        1
    } else if item.source_type == DownloadSourceType::Torrent {
        2
    } else if lower.ends_with(".zip")
        || lower.ends_with(".tar.zst")
        || lower.ends_with(".tar.gz")
        || lower.ends_with(".7z")
    {
        3
    } else if lower.ends_with(".mkv") || lower.ends_with(".mp4") || lower.ends_with(".flac") {
        4
    } else if lower.ends_with(".pdf") || lower.ends_with(".md") || lower.ends_with(".txt") {
        5
    } else {
        0
    };

    DownloadRowData {
        id: SharedString::from(item.id.as_str()),
        file_name: SharedString::from(item.file_name.as_str()),
        source_host: SharedString::from(item.source_host.as_str()),
        source_url: SharedString::from(item.source_url.as_str()),
        save_path: SharedString::from(item.save_path.as_str()),
        source_type: match item.source_type {
            DownloadSourceType::Http => 0,
            DownloadSourceType::Torrent => 1,
            DownloadSourceType::Magnet => 2,
        },
        source_type_label: SharedString::from(item.source_type.label()),
        status: status_to_int(item.status),
        status_label: SharedString::from(strings.download_status_label(item.status)),
        downloaded_label: SharedString::from(item.downloaded_label.as_str()),
        total_label: SharedString::from(item.total_label.as_str()),
        progress: item.progress,
        percent_label: SharedString::from(format!("{}%", pct)),
        speed_label: SharedString::from(item.speed_label.as_str()),
        eta_label: SharedString::from(item.eta_label.as_str()),
        transfer_summary: SharedString::from(transfer_summary),
        grid_status_summary: SharedString::from(grid_status_summary),
        segments: item.segments,
        is_seeding: item.is_seeding,
        force_started: item.force_started,
        status_note: SharedString::from(loc_note.unwrap_or_default()),
        selected,
        is_torrent_or_magnet: item.source_type != DownloadSourceType::Http,
        icon_kind,
    }
}

fn build_torrent_tree_rows(files: &[TorrentFileItem], key_prefix: &str) -> Vec<TorrentTreeRowData> {
    if files.is_empty() {
        return Vec::new();
    }
    let mut rows = Vec::new();
    let mut emitted_folders: HashSet<String> = HashSet::new();

    for file in files {
        let parts: Vec<&str> = file
            .relative_path
            .split('/')
            .filter(|s| !s.is_empty())
            .collect();
        if parts.is_empty() {
            continue;
        }
        for depth in 0..(parts.len().saturating_sub(1)) {
            let folder_path = parts[..=depth].join("/");
            if emitted_folders.insert(folder_path.clone()) {
                let prefix = format!("{}/", folder_path);
                let descendants: Vec<&TorrentFileItem> = files
                    .iter()
                    .filter(|f| f.relative_path.starts_with(&prefix))
                    .collect();
                let all_sel = !descendants.is_empty() && descendants.iter().all(|f| f.selected);
                let any_sel = descendants.iter().any(|f| f.selected);
                rows.push(TorrentTreeRowData {
                    id: SharedString::from(format!("dir:{}", folder_path)),
                    is_folder: true,
                    folder_path: SharedString::from(folder_path),
                    name: SharedString::from(parts[depth]),
                    depth: depth as i32,
                    selected: all_sel,
                    indeterminate: !all_sel && any_sel,
                    size_or_count_label: SharedString::from(format!("{}", descendants.len())),
                });
            }
        }
        rows.push(TorrentTreeRowData {
            id: SharedString::from(format!("{}:{}", key_prefix, file.file_index)),
            is_folder: false,
            folder_path: SharedString::from(""),
            name: SharedString::from(parts[parts.len() - 1]),
            depth: (parts.len() - 1) as i32,
            selected: file.selected,
            indeterminate: false,
            size_or_count_label: SharedString::from(format_transfer_bytes(file.size_bytes)),
        });
    }
    rows
}

fn build_speed_chart_paths(history: &SpeedMonitorHistory) -> (String, String, String, String) {
    let w = 240.0f64;
    let h = 80.0f64;
    let pad_y = 2.0f64;
    let usable_h = h - 2.0 * pad_y;
    let max_samples = 60usize;
    let points = &history.points;
    if points.is_empty() {
        return (String::new(), String::new(), String::new(), String::new());
    }
    let scale = history.peak_scale_bps.max(1) as f64;
    let count = points.len();
    let step_x = w / ((max_samples - 1) as f64);
    let start_slot = max_samples.saturating_sub(count);

    let x_for = |idx: usize| -> f64 { (((start_slot + idx) as f64) * step_x).clamp(0.0, w) };
    let y_for = |bps: u64| -> f64 {
        let frac = ((bps as f64) / scale).clamp(0.0, 1.0);
        (h - pad_y) - usable_h * frac
    };

    if count == 1 {
        let x0 = (w - step_x).max(0.0);
        let y_dl = y_for(points[0].avg_download_bps);
        let y_ul = y_for(points[0].avg_upload_bps);
        let dl_line = format!("M {:.1} {:.1} L {:.1} {:.1}", x0, y_dl, w, y_dl);
        let dl_fill = format!(
            "M {:.1} {:.1} L {:.1} {:.1} L {:.1} {:.1} L {:.1} {:.1} Z",
            x0, y_dl, w, y_dl, w, h, x0, h
        );
        let ul_line = format!("M {:.1} {:.1} L {:.1} {:.1}", x0, y_ul, w, y_ul);
        let ul_fill = format!(
            "M {:.1} {:.1} L {:.1} {:.1} L {:.1} {:.1} L {:.1} {:.1} Z",
            x0, y_ul, w, y_ul, w, h, x0, h
        );
        return (dl_line, dl_fill, ul_line, ul_fill);
    }

    let mut dl_line = String::new();
    let mut dl_fill = String::new();
    let mut ul_line = String::new();
    let mut ul_fill = String::new();

    for (i, pt) in points.iter().enumerate() {
        let x = x_for(i);
        let y_dl = y_for(pt.avg_download_bps);
        let y_ul = y_for(pt.avg_upload_bps);
        if i == 0 {
            dl_line.push_str(&format!("M {:.1} {:.1}", x, y_dl));
            dl_fill.push_str(&format!("M {:.1} {:.1}", x, y_dl));
            ul_line.push_str(&format!("M {:.1} {:.1}", x, y_ul));
            ul_fill.push_str(&format!("M {:.1} {:.1}", x, y_ul));
        } else {
            dl_line.push_str(&format!(" L {:.1} {:.1}", x, y_dl));
            dl_fill.push_str(&format!(" L {:.1} {:.1}", x, y_dl));
            ul_line.push_str(&format!(" L {:.1} {:.1}", x, y_ul));
            ul_fill.push_str(&format!(" L {:.1} {:.1}", x, y_ul));
        }
    }

    let first_x = x_for(0);
    let last_x = x_for(count - 1);
    dl_fill.push_str(&format!(" L {:.1} {:.1} L {:.1} {:.1} Z", last_x, h, first_x, h));
    ul_fill.push_str(&format!(" L {:.1} {:.1} L {:.1} {:.1} Z", last_x, h, first_x, h));

    (dl_line, dl_fill, ul_line, ul_fill)
}

fn parse_mixed_links(raw_text: &str) -> Vec<String> {
    let mut out = Vec::new();
    for line in raw_text.split(&['\n', '\r', ';'][..]) {
        let trimmed = line.trim();
        if trimmed.to_ascii_lowercase().starts_with("file://") {
            out.push(trimmed.to_string());
        } else {
            for token in trimmed.split_whitespace() {
                let clean = token.trim().trim_matches(',');
                let lower = clean.to_ascii_lowercase();
                if lower.starts_with("http://")
                    || lower.starts_with("https://")
                    || lower.starts_with("magnet:")
                    || lower.starts_with("file://")
                {
                    out.push(clean.to_string());
                }
            }
        }
    }
    out
}

fn detect_source_type(link: &str) -> DownloadSourceType {
    let lower = link.to_ascii_lowercase();
    if lower.starts_with("magnet:") {
        DownloadSourceType::Magnet
    } else if lower.ends_with(".torrent") || lower.contains(".torrent?") {
        DownloadSourceType::Torrent
    } else {
        DownloadSourceType::Http
    }
}

fn magnet_key_for(raw_magnet: &str) -> String {
    if let Some(hash) = extract_magnet_info_hash(raw_magnet) {
        format!("magnet:{}", hash)
    } else {
        format!("magnet:{}", raw_magnet.len())
    }
}

fn extract_display_name(raw: &str, source_type: DownloadSourceType, fallback_index: usize) -> String {
    if source_type == DownloadSourceType::Magnet {
        if let Some(dn) = extract_magnet_display_name(raw) {
            return dn;
        }
        if let Some(hash) = extract_magnet_info_hash(raw) {
            return format!("magnet-{}.torrent", &hash[..hash.len().min(10)]);
        }
        return format!("magnet-transfer-{}", fallback_index);
    }
    let without_query = raw.split('?').next().unwrap_or(raw);
    let seg = without_query.rsplit('/').next().unwrap_or("").trim();
    let decoded = percent_decode_lossy(seg);
    if !decoded.trim().is_empty() {
        decoded
    } else if source_type == DownloadSourceType::Torrent {
        format!("package-{}.torrent", fallback_index)
    } else {
        format!("download-{}.bin", fallback_index)
    }
}

fn extract_source_host(raw: &str, source_type: DownloadSourceType) -> String {
    if source_type == DownloadSourceType::Magnet {
        return "Magnet / DHT Swarm".to_string();
    }
    if raw.starts_with("file://") {
        return "Local .torrent file".to_string();
    }
    let stripped = raw
        .strip_prefix("https://")
        .or_else(|| raw.strip_prefix("http://"))
        .unwrap_or(raw);
    let host = stripped.split('/').next().unwrap_or("").trim();
    if host.is_empty() {
        "direct".to_string()
    } else {
        host.to_string()
    }
}

fn build_app_icon() -> Image {
    let size: u32 = 32;
    let mut buf = SharedPixelBuffer::<Rgba8Pixel>::new(size, size);
    let pixels = buf.make_mut_slice();
    let bg = Rgba8Pixel {
        r: 41,
        g: 42,
        b: 41,
        a: 255,
    };
    let fg = Rgba8Pixel {
        r: 228,
        g: 228,
        b: 224,
        a: 255,
    };
    let clear = Rgba8Pixel {
        r: 0,
        g: 0,
        b: 0,
        a: 0,
    };

    for y in 0..size {
        for x in 0..size {
            let fx = (x as f32) + 0.5 - 16.0;
            let fy = (y as f32) + 0.5 - 16.0;
            let r2 = fx * fx + fy * fy;
            let idx = (y * size + x) as usize;
            if r2 > 15.2 * 15.2 {
                pixels[idx] = clear;
            } else {
                // Cloud arc ring + downward arrow inside circular granite badge
                let cloud_top = ((fx * fx + (fy + 2.5) * (fy + 2.5)).sqrt() - 6.8).abs() < 1.35 && fy <= 0.5;
                let cloud_left = ((fx + 5.8).powi(2) + (fy - 2.2).powi(2)).sqrt();
                let cloud_right = ((fx - 5.8).powi(2) + (fy - 2.2).powi(2)).sqrt();
                let side_lobes = ((cloud_left - 4.2).abs() < 1.3 && fx <= -3.5)
                    || ((cloud_right - 4.2).abs() < 1.3 && fx >= 3.5);
                let arrow_shaft = fx.abs() <= 1.35 && fy >= -2.5 && fy <= 7.2;
                let arrow_head = fy >= 3.5 && fy <= 8.5 && fx.abs() <= (8.5 - fy + 1.2);
                if cloud_top || side_lobes || arrow_shaft || arrow_head {
                    pixels[idx] = fg;
                } else {
                    pixels[idx] = bg;
                }
            }
        }
    }
    Image::from_rgba8(buf)
}
