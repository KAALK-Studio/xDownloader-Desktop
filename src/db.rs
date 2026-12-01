use crate::models::{
    AccentColor, AppLanguage, AppSettings, DownloadSegment, DownloadSourceType, DownloadStatus,
    DownloadTask, DownloadTaskWithDetails, LayoutMode, QueueOrderOption, RibbonState, SortOption,
    SpeedUnit, StatusFilter, ThemeMode, TorrentFileItem,
};
use crate::storage;
use rusqlite::{params, Connection, OptionalExtension};
use std::sync::{Arc, Mutex};

#[derive(Clone)]
pub struct Database {
    conn: Arc<Mutex<Connection>>,
}

impl Database {
    pub fn open() -> Result<Self, rusqlite::Error> {
        let path = storage::db_file_path();
        let conn = Connection::open(path)?;
        conn.execute_batch(
            "
            PRAGMA foreign_keys = ON;
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;

            CREATE TABLE IF NOT EXISTS download_tasks (
                id TEXT PRIMARY KEY NOT NULL,
                sort_order INTEGER NOT NULL,
                file_name TEXT NOT NULL,
                source_host TEXT NOT NULL,
                source_url TEXT NOT NULL,
                source_type TEXT NOT NULL,
                status TEXT NOT NULL,
                save_path TEXT NOT NULL,
                downloaded_bytes INTEGER NOT NULL DEFAULT 0,
                total_bytes INTEGER NOT NULL DEFAULT 0,
                segments INTEGER NOT NULL DEFAULT 8,
                accept_ranges INTEGER NOT NULL DEFAULT 0,
                e_tag TEXT,
                last_modified TEXT,
                trackers_json TEXT NOT NULL DEFAULT '[]',
                info_hash TEXT,
                torrent_file_path TEXT,
                exported_paths_json TEXT NOT NULL DEFAULT '[]',
                is_seeding INTEGER NOT NULL DEFAULT 0,
                force_started INTEGER NOT NULL DEFAULT 0,
                status_note TEXT,
                created_at_ms INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS download_segments (
                pk INTEGER PRIMARY KEY AUTOINCREMENT,
                task_id TEXT NOT NULL,
                segment_index INTEGER NOT NULL,
                start_byte INTEGER NOT NULL,
                end_byte INTEGER NOT NULL,
                downloaded_bytes INTEGER NOT NULL DEFAULT 0,
                completed INTEGER NOT NULL DEFAULT 0,
                FOREIGN KEY (task_id) REFERENCES download_tasks(id) ON DELETE CASCADE
            );

            CREATE INDEX IF NOT EXISTS idx_download_segments_task ON download_segments(task_id);

            CREATE TABLE IF NOT EXISTS torrent_files (
                pk INTEGER PRIMARY KEY AUTOINCREMENT,
                task_id TEXT NOT NULL,
                file_index INTEGER NOT NULL,
                relative_path TEXT NOT NULL,
                size_bytes INTEGER NOT NULL,
                downloaded_bytes INTEGER NOT NULL DEFAULT 0,
                selected INTEGER NOT NULL DEFAULT 1,
                FOREIGN KEY (task_id) REFERENCES download_tasks(id) ON DELETE CASCADE
            );

            CREATE INDEX IF NOT EXISTS idx_torrent_files_task ON torrent_files(task_id);

            CREATE TABLE IF NOT EXISTS app_settings (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                theme_mode TEXT NOT NULL,
                accent TEXT NOT NULL,
                language TEXT NOT NULL,
                show_ribbon INTEGER NOT NULL,
                auto_hide_ribbon INTEGER NOT NULL,
                ribbon_state TEXT NOT NULL,
                show_status_bar INTEGER NOT NULL,
                show_button_labels INTEGER NOT NULL,
                show_button_icons INTEGER NOT NULL,
                minimize_to_tray INTEGER NOT NULL,
                status_filter TEXT NOT NULL,
                sort_option TEXT NOT NULL,
                layout_mode TEXT NOT NULL,
                queue_order TEXT NOT NULL,
                default_download_folder TEXT NOT NULL,
                max_concurrent INTEGER NOT NULL,
                default_segments INTEGER NOT NULL,
                auto_start_queue INTEGER NOT NULL,
                scheduler_enabled INTEGER NOT NULL,
                schedule_start_hour INTEGER NOT NULL,
                schedule_start_minute INTEGER NOT NULL,
                schedule_end_hour INTEGER NOT NULL,
                schedule_end_minute INTEGER NOT NULL,
                speed_limiter_enabled INTEGER NOT NULL,
                download_limit_value INTEGER NOT NULL,
                download_limit_unit TEXT NOT NULL,
                upload_limit_value INTEGER NOT NULL,
                upload_limit_unit TEXT NOT NULL
            );
            ",
        )?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    pub fn get_all_tasks(&self) -> Vec<DownloadTaskWithDetails> {
        let guard = match self.conn.lock() {
            Ok(g) => g,
            Err(_) => return Vec::new(),
        };
        let tasks = Self::query_tasks_locked(&guard);
        tasks
            .into_iter()
            .map(|task| {
                let segments = Self::query_segments_locked(&guard, &task.id);
                let torrent_files = Self::query_torrent_files_locked(&guard, &task.id);
                DownloadTaskWithDetails {
                    task,
                    segments,
                    torrent_files,
                }
            })
            .collect()
    }

    pub fn get_task(&self, id: &str) -> Option<DownloadTask> {
        let guard = self.conn.lock().ok()?;
        Self::query_single_task_locked(&guard, id)
    }

    pub fn upsert_task(&self, task: &DownloadTask) {
        if let Ok(guard) = self.conn.lock() {
            let _ = Self::upsert_task_locked(&guard, task);
        }
    }

    pub fn upsert_tasks(&self, tasks: &[DownloadTask]) {
        if tasks.is_empty() {
            return;
        }
        if let Ok(mut guard) = self.conn.lock() {
            if let Ok(tx) = guard.transaction() {
                for task in tasks {
                    let _ = Self::upsert_task_locked(&tx, task);
                }
                let _ = tx.commit();
            }
        }
    }

    pub fn delete_tasks_by_ids(&self, ids: &[String]) {
        if ids.is_empty() {
            return;
        }
        if let Ok(mut guard) = self.conn.lock() {
            if let Ok(tx) = guard.transaction() {
                for id in ids {
                    let _ = tx.execute("DELETE FROM download_tasks WHERE id = ?1", params![id]);
                }
                let _ = tx.commit();
            }
        }
    }

    pub fn get_segments(&self, task_id: &str) -> Vec<DownloadSegment> {
        let guard = match self.conn.lock() {
            Ok(g) => g,
            Err(_) => return Vec::new(),
        };
        Self::query_segments_locked(&guard, task_id)
    }

    pub fn replace_segments(&self, task_id: &str, segments: &[DownloadSegment]) {
        if let Ok(mut guard) = self.conn.lock() {
            if let Ok(tx) = guard.transaction() {
                let _ = tx.execute(
                    "DELETE FROM download_segments WHERE task_id = ?1",
                    params![task_id],
                );
                let exists: bool = tx
                    .query_row(
                        "SELECT 1 FROM download_tasks WHERE id = ?1",
                        params![task_id],
                        |_| Ok(true),
                    )
                    .optional()
                    .ok()
                    .flatten()
                    .unwrap_or(false);
                if exists {
                    for seg in segments {
                        let _ = tx.execute(
                            "INSERT INTO download_segments (task_id, segment_index, start_byte, end_byte, downloaded_bytes, completed)
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                            params![
                                task_id,
                                seg.segment_index,
                                seg.start_byte as i64,
                                seg.end_byte,
                                seg.downloaded_bytes as i64,
                                if seg.completed { 1 } else { 0 }
                            ],
                        );
                    }
                }
                let _ = tx.commit();
            }
        }
    }

    pub fn get_torrent_files(&self, task_id: &str) -> Vec<TorrentFileItem> {
        let guard = match self.conn.lock() {
            Ok(g) => g,
            Err(_) => return Vec::new(),
        };
        Self::query_torrent_files_locked(&guard, task_id)
    }

    pub fn replace_torrent_files(&self, task_id: &str, files: &[TorrentFileItem]) {
        if let Ok(mut guard) = self.conn.lock() {
            if let Ok(tx) = guard.transaction() {
                let _ = tx.execute(
                    "DELETE FROM torrent_files WHERE task_id = ?1",
                    params![task_id],
                );
                let exists: bool = tx
                    .query_row(
                        "SELECT 1 FROM download_tasks WHERE id = ?1",
                        params![task_id],
                        |_| Ok(true),
                    )
                    .optional()
                    .ok()
                    .flatten()
                    .unwrap_or(false);
                if exists {
                    for f in files {
                        let _ = tx.execute(
                            "INSERT INTO torrent_files (task_id, file_index, relative_path, size_bytes, downloaded_bytes, selected)
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                            params![
                                task_id,
                                f.file_index as i64,
                                f.relative_path,
                                f.size_bytes as i64,
                                f.downloaded_bytes as i64,
                                if f.selected { 1 } else { 0 }
                            ],
                        );
                    }
                }
                let _ = tx.commit();
            }
        }
    }

    pub fn update_task_status(
        &self,
        id: &str,
        status: DownloadStatus,
        is_seeding: bool,
        force_started: bool,
        note: Option<&str>,
    ) {
        if let Ok(guard) = self.conn.lock() {
            let _ = guard.execute(
                "UPDATE download_tasks SET status = ?1, is_seeding = ?2, force_started = ?3, status_note = ?4 WHERE id = ?5",
                params![
                    status.as_str(),
                    if is_seeding { 1 } else { 0 },
                    if force_started { 1 } else { 0 },
                    note,
                    id
                ],
            );
        }
    }

    pub fn update_task_progress(
        &self,
        id: &str,
        downloaded_bytes: u64,
        total_bytes: u64,
        status_note: Option<&str>,
    ) {
        if let Ok(guard) = self.conn.lock() {
            let _ = guard.execute(
                "UPDATE download_tasks SET downloaded_bytes = ?1, total_bytes = ?2, status_note = ?3 WHERE id = ?4",
                params![downloaded_bytes as i64, total_bytes as i64, status_note, id],
            );
        }
    }

    pub fn update_task_total_bytes(&self, id: &str, total_bytes: u64) {
        if let Ok(guard) = self.conn.lock() {
            let _ = guard.execute(
                "UPDATE download_tasks SET total_bytes = ?1 WHERE id = ?2",
                params![total_bytes as i64, id],
            );
        }
    }

    pub fn update_task_trackers(&self, id: &str, trackers: &[String]) {
        let json = serde_json::to_string(trackers).unwrap_or_else(|_| "[]".to_string());
        if let Ok(guard) = self.conn.lock() {
            let _ = guard.execute(
                "UPDATE download_tasks SET trackers_json = ?1 WHERE id = ?2",
                params![json, id],
            );
        }
    }

    pub fn update_task_segments(&self, id: &str, segments: i32) {
        if let Ok(guard) = self.conn.lock() {
            let _ = guard.execute(
                "UPDATE download_tasks SET segments = ?1 WHERE id = ?2",
                params![segments.clamp(1, 32), id],
            );
        }
    }

    pub fn update_task_location(&self, id: &str, save_path: &str) {
        if let Ok(guard) = self.conn.lock() {
            let _ = guard.execute(
                "UPDATE download_tasks SET save_path = ?1 WHERE id = ?2",
                params![save_path, id],
            );
        }
    }

    pub fn reorder_tasks(&self, ordered_ids: &[String]) {
        if let Ok(mut guard) = self.conn.lock() {
            if let Ok(tx) = guard.transaction() {
                for (idx, id) in ordered_ids.iter().enumerate() {
                    let _ = tx.execute(
                        "UPDATE download_tasks SET sort_order = ?1 WHERE id = ?2",
                        params![idx as i32, id],
                    );
                }
                let _ = tx.commit();
            }
        }
    }

    pub fn get_settings(&self) -> AppSettings {
        let guard = match self.conn.lock() {
            Ok(g) => g,
            Err(_) => return AppSettings::default(),
        };
        let row = guard
            .query_row(
                "SELECT theme_mode, accent, language, show_ribbon, auto_hide_ribbon, ribbon_state,
                        show_status_bar, show_button_labels, show_button_icons, minimize_to_tray,
                        status_filter, sort_option, layout_mode, queue_order,
                        default_download_folder, max_concurrent, default_segments,
                        auto_start_queue, scheduler_enabled, schedule_start_hour,
                        schedule_start_minute, schedule_end_hour, schedule_end_minute,
                        speed_limiter_enabled, download_limit_value, download_limit_unit,
                        upload_limit_value, upload_limit_unit
                 FROM app_settings WHERE id = 1",
                [],
                |r| {
                    let theme_str: String = r.get(0)?;
                    let accent_str: String = r.get(1)?;
                    let lang_str: String = r.get(2)?;
                    let ribbon_str: String = r.get(5)?;
                    let filter_str: String = r.get(10)?;
                    let sort_str: String = r.get(11)?;
                    let layout_str: String = r.get(12)?;
                    let queue_str: String = r.get(13)?;
                    let dl_unit_str: String = r.get(25)?;
                    let ul_unit_str: String = r.get(27)?;
                    Ok(AppSettings {
                        theme_mode: ThemeMode::from_str(&theme_str),
                        accent: AccentColor::from_str(&accent_str),
                        language: AppLanguage::from_str(&lang_str),
                        show_ribbon: r.get::<_, i32>(3)? != 0,
                        auto_hide_ribbon: r.get::<_, i32>(4)? != 0,
                        ribbon_state: RibbonState::from_str(&ribbon_str),
                        show_status_bar: r.get::<_, i32>(6)? != 0,
                        show_button_labels: r.get::<_, i32>(7)? != 0,
                        show_button_icons: r.get::<_, i32>(8)? != 0,
                        minimize_to_tray: r.get::<_, i32>(9)? != 0,
                        status_filter: StatusFilter::from_str(&filter_str),
                        sort_option: SortOption::from_str(&sort_str),
                        layout_mode: LayoutMode::from_str(&layout_str),
                        queue_order: QueueOrderOption::from_str(&queue_str),
                        default_download_folder: r.get(14)?,
                        max_concurrent: r.get(15)?,
                        default_segments: r.get(16)?,
                        auto_start_queue: r.get::<_, i32>(17)? != 0,
                        scheduler_enabled: r.get::<_, i32>(18)? != 0,
                        schedule_start_hour: r.get(19)?,
                        schedule_start_minute: r.get(20)?,
                        schedule_end_hour: r.get(21)?,
                        schedule_end_minute: r.get(22)?,
                        speed_limiter_enabled: r.get::<_, i32>(23)? != 0,
                        download_limit_value: r.get(24)?,
                        download_limit_unit: SpeedUnit::from_str(&dl_unit_str),
                        upload_limit_value: r.get(26)?,
                        upload_limit_unit: SpeedUnit::from_str(&ul_unit_str),
                    })
                },
            )
            .optional()
            .ok()
            .flatten();

        row.unwrap_or_default()
    }

    pub fn save_settings(&self, s: &AppSettings) {
        if let Ok(guard) = self.conn.lock() {
            let _ = guard.execute(
                "INSERT INTO app_settings (
                    id, theme_mode, accent, language, show_ribbon, auto_hide_ribbon, ribbon_state,
                    show_status_bar, show_button_labels, show_button_icons, minimize_to_tray,
                    status_filter, sort_option, layout_mode, queue_order,
                    default_download_folder, max_concurrent, default_segments,
                    auto_start_queue, scheduler_enabled, schedule_start_hour,
                    schedule_start_minute, schedule_end_hour, schedule_end_minute,
                    speed_limiter_enabled, download_limit_value, download_limit_unit,
                    upload_limit_value, upload_limit_unit
                ) VALUES (
                    1, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14,
                    ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, ?27, ?28
                )
                ON CONFLICT(id) DO UPDATE SET
                    theme_mode = excluded.theme_mode,
                    accent = excluded.accent,
                    language = excluded.language,
                    show_ribbon = excluded.show_ribbon,
                    auto_hide_ribbon = excluded.auto_hide_ribbon,
                    ribbon_state = excluded.ribbon_state,
                    show_status_bar = excluded.show_status_bar,
                    show_button_labels = excluded.show_button_labels,
                    show_button_icons = excluded.show_button_icons,
                    minimize_to_tray = excluded.minimize_to_tray,
                    status_filter = excluded.status_filter,
                    sort_option = excluded.sort_option,
                    layout_mode = excluded.layout_mode,
                    queue_order = excluded.queue_order,
                    default_download_folder = excluded.default_download_folder,
                    max_concurrent = excluded.max_concurrent,
                    default_segments = excluded.default_segments,
                    auto_start_queue = excluded.auto_start_queue,
                    scheduler_enabled = excluded.scheduler_enabled,
                    schedule_start_hour = excluded.schedule_start_hour,
                    schedule_start_minute = excluded.schedule_start_minute,
                    schedule_end_hour = excluded.schedule_end_hour,
                    schedule_end_minute = excluded.schedule_end_minute,
                    speed_limiter_enabled = excluded.speed_limiter_enabled,
                    download_limit_value = excluded.download_limit_value,
                    download_limit_unit = excluded.download_limit_unit,
                    upload_limit_value = excluded.upload_limit_value,
                    upload_limit_unit = excluded.upload_limit_unit",
                params![
                    s.theme_mode.as_str(),
                    s.accent.as_str(),
                    s.language.as_str(),
                    if s.show_ribbon { 1 } else { 0 },
                    if s.auto_hide_ribbon { 1 } else { 0 },
                    s.ribbon_state.as_str(),
                    if s.show_status_bar { 1 } else { 0 },
                    if s.show_button_labels { 1 } else { 0 },
                    if s.show_button_icons { 1 } else { 0 },
                    if s.minimize_to_tray { 1 } else { 0 },
                    s.status_filter.as_str(),
                    s.sort_option.as_str(),
                    s.layout_mode.as_str(),
                    s.queue_order.as_str(),
                    s.default_download_folder,
                    s.max_concurrent,
                    s.default_segments,
                    if s.auto_start_queue { 1 } else { 0 },
                    if s.scheduler_enabled { 1 } else { 0 },
                    s.schedule_start_hour,
                    s.schedule_start_minute,
                    s.schedule_end_hour,
                    s.schedule_end_minute,
                    if s.speed_limiter_enabled { 1 } else { 0 },
                    s.download_limit_value,
                    s.download_limit_unit.as_str(),
                    s.upload_limit_value,
                    s.upload_limit_unit.as_str(),
                ],
            );
        }
    }

    fn upsert_task_locked(conn: &Connection, task: &DownloadTask) -> Result<(), rusqlite::Error> {
        let trackers_json =
            serde_json::to_string(&task.trackers).unwrap_or_else(|_| "[]".to_string());
        let exported_json =
            serde_json::to_string(&task.exported_paths).unwrap_or_else(|_| "[]".to_string());

        conn.execute(
            "INSERT INTO download_tasks (
                id, sort_order, file_name, source_host, source_url, source_type, status,
                save_path, downloaded_bytes, total_bytes, segments, accept_ranges, e_tag,
                last_modified, trackers_json, info_hash, torrent_file_path, exported_paths_json,
                is_seeding, force_started, status_note, created_at_ms
            ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22
            )
            ON CONFLICT(id) DO UPDATE SET
                sort_order = excluded.sort_order,
                file_name = excluded.file_name,
                source_host = excluded.source_host,
                source_url = excluded.source_url,
                source_type = excluded.source_type,
                status = excluded.status,
                save_path = excluded.save_path,
                downloaded_bytes = excluded.downloaded_bytes,
                total_bytes = excluded.total_bytes,
                segments = excluded.segments,
                accept_ranges = excluded.accept_ranges,
                e_tag = excluded.e_tag,
                last_modified = excluded.last_modified,
                trackers_json = excluded.trackers_json,
                info_hash = excluded.info_hash,
                torrent_file_path = excluded.torrent_file_path,
                exported_paths_json = excluded.exported_paths_json,
                is_seeding = excluded.is_seeding,
                force_started = excluded.force_started,
                status_note = excluded.status_note,
                created_at_ms = excluded.created_at_ms",
            params![
                task.id,
                task.sort_order,
                task.file_name,
                task.source_host,
                task.source_url,
                task.source_type.as_str(),
                task.status.as_str(),
                task.save_path,
                task.downloaded_bytes as i64,
                task.total_bytes as i64,
                task.segments,
                if task.accept_ranges { 1 } else { 0 },
                task.e_tag,
                task.last_modified,
                trackers_json,
                task.info_hash,
                task.torrent_file_path,
                exported_json,
                if task.is_seeding { 1 } else { 0 },
                if task.force_started { 1 } else { 0 },
                task.status_note,
                task.created_at_ms,
            ],
        )?;
        Ok(())
    }

    fn map_task_row(r: &rusqlite::Row<'_>) -> Result<DownloadTask, rusqlite::Error> {
        let source_type_str: String = r.get(5)?;
        let status_str: String = r.get(6)?;
        let trackers_json: String = r.get(14)?;
        let exported_json: String = r.get(17)?;
        let trackers: Vec<String> = serde_json::from_str(&trackers_json).unwrap_or_default();
        let exported_paths: Vec<String> = serde_json::from_str(&exported_json).unwrap_or_default();

        Ok(DownloadTask {
            id: r.get(0)?,
            sort_order: r.get(1)?,
            file_name: r.get(2)?,
            source_host: r.get(3)?,
            source_url: r.get(4)?,
            source_type: DownloadSourceType::from_str(&source_type_str),
            status: DownloadStatus::from_str(&status_str),
            save_path: r.get(7)?,
            downloaded_bytes: r.get::<_, i64>(8)?.max(0) as u64,
            total_bytes: r.get::<_, i64>(9)?.max(0) as u64,
            segments: r.get(10)?,
            accept_ranges: r.get::<_, i32>(11)? != 0,
            e_tag: r.get(12)?,
            last_modified: r.get(13)?,
            trackers,
            info_hash: r.get(15)?,
            torrent_file_path: r.get(16)?,
            exported_paths,
            is_seeding: r.get::<_, i32>(18)? != 0,
            force_started: r.get::<_, i32>(19)? != 0,
            status_note: r.get(20)?,
            created_at_ms: r.get(21)?,
        })
    }

    fn query_tasks_locked(conn: &Connection) -> Vec<DownloadTask> {
        let mut stmt = match conn.prepare(
            "SELECT id, sort_order, file_name, source_host, source_url, source_type, status,
                    save_path, downloaded_bytes, total_bytes, segments, accept_ranges, e_tag,
                    last_modified, trackers_json, info_hash, torrent_file_path, exported_paths_json,
                    is_seeding, force_started, status_note, created_at_ms
             FROM download_tasks
             ORDER BY sort_order ASC, created_at_ms DESC",
        ) {
            Ok(s) => s,
            Err(_) => return Vec::new(),
        };
        let rows = match stmt.query_map([], Self::map_task_row) {
            Ok(r) => r,
            Err(_) => return Vec::new(),
        };
        rows.flatten().collect()
    }

    fn query_single_task_locked(conn: &Connection, id: &str) -> Option<DownloadTask> {
        conn.query_row(
            "SELECT id, sort_order, file_name, source_host, source_url, source_type, status,
                    save_path, downloaded_bytes, total_bytes, segments, accept_ranges, e_tag,
                    last_modified, trackers_json, info_hash, torrent_file_path, exported_paths_json,
                    is_seeding, force_started, status_note, created_at_ms
             FROM download_tasks WHERE id = ?1",
            params![id],
            Self::map_task_row,
        )
        .optional()
        .ok()
        .flatten()
    }

    fn query_segments_locked(conn: &Connection, task_id: &str) -> Vec<DownloadSegment> {
        let mut stmt = match conn.prepare(
            "SELECT task_id, segment_index, start_byte, end_byte, downloaded_bytes, completed
             FROM download_segments
             WHERE task_id = ?1
             ORDER BY segment_index ASC",
        ) {
            Ok(s) => s,
            Err(_) => return Vec::new(),
        };
        let rows = match stmt.query_map(params![task_id], |r| {
            Ok(DownloadSegment {
                task_id: r.get(0)?,
                segment_index: r.get(1)?,
                start_byte: r.get::<_, i64>(2)?.max(0) as u64,
                end_byte: r.get(3)?,
                downloaded_bytes: r.get::<_, i64>(4)?.max(0) as u64,
                completed: r.get::<_, i32>(5)? != 0,
            })
        }) {
            Ok(r) => r,
            Err(_) => return Vec::new(),
        };
        rows.flatten().collect()
    }

    fn query_torrent_files_locked(conn: &Connection, task_id: &str) -> Vec<TorrentFileItem> {
        let mut stmt = match conn.prepare(
            "SELECT task_id, file_index, relative_path, size_bytes, downloaded_bytes, selected
             FROM torrent_files
             WHERE task_id = ?1
             ORDER BY file_index ASC",
        ) {
            Ok(s) => s,
            Err(_) => return Vec::new(),
        };
        let rows = match stmt.query_map(params![task_id], |r| {
            Ok(TorrentFileItem {
                task_id: r.get(0)?,
                file_index: r.get::<_, i64>(1)?.max(0) as usize,
                relative_path: r.get(2)?,
                size_bytes: r.get::<_, i64>(3)?.max(0) as u64,
                downloaded_bytes: r.get::<_, i64>(4)?.max(0) as u64,
                selected: r.get::<_, i32>(5)? != 0,
            })
        }) {
            Ok(r) => r,
            Err(_) => return Vec::new(),
        };
        rows.flatten().collect()
    }
}
