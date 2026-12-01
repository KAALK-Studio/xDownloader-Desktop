use crate::db::Database;
use crate::http_runner::{HttpDownloadRunner, HttpRunnerCallbacks};
use crate::http_security::HttpTaskOverrides;
use crate::models::{
    AppSettings, DownloadSourceType, DownloadStatus, DownloadTask, DownloadTaskWithDetails,
    GlobalSpeedSnapshot, LiveTransferMetrics, PendingHttpPrompt, SpeedMonitorHistory,
    SpeedSamplePoint, SpeedUnit, TorrentFileItem,
};
use crate::rate_limiter::TokenBucketRateLimiter;
use crate::storage;
use crate::torrent_engine::{ParsedTorrentData, TorrentEngine, TorrentEngineCallbacks};
use chrono::Timelike;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::runtime::Runtime;
use tokio::sync::Mutex as AsyncMutex;

pub struct EngineStateSnapshot {
    pub tasks: Vec<DownloadTaskWithDetails>,
    pub settings: AppSettings,
    pub speed: GlobalSpeedSnapshot,
    pub pending_prompts: Vec<PendingHttpPrompt>,
}

pub struct DownloadEngine {
    runtime: Runtime,
    pub db: Database,
    rate_limiter: Arc<TokenBucketRateLimiter>,
    http_runner: Arc<HttpDownloadRunner>,
    torrent_engine: Arc<TorrentEngine>,
    live_metrics: Arc<Mutex<HashMap<String, LiveTransferMetrics>>>,
    http_overrides: Arc<Mutex<HashMap<String, HttpTaskOverrides>>>,
    pending_prompts: Arc<Mutex<Vec<PendingHttpPrompt>>>,
    speed_snapshot: Arc<Mutex<GlobalSpeedSnapshot>>,
    reconcile_mutex: Arc<AsyncMutex<()>>,
    shutting_down: Arc<AtomicBool>,
    ui_dirty: Arc<AtomicBool>,
}

impl DownloadEngine {
    pub fn new(db: Database) -> Arc<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("xdownloader-worker")
            .build()
            .expect("Failed to initialize Tokio runtime");

        let rate_limiter = Arc::new(TokenBucketRateLimiter::new());
        let live_metrics: Arc<Mutex<HashMap<String, LiveTransferMetrics>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let http_overrides: Arc<Mutex<HashMap<String, HttpTaskOverrides>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let pending_prompts: Arc<Mutex<Vec<PendingHttpPrompt>>> =
            Arc::new(Mutex::new(Vec::new()));
        let speed_snapshot = Arc::new(Mutex::new(GlobalSpeedSnapshot::default()));
        let reconcile_mutex = Arc::new(AsyncMutex::new(()));
        let shutting_down = Arc::new(AtomicBool::new(false));
        let ui_dirty = Arc::new(AtomicBool::new(true));

        let torrent_callbacks = {
            let db_c = db.clone();
            let ui_dirty_c = ui_dirty.clone();
            let db_e = db.clone();
            let ui_dirty_e = ui_dirty.clone();
            TorrentEngineCallbacks {
                on_finished: Arc::new(move |task_id, total_bytes, exported_paths| {
                    if let Some(mut task) = db_c.get_task(task_id) {
                        for p in exported_paths {
                            if !task.exported_paths.contains(&p) {
                                task.exported_paths.push(p);
                            }
                        }
                        task.status = DownloadStatus::Completed;
                        task.downloaded_bytes = total_bytes;
                        task.total_bytes = total_bytes;
                        task.is_seeding = true;
                        task.status_note = None;
                        db_c.upsert_task(&task);
                        ui_dirty_c.store(true, Ordering::Relaxed);
                    }
                }),
                on_error: Arc::new(move |task_id, msg| {
                    db_e.update_task_status(
                        task_id,
                        DownloadStatus::Failed,
                        false,
                        false,
                        Some(&msg),
                    );
                    ui_dirty_e.store(true, Ordering::Relaxed);
                }),
            }
        };

        let torrent_engine = Arc::new(TorrentEngine::new(db.clone(), torrent_callbacks));

        let overrides_provider = {
            let map = http_overrides.clone();
            Arc::new(move |task_id: &str| {
                map.lock()
                    .ok()
                    .and_then(|g| g.get(task_id).cloned())
                    .unwrap_or_default()
            })
        };

        let http_callbacks = {
            let live_p = live_metrics.clone();
            let ui_dirty_p = ui_dirty.clone();

            let live_c = live_metrics.clone();
            let prompts_c = pending_prompts.clone();
            let db_c = db.clone();
            let ui_dirty_c = ui_dirty.clone();

            let live_f = live_metrics.clone();
            let prompts_f = pending_prompts.clone();
            let db_f = db.clone();
            let ui_dirty_f = ui_dirty.clone();

            let live_pr = live_metrics.clone();
            let prompts_pr = pending_prompts.clone();
            let db_pr = db.clone();
            let ui_dirty_pr = ui_dirty.clone();

            let live_h = live_metrics.clone();
            let prompts_h = pending_prompts.clone();
            let db_h = db.clone();
            let torrent_h = torrent_engine.clone();
            let rt_h = runtime.handle().clone();
            let ui_dirty_h = ui_dirty.clone();

            HttpRunnerCallbacks {
                on_progress: Arc::new(move |task_id, downloaded, total, speed_bps, note| {
                    if let Ok(mut g) = live_p.lock() {
                        g.insert(
                            task_id.to_string(),
                            LiveTransferMetrics {
                                downloaded_bytes: downloaded,
                                total_bytes: total,
                                download_speed_bps: speed_bps,
                                upload_speed_bps: 0,
                                note,
                            },
                        );
                    }
                    ui_dirty_p.store(true, Ordering::Relaxed);
                }),
                on_completed: Arc::new(move |task_id, total_bytes, exported_path| {
                    if let Ok(mut g) = live_c.lock() {
                        g.remove(task_id);
                    }
                    if let Ok(mut p) = prompts_c.lock() {
                        p.retain(|x| x.task_id() != task_id);
                    }
                    if let Some(mut task) = db_c.get_task(task_id) {
                        if let Some(path) = exported_path {
                            if !task.exported_paths.contains(&path) {
                                task.exported_paths.push(path);
                            }
                        }
                        task.status = DownloadStatus::Completed;
                        task.downloaded_bytes = total_bytes;
                        task.total_bytes = total_bytes;
                        task.is_seeding = false;
                        task.force_started = false;
                        task.status_note = None;
                        db_c.upsert_task(&task);
                        ui_dirty_c.store(true, Ordering::Relaxed);
                    }
                }),
                on_failed: Arc::new(move |task_id, error_msg| {
                    if let Ok(mut g) = live_f.lock() {
                        g.remove(task_id);
                    }
                    if let Ok(mut p) = prompts_f.lock() {
                        p.retain(|x| x.task_id() != task_id);
                    }
                    db_f.update_task_status(
                        task_id,
                        DownloadStatus::Failed,
                        false,
                        false,
                        Some(&error_msg),
                    );
                    ui_dirty_f.store(true, Ordering::Relaxed);
                }),
                on_prompt_required: Arc::new(move |prompt| {
                    let tid = prompt.task_id().to_string();
                    if let Ok(mut g) = live_pr.lock() {
                        g.remove(&tid);
                    }
                    let note = match &prompt {
                        PendingHttpPrompt::AuthRequired { .. } => "Waiting for server sign-in",
                        PendingHttpPrompt::UntrustedSsl { .. } => {
                            "Waiting for certificate confirmation"
                        }
                        PendingHttpPrompt::InsecureRedirect { .. } => {
                            "Waiting for redirect confirmation"
                        }
                    };
                    db_pr.update_task_status(&tid, DownloadStatus::Paused, false, false, Some(note));
                    if let Ok(mut p) = prompts_pr.lock() {
                        p.retain(|x| x.task_id() != tid);
                        p.push(prompt);
                    }
                    ui_dirty_pr.store(true, Ordering::Relaxed);
                }),
                on_handoff_to_torrent: Arc::new(move |task_id, torrent_bytes, file_name| {
                    if let Ok(mut g) = live_h.lock() {
                        g.remove(task_id);
                    }
                    if let Ok(mut p) = prompts_h.lock() {
                        p.retain(|x| x.task_id() != task_id);
                    }
                    if let Some(mut task) = db_h.get_task(task_id) {
                        let local_torrent = storage::torrent_file_for_task(task_id);
                        if let Some(parent) = local_torrent.parent() {
                            let _ = std::fs::create_dir_all(parent);
                        }
                        let _ = std::fs::write(&local_torrent, &torrent_bytes);
                        task.source_type = DownloadSourceType::Torrent;
                        task.file_name = file_name;
                        task.torrent_file_path = Some(local_torrent.to_string_lossy().to_string());
                        let torrent_eng = torrent_h.clone();
                        let db_inner = db_h.clone();
                        let ui_inner = ui_dirty_h.clone();
                        rt_h.spawn(async move {
                            let updated = torrent_eng.prepare_torrent_task_from_source(task).await;
                            db_inner.upsert_task(&updated);
                            torrent_eng.start_or_resume(updated, false).await;
                            ui_inner.store(true, Ordering::Relaxed);
                        });
                    }
                }),
            }
        };

        let http_runner = Arc::new(HttpDownloadRunner::new(
            db.clone(),
            rate_limiter.clone(),
            overrides_provider,
            http_callbacks,
        ));

        let engine = Arc::new(Self {
            runtime,
            db,
            rate_limiter,
            http_runner,
            torrent_engine,
            live_metrics,
            http_overrides,
            pending_prompts,
            speed_snapshot,
            reconcile_mutex,
            shutting_down,
            ui_dirty,
        });

        engine.spawn_startup_and_ticker();
        engine
    }

    pub fn runtime_handle(&self) -> tokio::runtime::Handle {
        self.runtime.handle().clone()
    }

    pub fn take_dirty_flag(&self) -> bool {
        self.ui_dirty.swap(false, Ordering::Relaxed)
    }

    pub fn mark_dirty(&self) {
        self.ui_dirty.store(true, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> EngineStateSnapshot {
        let tasks = self.db.get_all_tasks();
        let settings = self.db.get_settings();
        let speed = self
            .speed_snapshot
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default();
        let pending_prompts = self
            .pending_prompts
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default();
        EngineStateSnapshot {
            tasks,
            settings,
            speed,
            pending_prompts,
        }
    }

    fn spawn_startup_and_ticker(self: &Arc<Self>) {
        let eng = self.clone();
        self.runtime.spawn(async move {
            let settings = eng.db.get_settings();
            eng.apply_settings_to_limiters(&settings);
            let tasks = eng.db.get_all_tasks();
            let mut has_seeding = false;
            for entry in tasks {
                let t = entry.task;
                if t.status == DownloadStatus::Downloading {
                    let next = if settings.auto_start_queue {
                        DownloadStatus::Queued
                    } else {
                        DownloadStatus::Paused
                    };
                    eng.db.update_task_status(&t.id, next, false, false, None);
                } else if t.status == DownloadStatus::Completed
                    && t.is_seeding
                    && t.source_type != DownloadSourceType::Http
                {
                    has_seeding = true;
                }
            }
            if has_seeding {
                let _ = eng.torrent_engine.ensure_started().await;
            }
            eng.reconcile_queue_now().await;
            eng.mark_dirty();
        });

        let eng_tick = self.clone();
        self.runtime.spawn(async move {
            let mut tick_count: u64 = 0;
            let window_samples = 16usize;
            let max_chart_points = 60usize;
            let mut raw_dl_window: VecDeque<u64> = VecDeque::with_capacity(window_samples);
            let mut raw_ul_window: VecDeque<u64> = VecDeque::with_capacity(window_samples);
            let mut chart_history: VecDeque<SpeedSamplePoint> =
                VecDeque::with_capacity(max_chart_points);

            while !eng_tick.shutting_down.load(Ordering::Relaxed) {
                let tasks: Vec<DownloadTask> = eng_tick
                    .db
                    .get_all_tasks()
                    .into_iter()
                    .map(|d| d.task)
                    .collect();

                let mut total_dl: u64 = 0;
                let mut total_ul: u64 = 0;

                for task in &tasks {
                    let is_torrent = task.source_type != DownloadSourceType::Http;
                    if is_torrent
                        && (task.status == DownloadStatus::Downloading || task.is_seeding)
                    {
                        if let Some(stats) = eng_tick.torrent_engine.poll_task_stats(task).await {
                            total_dl += stats.download_bps;
                            total_ul += stats.upload_bps;
                            if let Ok(mut g) = eng_tick.live_metrics.lock() {
                                g.insert(
                                    task.id.clone(),
                                    LiveTransferMetrics {
                                        downloaded_bytes: stats.downloaded_bytes,
                                        total_bytes: stats.total_bytes,
                                        download_speed_bps: stats.download_bps,
                                        upload_speed_bps: stats.upload_bps,
                                        note: stats.state_note.clone(),
                                    },
                                );
                            }
                            if tick_count % 3 == 0 {
                                let target_total = if stats.total_bytes > 0 {
                                    stats.total_bytes
                                } else {
                                    task.total_bytes
                                };
                                let target_note =
                                    stats.state_note.as_deref().or(task.status_note.as_deref());
                                if stats.downloaded_bytes != task.downloaded_bytes
                                    || target_total != task.total_bytes
                                    || target_note != task.status_note.as_deref()
                                {
                                    eng_tick.db.update_task_progress(
                                        &task.id,
                                        stats.downloaded_bytes,
                                        target_total,
                                        target_note,
                                    );
                                }
                            }
                        }
                    } else if task.status == DownloadStatus::Downloading && !is_torrent {
                        let speed = eng_tick
                            .live_metrics
                            .lock()
                            .ok()
                            .and_then(|g| g.get(&task.id).map(|m| m.download_speed_bps))
                            .unwrap_or_else(|| eng_tick.http_runner.get_speed_bps(&task.id));
                        total_dl += speed;
                    }
                }

                if raw_dl_window.len() >= window_samples {
                    raw_dl_window.pop_front();
                }
                if raw_ul_window.len() >= window_samples {
                    raw_ul_window.pop_front();
                }
                raw_dl_window.push_back(total_dl);
                raw_ul_window.push_back(total_ul);

                let avg_dl = raw_dl_window.iter().sum::<u64>() / (raw_dl_window.len().max(1) as u64);
                let avg_ul = raw_ul_window.iter().sum::<u64>() / (raw_ul_window.len().max(1) as u64);

                if chart_history.len() >= max_chart_points {
                    chart_history.pop_front();
                }
                chart_history.push_back(SpeedSamplePoint {
                    avg_download_bps: avg_dl,
                    avg_upload_bps: avg_ul,
                });

                let points_vec: Vec<SpeedSamplePoint> = chart_history.iter().copied().collect();
                let peak_scale = compute_nice_speed_scale(&points_vec);
                let per_task = eng_tick
                    .live_metrics
                    .lock()
                    .map(|g| g.clone())
                    .unwrap_or_default();

                if let Ok(mut snap_guard) = eng_tick.speed_snapshot.lock() {
                    *snap_guard = GlobalSpeedSnapshot {
                        total_download_bps: total_dl,
                        total_upload_bps: total_ul,
                        per_task,
                        speed_history: SpeedMonitorHistory {
                            current_avg_download_bps: avg_dl,
                            current_avg_upload_bps: avg_ul,
                            peak_scale_bps: peak_scale,
                            points: points_vec,
                        },
                    };
                }

                if tick_count % 4 == 0 && !eng_tick.shutting_down.load(Ordering::Relaxed) {
                    if let Ok(_guard) = eng_tick.reconcile_mutex.try_lock() {
                        eng_tick.reconcile_queue_locked().await;
                    }
                }

                eng_tick.mark_dirty();
                tick_count += 1;
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        });
    }

    pub fn apply_settings(self: &Arc<Self>, settings: AppSettings) {
        self.db.save_settings(&settings);
        self.apply_settings_to_limiters(&settings);
        self.mark_dirty();
        self.schedule_reconcile();
    }

    fn apply_settings_to_limiters(&self, settings: &AppSettings) {
        if !settings.speed_limiter_enabled {
            self.rate_limiter.set_limit_bytes_per_sec(0);
            self.torrent_engine.apply_rate_limits(0, 0);
        } else {
            let dl_bps = to_bytes_per_sec(settings.download_limit_value, settings.download_limit_unit);
            let ul_bps = to_bytes_per_sec(settings.upload_limit_value, settings.upload_limit_unit);
            self.rate_limiter.set_limit_bytes_per_sec(dl_bps);
            self.torrent_engine.apply_rate_limits(dl_bps, ul_bps);
        }
    }

    pub fn schedule_reconcile(self: &Arc<Self>) {
        if self.shutting_down.load(Ordering::Relaxed) {
            return;
        }
        let eng = self.clone();
        self.runtime.spawn(async move {
            eng.reconcile_queue_now().await;
            eng.mark_dirty();
        });
    }

    pub async fn reconcile_queue_now(&self) {
        let _guard = self.reconcile_mutex.lock().await;
        self.reconcile_queue_locked().await;
    }

    async fn reconcile_queue_locked(&self) {
        if self.shutting_down.load(Ordering::Relaxed) {
            return;
        }
        let settings = self.db.get_settings();
        let max_slots = settings.max_concurrent.clamp(1, 32) as usize;
        let tasks: Vec<DownloadTask> = self
            .db
            .get_all_tasks()
            .into_iter()
            .map(|d| d.task)
            .collect();

        let outside_window = settings.scheduler_enabled && !is_inside_schedule_window(&settings);
        if outside_window {
            for task in &tasks {
                if task.status == DownloadStatus::Downloading && !task.force_started {
                    if task.source_type == DownloadSourceType::Http {
                        self.http_runner.cancel(&task.id);
                    } else {
                        self.torrent_engine.pause(&task.id).await;
                    }
                    if let Ok(mut g) = self.live_metrics.lock() {
                        g.remove(&task.id);
                    }
                    let mut updated = task.clone();
                    updated.status = DownloadStatus::Queued;
                    updated.status_note = Some("Outside scheduler window".to_string());
                    self.db.upsert_task(&updated);
                }
            }
        }

        let mut refreshed: Vec<DownloadTask> = self
            .db
            .get_all_tasks()
            .into_iter()
            .map(|d| d.task)
            .collect();

        let current_downloading: Vec<DownloadTask> = refreshed
            .iter()
            .filter(|t| t.status == DownloadStatus::Downloading)
            .cloned()
            .collect();

        if current_downloading.len() > max_slots {
            let mut excess_count = current_downloading.len() - max_slots;
            for excess in current_downloading.iter().filter(|t| !t.force_started).rev() {
                if excess_count == 0 {
                    break;
                }
                if excess.source_type == DownloadSourceType::Http {
                    self.http_runner.cancel(&excess.id);
                } else {
                    self.torrent_engine.pause(&excess.id).await;
                }
                if let Ok(mut g) = self.live_metrics.lock() {
                    g.remove(&excess.id);
                }
                let mut updated = excess.clone();
                updated.status = DownloadStatus::Queued;
                updated.force_started = false;
                updated.status_note = None;
                self.db.upsert_task(&updated);
                excess_count -= 1;
            }
            refreshed = self
                .db
                .get_all_tasks()
                .into_iter()
                .map(|d| d.task)
                .collect();
        }

        let mut active_count = refreshed
            .iter()
            .filter(|t| t.status == DownloadStatus::Downloading)
            .count();

        for task in &refreshed {
            if task.status == DownloadStatus::Downloading {
                self.launch_active_task(task.clone()).await;
            } else if task.status == DownloadStatus::Completed
                && task.is_seeding
                && task.source_type != DownloadSourceType::Http
                && !self.torrent_engine.has_active_handle(&task.id)
            {
                self.torrent_engine.start_or_resume(task.clone(), false).await;
            }
        }

        if settings.auto_start_queue && !outside_window {
            for queued in refreshed
                .iter()
                .filter(|t| t.status == DownloadStatus::Queued)
            {
                if active_count < max_slots {
                    active_count += 1;
                    let mut promoted = queued.clone();
                    promoted.status = DownloadStatus::Downloading;
                    promoted.status_note = None;
                    self.db.upsert_task(&promoted);
                    self.launch_active_task(promoted).await;
                }
            }
        }
    }

    async fn launch_active_task(&self, task: DownloadTask) {
        if task.source_type == DownloadSourceType::Http {
            if !self.http_runner.is_running(&task.id) {
                self.http_runner.start(task, self.runtime.handle());
            }
        } else {
            self.torrent_engine.start_or_resume(task, false).await;
        }
    }

    pub fn parse_torrent_bytes(&self, bytes: &[u8]) -> Option<ParsedTorrentData> {
        TorrentEngine::parse_torrent_bytes(bytes)
    }

    pub async fn fetch_magnet_metadata(
        &self,
        magnet_uri: &str,
        timeout_secs: u64,
    ) -> Option<ParsedTorrentData> {
        self.torrent_engine
            .fetch_magnet_metadata(magnet_uri, timeout_secs)
            .await
    }

    pub async fn prefetch_task_metadata(&self, task_id: &str) -> bool {
        let Some(task) = self.db.get_task(task_id) else {
            return false;
        };
        let ok = self.torrent_engine.prefetch_task_metadata(&task).await;
        self.mark_dirty();
        ok
    }

    pub fn add_tasks(
        self: &Arc<Self>,
        new_tasks: Vec<DownloadTask>,
        preselected_files: HashMap<String, Vec<TorrentFileItem>>,
        start_immediately: bool,
    ) {
        let eng = self.clone();
        self.runtime.spawn(async move {
            eng.db.upsert_tasks(&new_tasks);
            for task in &new_tasks {
                if let Some(files) = preselected_files.get(&task.id) {
                    if !files.is_empty() {
                        eng.db.replace_torrent_files(&task.id, files);
                    }
                }
            }

            let mut prepared = Vec::with_capacity(new_tasks.len());
            for task in new_tasks {
                if task.source_type != DownloadSourceType::Http
                    && !(task.source_url.to_ascii_lowercase().starts_with("magnet:")
                        && task.torrent_file_path.is_some())
                {
                    prepared.push(eng.torrent_engine.prepare_torrent_task_from_source(task).await);
                } else {
                    prepared.push(task);
                }
            }
            eng.db.upsert_tasks(&prepared);

            {
                let _guard = eng.reconcile_mutex.lock().await;
                if start_immediately {
                    for task in &prepared {
                        eng.start_task_locked(&task.id, false).await;
                    }
                }
                eng.reconcile_queue_locked().await;
            }
            eng.mark_dirty();
        });
    }

    pub fn start_task(self: &Arc<Self>, task_id: String, force_start: bool) {
        if self.shutting_down.load(Ordering::Relaxed) {
            return;
        }
        let eng = self.clone();
        self.runtime.spawn(async move {
            {
                let _guard = eng.reconcile_mutex.lock().await;
                eng.start_task_locked(&task_id, force_start).await;
                eng.reconcile_queue_locked().await;
            }
            eng.mark_dirty();
        });
    }

    async fn start_task_locked(&self, task_id: &str, force_start: bool) {
        let Some(mut task) = self.db.get_task(task_id) else {
            return;
        };
        if task.status == DownloadStatus::Completed && task.source_type != DownloadSourceType::Http {
            task.is_seeding = true;
            task.force_started = force_start;
            task.status_note = None;
            self.db.upsert_task(&task);
            self.torrent_engine.start_or_resume(task, false).await;
            return;
        }
        if task.status == DownloadStatus::Completed {
            return;
        }

        let settings = self.db.get_settings();
        let max_slots = settings.max_concurrent.clamp(1, 32) as usize;
        let blocked_by_scheduler =
            !force_start && settings.scheduler_enabled && !is_inside_schedule_window(&settings);

        if blocked_by_scheduler {
            task.status = DownloadStatus::Queued;
            task.force_started = false;
            task.status_note = Some("Waiting for scheduler".to_string());
            self.db.upsert_task(&task);
            return;
        }

        let active_other = self
            .db
            .get_all_tasks()
            .into_iter()
            .filter(|d| d.task.id != task_id && d.task.status == DownloadStatus::Downloading)
            .count();

        if !force_start && active_other >= max_slots {
            task.status = DownloadStatus::Queued;
            task.force_started = false;
            task.is_seeding = false;
            task.status_note = None;
            self.db.upsert_task(&task);
            return;
        }

        task.status = DownloadStatus::Downloading;
        task.force_started = force_start;
        task.is_seeding = false;
        task.status_note = None;
        self.db.upsert_task(&task);
        self.launch_active_task(task).await;
    }

    pub fn pause_task(self: &Arc<Self>, task_id: String) {
        let eng = self.clone();
        self.runtime.spawn(async move {
            {
                let _guard = eng.reconcile_mutex.lock().await;
                eng.pause_task_locked(&task_id).await;
                eng.reconcile_queue_locked().await;
            }
            eng.mark_dirty();
        });
    }

    async fn pause_task_locked(&self, task_id: &str) {
        let Some(mut task) = self.db.get_task(task_id) else {
            return;
        };
        if let Ok(mut g) = self.live_metrics.lock() {
            g.remove(task_id);
        }
        if let Ok(mut p) = self.pending_prompts.lock() {
            p.retain(|x| x.task_id() != task_id);
        }
        if task.source_type == DownloadSourceType::Http {
            self.http_runner.cancel(task_id);
        } else {
            self.torrent_engine.pause(task_id).await;
        }
        if matches!(
            task.status,
            DownloadStatus::Downloading | DownloadStatus::Queued
        ) {
            task.status = DownloadStatus::Paused;
            task.force_started = false;
            task.is_seeding = false;
            self.db.upsert_task(&task);
        }
    }

    pub fn stop_task(self: &Arc<Self>, task_id: String) {
        let eng = self.clone();
        self.runtime.spawn(async move {
            {
                let _guard = eng.reconcile_mutex.lock().await;
                eng.stop_task_locked(&task_id).await;
                eng.reconcile_queue_locked().await;
            }
            eng.mark_dirty();
        });
    }

    async fn stop_task_locked(&self, task_id: &str) {
        let Some(mut task) = self.db.get_task(task_id) else {
            return;
        };
        if let Ok(mut g) = self.live_metrics.lock() {
            g.remove(task_id);
        }
        if let Ok(mut p) = self.pending_prompts.lock() {
            p.retain(|x| x.task_id() != task_id);
        }
        if task.source_type == DownloadSourceType::Http {
            self.http_runner.cancel(task_id);
        } else {
            self.torrent_engine.stop(task_id).await;
        }
        if task.status == DownloadStatus::Completed && task.source_type != DownloadSourceType::Http {
            task.is_seeding = false;
            task.force_started = false;
            task.status_note = None;
            self.db.upsert_task(&task);
        } else if task.status != DownloadStatus::Completed {
            task.status = DownloadStatus::Stopped;
            task.force_started = false;
            task.is_seeding = false;
            task.status_note = None;
            self.db.upsert_task(&task);
        }
    }

    pub fn start_all_eligible(self: &Arc<Self>) {
        let eng = self.clone();
        self.runtime.spawn(async move {
            {
                let _guard = eng.reconcile_mutex.lock().await;
                let settings = eng.db.get_settings();
                let max_slots = settings.max_concurrent.clamp(1, 32) as usize;
                let blocked_by_scheduler =
                    settings.scheduler_enabled && !is_inside_schedule_window(&settings);
                let tasks: Vec<DownloadTask> = eng
                    .db
                    .get_all_tasks()
                    .into_iter()
                    .map(|d| d.task)
                    .collect();
                let mut running = tasks
                    .iter()
                    .filter(|t| t.status == DownloadStatus::Downloading)
                    .count();
                for mut task in tasks {
                    let eligible = matches!(
                        task.status,
                        DownloadStatus::Paused
                            | DownloadStatus::Stopped
                            | DownloadStatus::Queued
                            | DownloadStatus::Failed
                    );
                    if !eligible {
                        continue;
                    }
                    if !blocked_by_scheduler && running < max_slots {
                        running += 1;
                        task.status = DownloadStatus::Downloading;
                        task.force_started = false;
                        task.status_note = None;
                        eng.db.upsert_task(&task);
                        eng.launch_active_task(task).await;
                    } else {
                        task.status = DownloadStatus::Queued;
                        task.force_started = false;
                        task.status_note = if blocked_by_scheduler {
                            Some("Waiting for scheduler".to_string())
                        } else {
                            None
                        };
                        eng.db.upsert_task(&task);
                    }
                }
                eng.reconcile_queue_locked().await;
            }
            eng.mark_dirty();
        });
    }

    pub fn stop_all_active(self: &Arc<Self>) {
        let eng = self.clone();
        self.runtime.spawn(async move {
            {
                let _guard = eng.reconcile_mutex.lock().await;
                let tasks: Vec<DownloadTask> = eng
                    .db
                    .get_all_tasks()
                    .into_iter()
                    .map(|d| d.task)
                    .collect();
                for task in tasks {
                    if matches!(
                        task.status,
                        DownloadStatus::Downloading | DownloadStatus::Paused | DownloadStatus::Queued
                    ) || (task.status == DownloadStatus::Completed && task.is_seeding)
                    {
                        eng.stop_task_locked(&task.id).await;
                    }
                }
                eng.reconcile_queue_locked().await;
            }
            eng.mark_dirty();
        });
    }

    pub fn redownload(self: &Arc<Self>, task_ids: Vec<String>) {
        if task_ids.is_empty() {
            return;
        }
        let eng = self.clone();
        self.runtime.spawn(async move {
            {
                let _guard = eng.reconcile_mutex.lock().await;
                for id in task_ids {
                    let Some(mut task) = eng.db.get_task(&id) else {
                        continue;
                    };
                    if let Ok(mut g) = eng.live_metrics.lock() {
                        g.remove(&id);
                    }
                    if let Ok(mut p) = eng.pending_prompts.lock() {
                        p.retain(|x| x.task_id() != id);
                    }
                    if task.source_type == DownloadSourceType::Http {
                        eng.http_runner.cancel(&id);
                        eng.db.replace_segments(&id, &[]);
                        storage::delete_staging_and_meta_only(&id);
                    } else {
                        eng.torrent_engine.remove(&id, true).await;
                        let stage_dir = storage::task_staging_dir(&id);
                        let _ = std::fs::remove_dir_all(stage_dir);
                    }
                    task.status = DownloadStatus::Queued;
                    task.downloaded_bytes = 0;
                    task.is_seeding = false;
                    task.force_started = false;
                    task.status_note = None;
                    eng.db.upsert_task(&task);
                    eng.start_task_locked(&id, false).await;
                }
                eng.reconcile_queue_locked().await;
            }
            eng.mark_dirty();
        });
    }

    pub fn force_recheck(self: &Arc<Self>, task_ids: Vec<String>) {
        if task_ids.is_empty() {
            return;
        }
        let eng = self.clone();
        self.runtime.spawn(async move {
            {
                let _guard = eng.reconcile_mutex.lock().await;
                for id in task_ids {
                    let Some(task) = eng.db.get_task(&id) else {
                        continue;
                    };
                    if task.source_type != DownloadSourceType::Http {
                        let was_paused = task.status != DownloadStatus::Downloading && !task.is_seeding;
                        eng.torrent_engine.remove(&id, false).await;
                        eng.torrent_engine.start_or_resume(task, was_paused).await;
                    }
                }
            }
            eng.mark_dirty();
        });
    }

    pub fn update_trackers(self: &Arc<Self>, task_id: String, trackers: Vec<String>) {
        let eng = self.clone();
        self.runtime.spawn(async move {
            eng.db.update_task_trackers(&task_id, &trackers);
            if let Some(task) = eng.db.get_task(&task_id) {
                if task.source_type != DownloadSourceType::Http
                    && eng.torrent_engine.has_active_handle(&task_id)
                {
                    let paused = task.status != DownloadStatus::Downloading && !task.is_seeding;
                    eng.torrent_engine.remove(&task_id, false).await;
                    eng.torrent_engine.start_or_resume(task, paused).await;
                }
            }
            eng.mark_dirty();
        });
    }

    pub fn update_torrent_files_selection(
        self: &Arc<Self>,
        task_id: String,
        files: Vec<TorrentFileItem>,
    ) {
        let eng = self.clone();
        self.runtime.spawn(async move {
            let old_files = eng.db.get_torrent_files(&task_id);
            let newly_enabled = old_files
                .iter()
                .zip(files.iter())
                .any(|(old, new)| !old.selected && new.selected);

            eng.db.replace_torrent_files(&task_id, &files);
            eng.torrent_engine
                .update_file_selection(&task_id, &files)
                .await;

            let selected_total: u64 = files
                .iter()
                .filter(|f| f.selected)
                .map(|f| f.size_bytes)
                .sum();
            eng.db.update_task_total_bytes(&task_id, selected_total);

            if let Some(mut task) = eng.db.get_task(&task_id) {
                if newly_enabled
                    && task.status == DownloadStatus::Completed
                    && selected_total > task.downloaded_bytes
                {
                    task.status = DownloadStatus::Downloading;
                    task.total_bytes = selected_total;
                    task.is_seeding = false;
                    eng.db.upsert_task(&task);
                    eng.torrent_engine.start_or_resume(task, false).await;
                    eng.reconcile_queue_now().await;
                }
            }
            eng.mark_dirty();
        });
    }

    pub fn update_segments_count(&self, task_id: &str, segments: i32) {
        self.db.update_task_segments(task_id, segments);
        self.mark_dirty();
    }

    pub fn update_location(&self, target_ids: &[String], save_path: &str) {
        for id in target_ids {
            self.db.update_task_location(id, save_path);
        }
        self.mark_dirty();
    }

    pub fn remove_tasks(self: &Arc<Self>, target_ids: Vec<String>, delete_files: bool) {
        if target_ids.is_empty() {
            return;
        }
        let eng = self.clone();
        self.runtime.spawn(async move {
            for id in &target_ids {
                if let Ok(mut g) = eng.live_metrics.lock() {
                    g.remove(id);
                }
                if let Ok(mut p) = eng.pending_prompts.lock() {
                    p.retain(|x| x.task_id() != id);
                }
                if let Ok(mut o) = eng.http_overrides.lock() {
                    o.remove(id);
                }
                if let Some(task) = eng.db.get_task(id) {
                    if task.source_type == DownloadSourceType::Http {
                        eng.http_runner.cancel(id);
                    } else {
                        eng.torrent_engine.remove(id, delete_files).await;
                    }
                    if delete_files {
                        storage::delete_task_files(id, &task.exported_paths);
                    } else {
                        storage::delete_staging_and_meta_only(id);
                    }
                }
            }
            eng.db.delete_tasks_by_ids(&target_ids);
            eng.reconcile_queue_now().await;
            eng.mark_dirty();
        });
    }

    pub fn reorder_tasks(&self, ordered_ids: &[String]) {
        self.db.reorder_tasks(ordered_ids);
        self.mark_dirty();
    }

    pub fn submit_http_auth(self: &Arc<Self>, task_id: String, username: String, password: String) {
        let was_forced = self
            .pending_prompts
            .lock()
            .ok()
            .and_then(|g| {
                g.iter()
                    .find(|p| p.task_id() == task_id)
                    .map(|p| p.was_force_started())
            })
            .unwrap_or(false);

        if let Ok(mut guard) = self.http_overrides.lock() {
            let entry = guard.entry(task_id.clone()).or_default();
            entry.username = Some(username);
            entry.password = Some(password);
        }
        if let Ok(mut p) = self.pending_prompts.lock() {
            p.retain(|x| x.task_id() != task_id);
        }
        self.start_task(task_id, was_forced);
    }

    pub fn approve_http_security_prompt(self: &Arc<Self>, task_id: String) {
        let prompt = self
            .pending_prompts
            .lock()
            .ok()
            .and_then(|g| g.iter().find(|p| p.task_id() == task_id).cloned());

        let was_forced = prompt
            .as_ref()
            .map(|p| p.was_force_started())
            .unwrap_or(false);

        if let Some(p) = prompt {
            if let Ok(mut guard) = self.http_overrides.lock() {
                let entry = guard.entry(task_id.clone()).or_default();
                match p {
                    PendingHttpPrompt::UntrustedSsl {
                        host,
                        cert_sha256,
                        ..
                    } => {
                        entry.approved_cert_host = Some(host);
                        entry.approved_cert_sha256 = cert_sha256;
                    }
                    PendingHttpPrompt::InsecureRedirect { .. } => {
                        entry.allow_insecure_redirect = true;
                    }
                    PendingHttpPrompt::AuthRequired { .. } => {}
                }
            }
        }

        if let Ok(mut p) = self.pending_prompts.lock() {
            p.retain(|x| x.task_id() != task_id);
        }
        self.start_task(task_id, was_forced);
    }

    pub fn dismiss_http_prompt(&self, task_id: &str) {
        if let Ok(mut p) = self.pending_prompts.lock() {
            p.retain(|x| x.task_id() != task_id);
        }
        self.mark_dirty();
    }

    pub fn shutdown_and_exit(&self) {
        self.shutting_down.store(true, Ordering::SeqCst);
        self.runtime.block_on(async {
            let _guard = self.reconcile_mutex.lock().await;
            self.http_runner.cancel_all();
            if let Ok(mut g) = self.live_metrics.lock() {
                g.clear();
            }
            if let Ok(mut p) = self.pending_prompts.lock() {
                p.clear();
            }

            let tasks = self.db.get_all_tasks();
            for entry in tasks {
                let task = entry.task;
                if task.status == DownloadStatus::Downloading {
                    if task.source_type != DownloadSourceType::Http {
                        self.torrent_engine.pause(&task.id).await;
                    }
                    self.db
                        .update_task_status(&task.id, DownloadStatus::Paused, false, false, None);
                } else if task.is_seeding {
                    if task.source_type != DownloadSourceType::Http {
                        self.torrent_engine.stop(&task.id).await;
                    }
                    self.db.update_task_status(
                        &task.id,
                        task.status,
                        false,
                        false,
                        task.status_note.as_deref(),
                    );
                }
            }

            self.torrent_engine.stop_session().await;
        });
    }
}

fn to_bytes_per_sec(value: i32, unit: SpeedUnit) -> u64 {
    let mult = match unit {
        SpeedUnit::MbS => 1_048_576u64,
        SpeedUnit::KbS => 1_024u64,
    };
    (value.max(1) as u64) * mult
}

fn is_inside_schedule_window(settings: &AppSettings) -> bool {
    let now = chrono::Local::now();
    let now_min = (now.hour() as i32) * 60 + (now.minute() as i32);
    let start_min = settings.schedule_start_hour * 60 + settings.schedule_start_minute;
    let end_min = settings.schedule_end_hour * 60 + settings.schedule_end_minute;
    if start_min == end_min {
        true
    } else if start_min < end_min {
        now_min >= start_min && now_min < end_min
    } else {
        now_min >= start_min || now_min < end_min
    }
}

fn compute_nice_speed_scale(points: &[SpeedSamplePoint]) -> u64 {
    let max_bps = points
        .iter()
        .map(|p| p.avg_download_bps.max(p.avg_upload_bps))
        .max()
        .unwrap_or(0);
    let target = ((max_bps as f64) * 1.15) as u64;
    let tiers: [u64; 11] = [
        131_072,     // 128 KB/s
        262_144,     // 256 KB/s
        524_288,     // 512 KB/s
        1_048_576,   // 1 MB/s
        2_097_152,   // 2 MB/s
        5_242_880,   // 5 MB/s
        10_485_760,  // 10 MB/s
        26_214_400,  // 25 MB/s
        52_428_800,  // 50 MB/s
        104_857_600, // 100 MB/s
        262_144_000, // 250 MB/s
    ];
    tiers
        .iter()
        .copied()
        .find(|&t| t >= target)
        .unwrap_or_else(|| target.max(262_144_000))
}
