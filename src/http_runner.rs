use crate::db::Database;
use crate::http_security::{HttpError, HttpSecurityHelper, HttpTaskOverrides};
use crate::models::{DownloadSegment, DownloadStatus, DownloadTask, PendingHttpPrompt};
use crate::rate_limiter::{RollingSpeedMeter, TokenBucketRateLimiter};
use crate::storage;
use regex::Regex;
use reqwest::header::{
    ACCEPT_RANGES, CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, ETAG,
    LAST_MODIFIED, RETRY_AFTER,
};
use reqwest::{Method, Response};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;

const MIN_STEAL_REMAINING_BYTES: u64 = 262_144;
const MIN_SEGMENT_SIZE_BYTES: u64 = 524_288;
const MAX_TRANSIENT_RETRIES: usize = 3;
const MAX_TORRENT_PAYLOAD_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone)]
pub struct HttpRunnerCallbacks {
    pub on_progress: Arc<dyn Fn(&str, u64, u64, u64, Option<String>) + Send + Sync>,
    pub on_completed: Arc<dyn Fn(&str, u64, Option<String>) + Send + Sync>,
    pub on_failed: Arc<dyn Fn(&str, String) + Send + Sync>,
    pub on_prompt_required: Arc<dyn Fn(PendingHttpPrompt) + Send + Sync>,
    pub on_handoff_to_torrent: Arc<dyn Fn(&str, Vec<u8>, String) + Send + Sync>,
}

struct MutableSegment {
    index: i32,
    start_byte: u64,
    downloaded: AtomicU64,
    end_byte: AtomicI64,
    completed: AtomicBool,
}

impl MutableSegment {
    fn new(index: i32, start_byte: u64, initial_downloaded: u64, initial_end_byte: i64) -> Self {
        Self {
            index,
            start_byte,
            downloaded: AtomicU64::new(initial_downloaded),
            end_byte: AtomicI64::new(initial_end_byte),
            completed: AtomicBool::new(false),
        }
    }

    fn current_offset(&self) -> u64 {
        self.start_byte + self.downloaded.load(Ordering::Relaxed)
    }

    fn remaining_bytes(&self) -> u64 {
        if self.completed.load(Ordering::Relaxed) {
            return 0;
        }
        let end = self.end_byte.load(Ordering::Relaxed);
        if end < 0 {
            return 0;
        }
        let end_u = end as u64;
        let cur = self.current_offset();
        if cur > end_u {
            0
        } else {
            end_u - cur + 1
        }
    }
}

struct RunningHttpJob {
    cancel_tx: watch::Sender<bool>,
    speed_meter: Arc<RollingSpeedMeter>,
    segments: Arc<Mutex<Vec<Arc<MutableSegment>>>>,
}

struct ProbeResult {
    final_url: String,
    final_host: Option<String>,
    file_name: Option<String>,
    total_bytes: u64,
    accept_ranges: bool,
    e_tag: Option<String>,
    last_modified: Option<String>,
    is_torrent_payload: bool,
    torrent_bytes: Option<Vec<u8>>,
}

pub struct HttpDownloadRunner {
    db: Database,
    rate_limiter: Arc<TokenBucketRateLimiter>,
    security: Arc<HttpSecurityHelper>,
    overrides_provider: Arc<dyn Fn(&str) -> HttpTaskOverrides + Send + Sync>,
    callbacks: HttpRunnerCallbacks,
    running_tasks: Arc<Mutex<HashMap<String, Arc<RunningHttpJob>>>>,
}

impl HttpDownloadRunner {
    pub fn new(
        db: Database,
        rate_limiter: Arc<TokenBucketRateLimiter>,
        overrides_provider: Arc<dyn Fn(&str) -> HttpTaskOverrides + Send + Sync>,
        callbacks: HttpRunnerCallbacks,
    ) -> Self {
        Self {
            db,
            rate_limiter,
            security: Arc::new(HttpSecurityHelper::new()),
            overrides_provider,
            callbacks,
            running_tasks: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn is_running(&self, task_id: &str) -> bool {
        self.running_tasks
            .lock()
            .map(|g| g.contains_key(task_id))
            .unwrap_or(false)
    }

    pub fn get_speed_bps(&self, task_id: &str) -> u64 {
        self.running_tasks
            .lock()
            .ok()
            .and_then(|g| g.get(task_id).map(|j| j.speed_meter.current_bytes_per_sec()))
            .unwrap_or(0)
    }

    pub fn start(&self, task: DownloadTask, rt: &tokio::runtime::Handle) {
        let mut guard = match self.running_tasks.lock() {
            Ok(g) => g,
            Err(_) => return,
        };
        if guard.contains_key(&task.id) {
            return;
        }
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let job = Arc::new(RunningHttpJob {
            cancel_tx,
            speed_meter: Arc::new(RollingSpeedMeter::new()),
            segments: Arc::new(Mutex::new(Vec::new())),
        });
        guard.insert(task.id.clone(), job.clone());
        drop(guard);

        let db = self.db.clone();
        let rate_limiter = self.rate_limiter.clone();
        let security = self.security.clone();
        let overrides = (self.overrides_provider)(&task.id);
        let callbacks = self.callbacks.clone();
        let running_tasks = self.running_tasks.clone();
        let task_id = task.id.clone();

        rt.spawn(async move {
            let outcome = Self::run_download_loop(
                task.clone(),
                job.clone(),
                cancel_rx,
                db.clone(),
                rate_limiter,
                security,
                overrides,
                callbacks.clone(),
            )
            .await;

            match outcome {
                Ok(()) => {}
                Err(HttpError::AuthRequired {
                    host,
                    realm,
                    is_proxy,
                    wrong_credentials,
                    previous_username,
                }) => {
                    Self::persist_segments_snapshot(&db, &task.id, &job.segments);
                    (callbacks.on_prompt_required)(PendingHttpPrompt::AuthRequired {
                        task_id: task.id.clone(),
                        file_name: task.file_name.clone(),
                        source_url: task.source_url.clone(),
                        was_force_started: task.force_started,
                        host,
                        realm,
                        is_proxy,
                        wrong_credentials,
                        previous_username,
                    });
                }
                Err(HttpError::UntrustedSsl {
                    host,
                    url,
                    reason,
                    cert_sha256,
                    cert_subject,
                    cert_issuer,
                }) => {
                    Self::persist_segments_snapshot(&db, &task.id, &job.segments);
                    (callbacks.on_prompt_required)(PendingHttpPrompt::UntrustedSsl {
                        task_id: task.id.clone(),
                        file_name: task.file_name.clone(),
                        source_url: task.source_url.clone(),
                        was_force_started: task.force_started,
                        host,
                        target_url: url,
                        reason,
                        cert_sha256,
                        cert_subject,
                        cert_issuer,
                    });
                }
                Err(HttpError::InsecureRedirect {
                    from_url,
                    to_url,
                    target_host,
                }) => {
                    Self::persist_segments_snapshot(&db, &task.id, &job.segments);
                    (callbacks.on_prompt_required)(PendingHttpPrompt::InsecureRedirect {
                        task_id: task.id.clone(),
                        file_name: task.file_name.clone(),
                        source_url: task.source_url.clone(),
                        was_force_started: task.force_started,
                        from_url,
                        to_url,
                        target_host,
                    });
                }
                Err(err) => {
                    if *job.cancel_tx.borrow() {
                        Self::persist_segments_snapshot(&db, &task.id, &job.segments);
                    } else {
                        Self::persist_segments_snapshot(&db, &task.id, &job.segments);
                        (callbacks.on_failed)(&task.id, err.to_string());
                    }
                }
            }

            if let Ok(mut map) = running_tasks.lock() {
                if let Some(existing) = map.get(&task_id) {
                    if Arc::ptr_eq(existing, &job) {
                        map.remove(&task_id);
                    }
                }
            }
        });
    }

    pub fn cancel(&self, task_id: &str) {
        if let Ok(mut guard) = self.running_tasks.lock() {
            if let Some(job) = guard.remove(task_id) {
                let _ = job.cancel_tx.send(true);
            }
        }
    }

    pub fn cancel_all(&self) {
        let jobs: Vec<Arc<RunningHttpJob>> = if let Ok(mut guard) = self.running_tasks.lock() {
            let drained: Vec<_> = guard.drain().map(|(_, v)| v).collect();
            drained
        } else {
            Vec::new()
        };
        for job in jobs {
            let _ = job.cancel_tx.send(true);
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_download_loop(
        initial_task: DownloadTask,
        job: Arc<RunningHttpJob>,
        cancel_rx: watch::Receiver<bool>,
        db: Database,
        rate_limiter: Arc<TokenBucketRateLimiter>,
        security: Arc<HttpSecurityHelper>,
        overrides: HttpTaskOverrides,
        callbacks: HttpRunnerCallbacks,
    ) -> Result<(), HttpError> {
        let mut task = initial_task;
        (callbacks.on_progress)(&task.id, task.downloaded_bytes, task.total_bytes, 0, None);

        let clean_url = task.source_url.replace(' ', "%20");
        let probe =
            Self::probe_remote_resource(&clean_url, &overrides, &security, &cancel_rx).await?;

        if probe.is_torrent_payload {
            if let Some(bytes) = probe.torrent_bytes {
                let name = probe.file_name.unwrap_or_else(|| task.file_name.clone());
                (callbacks.on_handoff_to_torrent)(&task.id, bytes, name);
                return Ok(());
            }
        }

        let resolved_name = probe
            .file_name
            .filter(|n| !n.trim().is_empty())
            .unwrap_or_else(|| task.file_name.clone());
        let resolved_total = if probe.total_bytes > 0 {
            probe.total_bytes
        } else {
            task.total_bytes
        };
        let resolved_host = probe.final_host.unwrap_or_else(|| task.source_host.clone());
        let accept_ranges = probe.accept_ranges && resolved_total > 0;

        let existing_segments = db.get_segments(&task.id);
        let part_file = storage::part_file_for_task(&task.id, &resolved_name);
        let can_resume = !existing_segments.is_empty()
            && part_file.exists()
            && (task.total_bytes == 0 || task.total_bytes == resolved_total)
            && (task.e_tag.is_none() || probe.e_tag.is_none() || task.e_tag == probe.e_tag)
            && accept_ranges;

        if !can_resume {
            let stage_dir = storage::task_staging_dir(&task.id);
            if let Ok(entries) = std::fs::read_dir(&stage_dir) {
                for entry in entries.flatten() {
                    let _ = std::fs::remove_file(entry.path());
                }
            }
        }

        let desired_segments = if accept_ranges && resolved_total >= MIN_SEGMENT_SIZE_BYTES {
            task.segments.clamp(1, 32) as usize
        } else {
            1
        };

        let initial_segments: Vec<Arc<MutableSegment>> = if can_resume {
            existing_segments
                .into_iter()
                .map(|e| {
                    let seg = Arc::new(MutableSegment::new(
                        e.segment_index,
                        e.start_byte,
                        e.downloaded_bytes,
                        e.end_byte,
                    ));
                    if e.completed
                        || (e.end_byte >= 0 && seg.current_offset() > e.end_byte as u64)
                    {
                        seg.completed.store(true, Ordering::Relaxed);
                    }
                    seg
                })
                .collect()
        } else if accept_ranges && resolved_total > 0 && desired_segments > 1 {
            let chunk_size = resolved_total / desired_segments as u64;
            (0..desired_segments)
                .map(|idx| {
                    let start = (idx as u64) * chunk_size;
                    let end = if idx == desired_segments - 1 {
                        resolved_total - 1
                    } else {
                        ((idx as u64 + 1) * chunk_size) - 1
                    };
                    Arc::new(MutableSegment::new(idx as i32, start, 0, end as i64))
                })
                .collect()
        } else {
            let end = if resolved_total > 0 {
                (resolved_total - 1) as i64
            } else {
                -1
            };
            vec![Arc::new(MutableSegment::new(0, 0, 0, end))]
        };

        task.file_name = resolved_name.clone();
        task.source_host = resolved_host;
        task.total_bytes = resolved_total;
        task.accept_ranges = accept_ranges;
        task.e_tag = probe.e_tag;
        task.last_modified = probe.last_modified;
        task.status = DownloadStatus::Downloading;
        task.status_note = None;
        db.upsert_task(&task);

        if let Ok(mut guard) = job.segments.lock() {
            *guard = initial_segments.clone();
        }
        Self::persist_segments_snapshot(&db, &task.id, &job.segments);

        if let Some(parent) = part_file.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(&part_file)
            .map_err(|e| HttpError::Fatal(format!("Cannot open staging file: {}", e)))?;
        if resolved_total > 0 {
            if let Ok(meta) = file.metadata() {
                if meta.len() < resolved_total {
                    let _ = file.set_len(resolved_total);
                }
            }
        }
        let file = Arc::new(file);

        let next_seg_idx = Arc::new(AtomicU32::new(
            (initial_segments.iter().map(|s| s.index).max().unwrap_or(0) + 1).max(1) as u32,
        ));
        let fatal_error: Arc<Mutex<Option<HttpError>>> = Arc::new(Mutex::new(None));
        let has_fatal = Arc::new(AtomicBool::new(false));
        let (worker_cancel_tx, worker_cancel_rx) = watch::channel(false);

        Self::launch_pending_segments(
            &probe.final_url,
            accept_ranges,
            desired_segments > 1,
            file.clone(),
            job.clone(),
            security.clone(),
            rate_limiter.clone(),
            overrides.clone(),
            next_seg_idx.clone(),
            has_fatal.clone(),
            fatal_error.clone(),
            cancel_rx.clone(),
            worker_cancel_rx.clone(),
        );

        loop {
            if *cancel_rx.borrow() {
                let _ = worker_cancel_tx.send(true);
                Self::persist_segments_snapshot(&db, &task.id, &job.segments);
                return Err(HttpError::Fatal("Cancelled".to_string()));
            }
            if has_fatal.load(Ordering::Relaxed) {
                let _ = worker_cancel_tx.send(true);
                break;
            }
            let (all_done, sum_downloaded) = if let Ok(guard) = job.segments.lock() {
                let done =
                    !guard.is_empty() && guard.iter().all(|s| s.completed.load(Ordering::Relaxed));
                let sum: u64 = guard.iter().map(|s| s.downloaded.load(Ordering::Relaxed)).sum();
                (done, sum)
            } else {
                (false, 0)
            };

            let effective_total = if resolved_total > 0 {
                resolved_total
            } else {
                sum_downloaded
            };
            let speed = job.speed_meter.current_bytes_per_sec();
            (callbacks.on_progress)(&task.id, sum_downloaded, effective_total, speed, None);
            Self::persist_progress_and_segments(
                &db,
                &task.id,
                sum_downloaded,
                effective_total,
                &job.segments,
            );

            if all_done {
                break;
            }
            tokio::time::sleep(Duration::from_millis(450)).await;
        }

        if has_fatal.load(Ordering::Relaxed) {
            let err = fatal_error
                .lock()
                .ok()
                .and_then(|mut g| g.take())
                .unwrap_or_else(|| HttpError::Fatal("Download interrupted".to_string()));

            if matches!(err, HttpError::MultiSegmentRejected { .. }) && desired_segments > 1 {
                has_fatal.store(false, Ordering::Relaxed);
                let _ = file.set_len(resolved_total);
                let end = if resolved_total > 0 {
                    (resolved_total - 1) as i64
                } else {
                    -1
                };
                let single = Arc::new(MutableSegment::new(0, 0, 0, end));
                if let Ok(mut guard) = job.segments.lock() {
                    guard.clear();
                    guard.push(single);
                }
                let (retry_cancel_tx, retry_cancel_rx) = watch::channel(false);
                Self::launch_pending_segments(
                    &probe.final_url,
                    false,
                    false,
                    file.clone(),
                    job.clone(),
                    security.clone(),
                    rate_limiter.clone(),
                    overrides.clone(),
                    next_seg_idx.clone(),
                    has_fatal.clone(),
                    fatal_error.clone(),
                    cancel_rx.clone(),
                    retry_cancel_rx,
                );

                loop {
                    if *cancel_rx.borrow() {
                        let _ = retry_cancel_tx.send(true);
                        Self::persist_segments_snapshot(&db, &task.id, &job.segments);
                        return Err(HttpError::Fatal("Cancelled".to_string()));
                    }
                    if has_fatal.load(Ordering::Relaxed) {
                        let _ = retry_cancel_tx.send(true);
                        let retry_err = fatal_error
                            .lock()
                            .ok()
                            .and_then(|mut g| g.take())
                            .unwrap_or_else(|| HttpError::Fatal("Download interrupted".to_string()));
                        return Err(retry_err);
                    }
                    let (all_done, sum_downloaded) = if let Ok(guard) = job.segments.lock() {
                        let done = !guard.is_empty()
                            && guard.iter().all(|s| s.completed.load(Ordering::Relaxed));
                        let sum: u64 = guard
                            .iter()
                            .map(|s| s.downloaded.load(Ordering::Relaxed))
                            .sum();
                        (done, sum)
                    } else {
                        (false, 0)
                    };
                    let effective_total = if resolved_total > 0 {
                        resolved_total
                    } else {
                        sum_downloaded
                    };
                    let speed = job.speed_meter.current_bytes_per_sec();
                    (callbacks.on_progress)(&task.id, sum_downloaded, effective_total, speed, None);
                    Self::persist_progress_and_segments(
                        &db,
                        &task.id,
                        sum_downloaded,
                        effective_total,
                        &job.segments,
                    );
                    if all_done {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(450)).await;
                }
            } else {
                return Err(err);
            }
        }

        let _ = file.sync_all();
        drop(file);

        let final_total = if resolved_total > 0 {
            resolved_total
        } else {
            part_file.metadata().map(|m| m.len()).unwrap_or(0)
        };

        let safe_name = storage::sanitize_file_name(&resolved_name);
        let temp_final = part_file
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join(&safe_name);
        if temp_final.exists() {
            let _ = std::fs::remove_file(&temp_final);
        }
        if std::fs::rename(&part_file, &temp_final).is_err() {
            let _ = std::fs::copy(&part_file, &temp_final);
            let _ = std::fs::remove_file(&part_file);
        }

        let latest_save_path = db
            .get_task(&task.id)
            .map(|t| t.save_path)
            .unwrap_or_else(|| task.save_path.clone());

        let exported_path =
            storage::export_completed_file(&temp_final, &resolved_name, &latest_save_path);

        if exported_path.is_some() {
            let _ = std::fs::remove_file(&temp_final);
        }

        (callbacks.on_completed)(&task.id, final_total, exported_path);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn launch_pending_segments(
        task_url: &str,
        allow_ranges: bool,
        allow_work_steal: bool,
        file: Arc<File>,
        job: Arc<RunningHttpJob>,
        security: Arc<HttpSecurityHelper>,
        rate_limiter: Arc<TokenBucketRateLimiter>,
        overrides: HttpTaskOverrides,
        next_seg_idx: Arc<AtomicU32>,
        has_fatal: Arc<AtomicBool>,
        fatal_error: Arc<Mutex<Option<HttpError>>>,
        cancel_rx: watch::Receiver<bool>,
        worker_cancel_rx: watch::Receiver<bool>,
    ) {
        let to_launch: Vec<Arc<MutableSegment>> = if let Ok(guard) = job.segments.lock() {
            guard
                .iter()
                .filter(|s| !s.completed.load(Ordering::Relaxed))
                .cloned()
                .collect()
        } else {
            Vec::new()
        };

        for seg in to_launch {
            Self::spawn_segment_worker(
                task_url.to_string(),
                seg,
                allow_ranges,
                allow_work_steal,
                file.clone(),
                job.clone(),
                security.clone(),
                rate_limiter.clone(),
                overrides.clone(),
                next_seg_idx.clone(),
                has_fatal.clone(),
                fatal_error.clone(),
                cancel_rx.clone(),
                worker_cancel_rx.clone(),
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_segment_worker(
        task_url: String,
        seg: Arc<MutableSegment>,
        allow_ranges: bool,
        allow_work_steal: bool,
        file: Arc<File>,
        job: Arc<RunningHttpJob>,
        security: Arc<HttpSecurityHelper>,
        rate_limiter: Arc<TokenBucketRateLimiter>,
        overrides: HttpTaskOverrides,
        next_seg_idx: Arc<AtomicU32>,
        has_fatal: Arc<AtomicBool>,
        fatal_error: Arc<Mutex<Option<HttpError>>>,
        cancel_rx: watch::Receiver<bool>,
        worker_cancel_rx: watch::Receiver<bool>,
    ) {
        tokio::spawn(async move {
            let res = Self::execute_segment_transfer(
                &task_url,
                seg.clone(),
                allow_ranges,
                &file,
                &job.speed_meter,
                &security,
                &rate_limiter,
                &overrides,
                allow_work_steal,
                &cancel_rx,
                &worker_cancel_rx,
            )
            .await;

            match res {
                Ok(()) => {
                    if seg.completed.load(Ordering::Relaxed)
                        && allow_ranges
                        && allow_work_steal
                        && !has_fatal.load(Ordering::Relaxed)
                        && !*cancel_rx.borrow()
                        && !*worker_cancel_rx.borrow()
                    {
                        if let Some(stolen) =
                            Self::try_steal_remaining_tail(&job.segments, &next_seg_idx)
                        {
                            Self::spawn_segment_worker(
                                task_url,
                                stolen,
                                true,
                                true,
                                file,
                                job,
                                security,
                                rate_limiter,
                                overrides,
                                next_seg_idx,
                                has_fatal,
                                fatal_error,
                                cancel_rx,
                                worker_cancel_rx,
                            );
                        }
                    }
                }
                Err(err) => {
                    if !*cancel_rx.borrow() && !*worker_cancel_rx.borrow() {
                        if !has_fatal.swap(true, Ordering::SeqCst) {
                            if let Ok(mut g) = fatal_error.lock() {
                                *g = Some(err);
                            }
                        }
                    }
                }
            }
        });
    }

    fn try_steal_remaining_tail(
        segments: &Arc<Mutex<Vec<Arc<MutableSegment>>>>,
        next_seg_idx: &Arc<AtomicU32>,
    ) -> Option<Arc<MutableSegment>> {
        let mut guard = segments.lock().ok()?;
        let candidate = guard
            .iter()
            .filter(|s| !s.completed.load(Ordering::Relaxed))
            .max_by_key(|s| s.remaining_bytes())?
            .clone();

        let current_pos = candidate.current_offset();
        let old_end = candidate.end_byte.load(Ordering::Relaxed);
        if old_end < 0 {
            return None;
        }
        let old_end_u = old_end as u64;
        if current_pos > old_end_u {
            return None;
        }
        let remaining = old_end_u - current_pos + 1;
        if remaining < MIN_STEAL_REMAINING_BYTES {
            return None;
        }

        let raw_mid = current_pos + (remaining / 2);
        let min_bound = current_pos + 65_536;
        let max_bound = old_end_u.saturating_sub(65_536);
        if min_bound > max_bound {
            return None;
        }
        let split_point = (raw_mid & !0xFFFu64).clamp(min_bound, max_bound);
        if split_point <= current_pos || split_point > old_end_u {
            return None;
        }

        candidate
            .end_byte
            .store((split_point - 1) as i64, Ordering::SeqCst);
        if candidate.current_offset() >= split_point {
            candidate.end_byte.store(old_end, Ordering::SeqCst);
            return None;
        }

        let stolen_idx = next_seg_idx.fetch_add(1, Ordering::Relaxed) as i32;
        let stolen = Arc::new(MutableSegment::new(stolen_idx, split_point, 0, old_end));
        guard.push(stolen.clone());
        Some(stolen)
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_segment_transfer(
        task_url: &str,
        seg: Arc<MutableSegment>,
        accept_ranges: bool,
        file: &Arc<File>,
        speed_meter: &Arc<RollingSpeedMeter>,
        security: &Arc<HttpSecurityHelper>,
        rate_limiter: &Arc<TokenBucketRateLimiter>,
        overrides: &HttpTaskOverrides,
        is_multi_segment: bool,
        cancel_rx: &watch::Receiver<bool>,
        worker_cancel_rx: &watch::Receiver<bool>,
    ) -> Result<(), HttpError> {
        let mut attempt = 0usize;
        loop {
            if *cancel_rx.borrow() || *worker_cancel_rx.borrow() {
                return Err(HttpError::Fatal("Cancelled".to_string()));
            }
            let start_offset = seg.current_offset();
            let end_bound = seg.end_byte.load(Ordering::Relaxed);
            if accept_ranges && end_bound >= 0 && start_offset > end_bound as u64 {
                seg.completed.store(true, Ordering::Relaxed);
                return Ok(());
            }

            let range_hdr = if accept_ranges && end_bound >= 0 {
                Some(format!("bytes={}-{}", start_offset, end_bound))
            } else {
                None
            };

            let resp_res = security
                .execute_guarded(task_url, Method::GET, range_hdr, overrides)
                .await;

            let mut resp = match resp_res {
                Ok(r) => r,
                Err(HttpError::TransientRetryable { delay_ms, message }) => {
                    if attempt >= MAX_TRANSIENT_RETRIES {
                        return Err(HttpError::Fatal(message));
                    }
                    attempt += 1;
                    tokio::time::sleep(Duration::from_millis(
                        delay_ms.unwrap_or_else(|| backoff_ms(attempt)),
                    ))
                    .await;
                    continue;
                }
                Err(e) => return Err(e),
            };

            let code = resp.status().as_u16();
            if !resp.status().is_success() && code != 206 {
                if code == 404 || code == 410 {
                    return Err(HttpError::RemoteFileNotFound {
                        code,
                        message: format!("File not found on server (HTTP {})", code),
                    });
                }
                if is_multi_segment && matches!(code, 403 | 416 | 429 | 503) {
                    return Err(HttpError::MultiSegmentRejected {
                        code,
                        message: format!("HTTP {} on parallel range request", code),
                    });
                }
                if matches!(code, 429 | 500 | 502 | 503 | 504) && attempt < MAX_TRANSIENT_RETRIES {
                    let retry_after = resp
                        .headers()
                        .get(RETRY_AFTER)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.parse::<u64>().ok())
                        .map(|sec| sec.clamp(1, 6) * 1000);
                    attempt += 1;
                    tokio::time::sleep(Duration::from_millis(
                        retry_after.unwrap_or_else(|| backoff_ms(attempt)),
                    ))
                    .await;
                    continue;
                }
                return Err(HttpError::Fatal(format!("HTTP {}", code)));
            }

            if accept_ranges && start_offset > 0 && code == 200 {
                return Err(HttpError::MultiSegmentRejected {
                    code: 200,
                    message: "Server ignored Range header".to_string(),
                });
            }

            let mut stream_err: Option<HttpError> = None;
            loop {
                if *cancel_rx.borrow() || *worker_cancel_rx.borrow() {
                    return Err(HttpError::Fatal("Cancelled".to_string()));
                }
                let cur_end = seg.end_byte.load(Ordering::Relaxed);
                let cur_off = seg.current_offset();
                if accept_ranges && cur_end >= 0 && cur_off > cur_end as u64 {
                    break;
                }

                match resp.chunk().await {
                    Ok(Some(chunk)) => {
                        if chunk.is_empty() {
                            continue;
                        }
                        let latest_end = seg.end_byte.load(Ordering::Relaxed);
                        let write_off = seg.current_offset();
                        let to_write = if accept_ranges && latest_end >= 0 {
                            let end_u = latest_end as u64;
                            if write_off > end_u {
                                0
                            } else {
                                (chunk.len() as u64).min(end_u - write_off + 1) as usize
                            }
                        } else {
                            chunk.len()
                        };
                        if to_write == 0 {
                            break;
                        }

                        rate_limiter.acquire(to_write).await;

                        let slice = &chunk[..to_write];
                        let file_ref = file.clone();
                        let bytes_owned = slice.to_vec();
                        let write_res = tokio::task::spawn_blocking(move || {
                            write_all_at_offset(&file_ref, write_off, &bytes_owned)
                        })
                        .await
                        .map_err(|e| HttpError::Fatal(e.to_string()))?;

                        if let Err(io_err) = write_res {
                            return Err(HttpError::Fatal(format!("Disk write error: {}", io_err)));
                        }

                        seg.downloaded.fetch_add(to_write as u64, Ordering::Relaxed);
                        speed_meter.record(to_write as u64);

                        let after_end = seg.end_byte.load(Ordering::Relaxed);
                        if accept_ranges && after_end >= 0 && seg.current_offset() > after_end as u64
                        {
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(err) => {
                        if attempt >= MAX_TRANSIENT_RETRIES {
                            stream_err = Some(HttpError::Fatal(err.to_string()));
                        } else if !accept_ranges && seg.downloaded.load(Ordering::Relaxed) > 0 {
                            stream_err = Some(HttpError::Fatal(err.to_string()));
                        } else {
                            stream_err = Some(HttpError::TransientRetryable {
                                delay_ms: None,
                                message: err.to_string(),
                            });
                        }
                        break;
                    }
                }
            }

            match stream_err {
                None => {
                    seg.completed.store(true, Ordering::Relaxed);
                    return Ok(());
                }
                Some(HttpError::TransientRetryable { delay_ms, .. }) => {
                    attempt += 1;
                    tokio::time::sleep(Duration::from_millis(
                        delay_ms.unwrap_or_else(|| backoff_ms(attempt)),
                    ))
                    .await;
                }
                Some(err) => return Err(err),
            }
        }
    }

    async fn probe_remote_resource(
        raw_url: &str,
        overrides: &HttpTaskOverrides,
        security: &HttpSecurityHelper,
        cancel_rx: &watch::Receiver<bool>,
    ) -> Result<ProbeResult, HttpError> {
        match security
            .execute_guarded(raw_url, Method::HEAD, None, overrides)
            .await
        {
            Ok(resp) if resp.status().is_success() => {
                let probe = extract_probe_from_response(&resp, false);
                if !probe.is_torrent_payload && probe.total_bytes > 0 {
                    return Ok(probe);
                }
            }
            Err(
                err @ (HttpError::AuthRequired { .. }
                | HttpError::UntrustedSsl { .. }
                | HttpError::InsecureRedirect { .. }),
            ) => return Err(err),
            _ => {}
        }

        let mut use_range_probe = true;
        let mut attempt = 0usize;
        loop {
            if *cancel_rx.borrow() {
                return Err(HttpError::Fatal("Cancelled".to_string()));
            }
            let range_hdr = if use_range_probe {
                Some("bytes=0-0".to_string())
            } else {
                None
            };
            let resp = match security
                .execute_guarded(raw_url, Method::GET, range_hdr, overrides)
                .await
            {
                Ok(r) => r,
                Err(HttpError::TransientRetryable { .. }) if attempt < MAX_TRANSIENT_RETRIES => {
                    attempt += 1;
                    tokio::time::sleep(Duration::from_millis(backoff_ms(attempt))).await;
                    continue;
                }
                Err(e) => return Err(e),
            };

            let code = resp.status().as_u16();
            if use_range_probe && matches!(code, 416 | 400 | 501) {
                use_range_probe = false;
                continue;
            }
            if code == 404 || code == 410 {
                return Err(HttpError::RemoteFileNotFound {
                    code,
                    message: format!("File not found on server (HTTP {})", code),
                });
            }
            if !resp.status().is_success() && code != 206 {
                if matches!(code, 429 | 502 | 503 | 504) && attempt < MAX_TRANSIENT_RETRIES {
                    attempt += 1;
                    tokio::time::sleep(Duration::from_millis(backoff_ms(attempt))).await;
                    continue;
                }
                return Err(HttpError::Fatal(format!("HTTP {}", code)));
            }

            let probe_meta = extract_probe_from_response(&resp, use_range_probe);
            if probe_meta.is_torrent_payload {
                let final_url_str = probe_meta.final_url.clone();
                let torrent_bytes = if code == 200 {
                    Self::read_bounded_body(resp, MAX_TORRENT_PAYLOAD_BYTES).await?
                } else {
                    drop(resp);
                    let full_resp = security
                        .execute_guarded(&final_url_str, Method::GET, None, overrides)
                        .await?;
                    let full_code = full_resp.status().as_u16();
                    if full_code == 404 || full_code == 410 {
                        return Err(HttpError::RemoteFileNotFound {
                            code: full_code,
                            message: format!("File not found on server (HTTP {})", full_code),
                        });
                    }
                    if !full_resp.status().is_success() {
                        return Err(HttpError::Fatal(format!("HTTP {}", full_code)));
                    }
                    Self::read_bounded_body(full_resp, MAX_TORRENT_PAYLOAD_BYTES).await?
                };
                if !torrent_bytes.is_empty() {
                    return Ok(ProbeResult {
                        torrent_bytes: Some(torrent_bytes),
                        ..probe_meta
                    });
                }
            }

            return Ok(probe_meta);
        }
    }

    async fn read_bounded_body(
        mut resp: Response,
        max_bytes: usize,
    ) -> Result<Vec<u8>, HttpError> {
        let mut buf = Vec::new();
        while let Some(chunk) = resp
            .chunk()
            .await
            .map_err(|e| HttpError::Fatal(e.to_string()))?
        {
            if buf.len() + chunk.len() > max_bytes {
                return Err(HttpError::Fatal(
                    "Torrent metadata response exceeded 16 MB limit".to_string(),
                ));
            }
            buf.extend_from_slice(&chunk);
        }
        Ok(buf)
    }

    fn persist_segments_snapshot(
        db: &Database,
        task_id: &str,
        segments: &Arc<Mutex<Vec<Arc<MutableSegment>>>>,
    ) {
        let snapshot: Vec<DownloadSegment> = if let Ok(guard) = segments.lock() {
            guard
                .iter()
                .map(|seg| DownloadSegment {
                    task_id: task_id.to_string(),
                    segment_index: seg.index,
                    start_byte: seg.start_byte,
                    end_byte: seg.end_byte.load(Ordering::Relaxed),
                    downloaded_bytes: seg.downloaded.load(Ordering::Relaxed),
                    completed: seg.completed.load(Ordering::Relaxed),
                })
                .collect()
        } else {
            return;
        };
        db.replace_segments(task_id, &snapshot);
    }

    fn persist_progress_and_segments(
        db: &Database,
        task_id: &str,
        downloaded: u64,
        total: u64,
        segments: &Arc<Mutex<Vec<Arc<MutableSegment>>>>,
    ) {
        if let Some(mut current) = db.get_task(task_id) {
            current.downloaded_bytes = downloaded;
            current.total_bytes = total.max(current.total_bytes);
            db.upsert_task(&current);
        }
        Self::persist_segments_snapshot(db, task_id, segments);
    }
}

fn backoff_ms(attempt: usize) -> u64 {
    match attempt {
        1 => 700,
        2 => 1500,
        _ => 3000,
    }
}

fn extract_probe_from_response(resp: &Response, is_range_probe: bool) -> ProbeResult {
    let headers = resp.headers();
    let content_range = headers
        .get(CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());
    let total_from_range = content_range
        .as_deref()
        .and_then(|s| s.rsplit('/').next())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0);
    let content_length = headers
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0);

    let code = resp.status().as_u16();
    let total_bytes = if total_from_range > 0 {
        total_from_range
    } else if !is_range_probe && content_length > 0 {
        content_length
    } else if is_range_probe && code == 200 && content_length > 0 {
        content_length
    } else {
        0
    };

    let accept_ranges = code == 206
        || headers
            .get(ACCEPT_RANGES)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_ascii_lowercase().contains("bytes"))
            .unwrap_or(false);

    let disp_name = headers
        .get(CONTENT_DISPOSITION)
        .and_then(|v| v.to_str().ok())
        .and_then(parse_content_disposition_filename);

    let fallback_url_name = resp
        .url()
        .path_segments()
        .and_then(|segs| segs.last())
        .map(|s| s.trim())
        .filter(|s| !s.is_empty() && *s != "/")
        .map(|s| percent_decode_lossy(s));

    let content_type = headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_ascii_lowercase();

    let looks_like_torrent = content_type.contains("bittorrent")
        || disp_name
            .as_deref()
            .map(|n| n.to_ascii_lowercase().ends_with(".torrent"))
            .unwrap_or(false)
        || fallback_url_name
            .as_deref()
            .map(|n| n.to_ascii_lowercase().ends_with(".torrent"))
            .unwrap_or(false);

    ProbeResult {
        final_url: resp.url().to_string(),
        final_host: resp.url().host_str().map(|s| s.to_string()),
        file_name: disp_name.or(fallback_url_name),
        total_bytes,
        accept_ranges,
        e_tag: headers
            .get(ETAG)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string()),
        last_modified: headers
            .get(LAST_MODIFIED)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string()),
        is_torrent_payload: looks_like_torrent,
        torrent_bytes: None,
    }
}

fn parse_content_disposition_filename(header: &str) -> Option<String> {
    if let Ok(star_re) = Regex::new(r#"(?i)filename\*\s*=\s*(?:UTF-8''|utf-8'')?([^;]+)"#) {
        if let Some(caps) = star_re.captures(header) {
            if let Some(m) = caps.get(1) {
                let raw = m.as_str().trim().trim_matches('"');
                let decoded = percent_decode_lossy(raw);
                if !decoded.is_empty() {
                    return Some(decoded);
                }
            }
        }
    }
    if let Ok(reg_re) = Regex::new(r#"(?i)filename\s*=\s*"?([^";]+)"?"#) {
        if let Some(caps) = reg_re.captures(header) {
            if let Some(m) = caps.get(1) {
                let trimmed = m.as_str().trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_string());
                }
            }
        }
    }
    None
}

pub fn percent_decode_lossy(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(h), Some(l)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push((h << 4) | l);
                i += 3;
                continue;
            }
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[cfg(unix)]
fn write_all_at_offset(file: &File, mut offset: u64, mut data: &[u8]) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    while !data.is_empty() {
        let n = file.write_at(data, offset)?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "Failed to write data",
            ));
        }
        data = &data[n..];
        offset += n as u64;
    }
    Ok(())
}

#[cfg(windows)]
fn write_all_at_offset(file: &File, mut offset: u64, mut data: &[u8]) -> std::io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !data.is_empty() {
        let n = file.seek_write(data, offset)?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "Failed to write data",
            ));
        }
        data = &data[n..];
        offset += n as u64;
    }
    Ok(())
}
