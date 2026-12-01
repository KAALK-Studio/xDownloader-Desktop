use crate::db::Database;
use crate::http_runner::percent_decode_lossy;
use crate::models::{DownloadSourceType, DownloadTask, TorrentFileItem};
use crate::storage;
use librqbit::api::{Api, TorrentIdOrHash};
use librqbit::limits::LimitsConfig;
use librqbit::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, ListenerOptions, ManagedTorrent, Session,
    SessionOptions, SessionPersistenceConfig,
};
use std::collections::{HashMap, HashSet};
use std::num::NonZeroU32;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex as AsyncMutex;

#[derive(Debug, Clone)]
pub struct TorrentLiveStats {
    pub downloaded_bytes: u64,
    pub total_bytes: u64,
    pub download_bps: u64,
    pub upload_bps: u64,
    pub is_seeding: bool,
    pub is_finished: bool,
    pub state_note: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ParsedTorrentFileEntry {
    pub file_index: usize,
    pub relative_path: String,
    pub size_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct ParsedTorrentData {
    pub name: String,
    pub info_hash_hex: String,
    pub total_bytes: u64,
    pub trackers: Vec<String>,
    pub files: Vec<ParsedTorrentFileEntry>,
    pub bencoded_bytes: Vec<u8>,
}

#[derive(Clone)]
pub struct TorrentEngineCallbacks {
    pub on_finished: Arc<dyn Fn(&str, u64, Vec<String>) + Send + Sync>,
    pub on_error: Arc<dyn Fn(&str, String) + Send + Sync>,
}

struct ManagedEntry {
    rqbit_id: usize,
    handle: Arc<ManagedTorrent>,
    finished_exported: bool,
}

pub struct TorrentEngine {
    db: Database,
    callbacks: TorrentEngineCallbacks,
    session_lock: AsyncMutex<()>,
    session: std::sync::Mutex<Option<Arc<Session>>>,
    api: std::sync::Mutex<Option<Api>>,
    entries: std::sync::Mutex<HashMap<String, ManagedEntry>>,
    http_client: reqwest::Client,
}

impl TorrentEngine {
    pub fn new(db: Database, callbacks: TorrentEngineCallbacks) -> Self {
        Self {
            db,
            callbacks,
            session_lock: AsyncMutex::new(()),
            session: std::sync::Mutex::new(None),
            api: std::sync::Mutex::new(None),
            entries: std::sync::Mutex::new(HashMap::new()),
            http_client: reqwest::Client::builder()
                .timeout(Duration::from_secs(25))
                .build()
                .unwrap_or_default(),
        }
    }

    pub async fn ensure_started(&self) -> Result<(Arc<Session>, Api), String> {
        if let (Some(sess), Some(api)) = (
            self.session.lock().ok().and_then(|g| g.clone()),
            self.api.lock().ok().and_then(|g| g.clone()),
        ) {
            return Ok((sess, api));
        }

        let _init_guard = self.session_lock.lock().await;
        if let (Some(sess), Some(api)) = (
            self.session.lock().ok().and_then(|g| g.clone()),
            self.api.lock().ok().and_then(|g| g.clone()),
        ) {
            return Ok((sess, api));
        }

        let default_dir = storage::default_download_folder();
        let _ = std::fs::create_dir_all(&default_dir);
        let persistence_dir = storage::app_data_dir().join("rqbit_state");
        let _ = std::fs::create_dir_all(&persistence_dir);

        let opts = SessionOptions {
            disable_dht: false,
            fastresume: true,
            persistence: Some(SessionPersistenceConfig::Json {
                folder: Some(persistence_dir),
            }),
            listen: Some(ListenerOptions {
                enable_upnp_port_forwarding: true,
                ..Default::default()
            }),
            ratelimits: LimitsConfig {
                download_bps: None,
                upload_bps: None,
            },
            ..Default::default()
        };

        let sess = Session::new_with_opts(default_dir, opts)
            .await
            .map_err(|e| format!("BitTorrent session init failed: {}", e))?;
        let api = Api::new(sess.clone(), None, None);

        if let Ok(mut g) = self.session.lock() {
            *g = Some(sess.clone());
        }
        if let Ok(mut g) = self.api.lock() {
            *g = Some(api.clone());
        }
        Ok((sess, api))
    }

    pub async fn stop_session(&self) {
        let sess = self.session.lock().ok().and_then(|mut g| g.take());
        if let Ok(mut g) = self.api.lock() {
            *g = None;
        }
        if let Ok(mut g) = self.entries.lock() {
            g.clear();
        }
        if let Some(s) = sess {
            s.stop().await;
        }
    }

    pub fn apply_rate_limits(&self, download_bps: u64, upload_bps: u64) {
        if let Some(sess) = self.session.lock().ok().and_then(|g| g.clone()) {
            let dl = if download_bps == 0 {
                None
            } else {
                NonZeroU32::new(download_bps.min(u32::MAX as u64) as u32)
            };
            let ul = if upload_bps == 0 {
                None
            } else {
                NonZeroU32::new(upload_bps.min(u32::MAX as u64) as u32)
            };
            sess.ratelimits.set_download_bps(dl);
            sess.ratelimits.set_upload_bps(ul);
        }
    }

    pub fn parse_torrent_bytes(bytes: &[u8]) -> Option<ParsedTorrentData> {
        parse_torrent_bytes_bencode(bytes)
    }

    pub async fn fetch_magnet_metadata(
        &self,
        magnet_uri: &str,
        timeout_secs: u64,
    ) -> Option<ParsedTorrentData> {
        let (sess, api) = self.ensure_started().await.ok()?;
        let magnet_hash = extract_magnet_info_hash(magnet_uri);
        let magnet_trackers = extract_magnet_trackers(magnet_uri);

        let opts = AddTorrentOptions {
            paused: true,
            overwrite: true,
            list_only: true,
            trackers: if magnet_trackers.is_empty() {
                None
            } else {
                Some(magnet_trackers.clone())
            },
            ..Default::default()
        };

        let fut = sess.add_torrent(AddTorrent::from_url(magnet_uri), Some(opts));
        let added = tokio::time::timeout(Duration::from_secs(timeout_secs), fut)
            .await
            .ok()?
            .ok()?;

        match added {
            AddTorrentResponse::ListOnly(list_only) => {
                let mut files = Vec::new();
                let mut total_bytes: u64 = 0;
                if let Ok(details_val) = serde_json::to_value(&list_only.info) {
                    if let Some(arr) = details_val.get("files").and_then(|v| v.as_array()) {
                        for (idx, item) in arr.iter().enumerate() {
                            let path_str = item
                                .get("name")
                                .and_then(|v| v.as_str())
                                .or_else(|| item.get("path").and_then(|v| v.as_str()))
                                .unwrap_or("file.bin")
                                .replace('\\', "/");
                            let len = item
                                .get("length")
                                .and_then(|v| v.as_u64())
                                .unwrap_or(0);
                            total_bytes += len;
                            files.push(ParsedTorrentFileEntry {
                                file_index: idx,
                                relative_path: path_str,
                                size_bytes: len,
                            });
                        }
                    } else if let Some(len) = details_val.get("length").and_then(|v| v.as_u64()) {
                        let single_name = details_val
                            .get("name")
                            .and_then(|v| v.as_str())
                            .unwrap_or("magnet-transfer");
                        total_bytes = len;
                        files.push(ParsedTorrentFileEntry {
                            file_index: 0,
                            relative_path: single_name.to_string(),
                            size_bytes: len,
                        });
                    }
                }
                let name = list_only
                    .info
                    .name
                    .as_ref()
                    .map(|s| s.to_string())
                    .filter(|s| !s.is_empty())
                    .or_else(|| extract_magnet_display_name(magnet_uri))
                    .unwrap_or_else(|| "magnet-transfer".to_string());

                let hash_hex = format!("{:?}", list_only.info_hash)
                    .trim_matches('"')
                    .to_ascii_lowercase();

                Some(ParsedTorrentData {
                    name,
                    info_hash_hex: if hash_hex.len() == 40 {
                        hash_hex
                    } else {
                        magnet_hash.unwrap_or_default()
                    },
                    total_bytes,
                    trackers: magnet_trackers,
                    files,
                    bencoded_bytes: Vec::new(),
                })
            }
            AddTorrentResponse::Added(id, handle)
            | AddTorrentResponse::AlreadyManaged(id, handle) => {
                let details = api.api_torrent_details(TorrentIdOrHash::Id(id)).ok()?;
                let val = serde_json::to_value(&details).ok()?;
                let files = extract_files_from_details_json(&val);
                let total_bytes: u64 = files.iter().map(|f| f.size_bytes).sum();
                let name = val
                    .get("name")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
                    .or_else(|| extract_magnet_display_name(magnet_uri))
                    .unwrap_or_else(|| "magnet-transfer".to_string());
                let hash_hex = val
                    .get("info_hash")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_ascii_lowercase())
                    .or(magnet_hash)
                    .unwrap_or_default();
                drop(handle);
                Some(ParsedTorrentData {
                    name,
                    info_hash_hex: hash_hex,
                    total_bytes,
                    trackers: magnet_trackers,
                    files,
                    bencoded_bytes: Vec::new(),
                })
            }
        }
    }

    pub async fn prepare_torrent_task_from_source(&self, task: DownloadTask) -> DownloadTask {
        let local_torrent_file = storage::torrent_file_for_task(&task.id);
        let explicit_bytes = task
            .torrent_file_path
            .as_deref()
            .and_then(|p| storage::read_bytes_bounded(&PathBuf::from(p), 16 * 1024 * 1024));

        let bytes: Option<Vec<u8>> = if local_torrent_file.exists() {
            storage::read_bytes_bounded(&local_torrent_file, 16 * 1024 * 1024)
        } else if explicit_bytes.is_some() {
            explicit_bytes
        } else if task.source_url.starts_with("http://") || task.source_url.starts_with("https://")
        {
            match self.http_client.get(&task.source_url).send().await {
                Ok(resp) if resp.status().is_success() => {
                    resp.bytes().await.ok().map(|b| b.to_vec())
                }
                _ => None,
            }
        } else if task.source_url.starts_with("file://")
            || PathBuf::from(&task.source_url).exists()
        {
            storage::read_bytes_from_source_path(&task.source_url, 16 * 1024 * 1024)
        } else {
            None
        };

        if let Some(raw_bytes) = bytes {
            if let Some(parsed) = Self::parse_torrent_bytes(&raw_bytes) {
                if let Some(parent) = local_torrent_file.parent() {
                    let _ = std::fs::create_dir_all(parent);
                }
                let _ = std::fs::write(&local_torrent_file, &raw_bytes);
                return self.save_parsed_torrent_to_db(
                    task,
                    &parsed,
                    Some(local_torrent_file.to_string_lossy().to_string()),
                );
            }
        }

        if task.source_url.to_ascii_lowercase().starts_with("magnet:") {
            let hash = extract_magnet_info_hash(&task.source_url).or(task.info_hash.clone());
            let trackers = if task.trackers.is_empty() {
                extract_magnet_trackers(&task.source_url)
            } else {
                task.trackers.clone()
            };
            let mut out = task;
            out.info_hash = hash;
            out.trackers = trackers;
            return out;
        }

        task
    }

    pub async fn start_or_resume(&self, task: DownloadTask, start_paused: bool) {
        let (sess, api) = match self.ensure_started().await {
            Ok(pair) => pair,
            Err(err) => {
                (self.callbacks.on_error)(&task.id, err);
                return;
            }
        };

        let existing = self
            .entries
            .lock()
            .ok()
            .and_then(|g| g.get(&task.id).map(|e| e.handle.clone()));

        if let Some(handle) = existing {
            if start_paused {
                let _ = sess.pause(&handle).await;
            } else {
                let _ = sess.unpause(&handle).await;
            }
            return;
        }

        let mut working = task.clone();
        if !working.source_url.to_ascii_lowercase().starts_with("magnet:") {
            working = self.prepare_torrent_task_from_source(working).await;
            self.db.upsert_task(&working);
        }

        let stage_dir = storage::task_staging_dir(&working.id);
        let db_files = self.db.get_torrent_files(&working.id);
        let only_files: Option<Vec<usize>> = if !db_files.is_empty() {
            Some(
                db_files
                    .iter()
                    .filter(|f| f.selected)
                    .map(|f| f.file_index)
                    .collect(),
            )
        } else {
            None
        };

        let torrent_path = working
            .torrent_file_path
            .as_deref()
            .map(PathBuf::from)
            .filter(|p| p.exists())
            .or_else(|| {
                let p = storage::torrent_file_for_task(&working.id);
                if p.exists() {
                    Some(p)
                } else {
                    None
                }
            });

        let add_source = if let Some(path) = torrent_path {
            match storage::read_bytes_bounded(&path, 16 * 1024 * 1024) {
                Some(bytes) if !bytes.is_empty() => AddTorrent::from_bytes(bytes),
                _ => {
                    (self.callbacks.on_error)(
                        &working.id,
                        "Unable to read .torrent file from storage".to_string(),
                    );
                    return;
                }
            }
        } else if working.source_url.to_ascii_lowercase().starts_with("magnet:") {
            AddTorrent::from_url(&working.source_url)
        } else {
            AddTorrent::from_url(&working.source_url)
        };

        let opts = AddTorrentOptions {
            paused: start_paused,
            overwrite: true,
            only_files,
            output_folder: Some(stage_dir.to_string_lossy().to_string()),
            trackers: if working.trackers.is_empty() {
                None
            } else {
                Some(working.trackers.clone())
            },
            ..Default::default()
        };

        match sess.add_torrent(add_source, Some(opts)).await {
            Ok(AddTorrentResponse::Added(id, handle))
            | Ok(AddTorrentResponse::AlreadyManaged(id, handle)) => {
                if let Ok(mut guard) = self.entries.lock() {
                    guard.insert(
                        working.id.clone(),
                        ManagedEntry {
                            rqbit_id: id,
                            handle: handle.clone(),
                            finished_exported: false,
                        },
                    );
                }
                if self.db.get_torrent_files(&working.id).is_empty() {
                    if let Ok(details) = api.api_torrent_details(TorrentIdOrHash::Id(id)) {
                        if let Ok(val) = serde_json::to_value(&details) {
                            self.sync_details_json_to_db(&working, &val);
                        }
                    }
                }
            }
            Ok(AddTorrentResponse::ListOnly(_)) => {}
            Err(err) => {
                (self.callbacks.on_error)(&working.id, format!("Torrent failed: {}", err));
            }
        }
    }

    pub async fn pause(&self, task_id: &str) {
        let sess = self.session.lock().ok().and_then(|g| g.clone());
        let handle = self
            .entries
            .lock()
            .ok()
            .and_then(|g| g.get(task_id).map(|e| e.handle.clone()));
        if let (Some(s), Some(h)) = (sess, handle) {
            let _ = s.pause(&h).await;
        }
    }

    pub async fn stop(&self, task_id: &str) {
        self.pause(task_id).await;
    }

    pub async fn remove(&self, task_id: &str, delete_files: bool) {
        let sess = self.session.lock().ok().and_then(|g| g.clone());
        let entry_id = self
            .entries
            .lock()
            .ok()
            .and_then(|mut g| g.remove(task_id).map(|e| e.rqbit_id));
        if let (Some(s), Some(id)) = (sess, entry_id) {
            let _ = s.delete(TorrentIdOrHash::Id(id), delete_files).await;
        }
    }

    pub async fn update_file_selection(&self, task_id: &str, files: &[TorrentFileItem]) {
        let sess = self.session.lock().ok().and_then(|g| g.clone());
        let handle = self
            .entries
            .lock()
            .ok()
            .and_then(|mut g| {
                if let Some(entry) = g.get_mut(task_id) {
                    if files.iter().any(|f| f.selected) {
                        entry.finished_exported = false;
                    }
                    Some(entry.handle.clone())
                } else {
                    None
                }
            });
        if let (Some(s), Some(h)) = (sess, handle) {
            let selected_set: HashSet<usize> = files
                .iter()
                .filter(|f| f.selected)
                .map(|f| f.file_index)
                .collect();
            let _ = s.update_only_files(&h, &selected_set).await;
        }
    }

    pub fn has_active_handle(&self, task_id: &str) -> bool {
        self.entries
            .lock()
            .ok()
            .map(|g| g.contains_key(task_id))
            .unwrap_or(false)
    }

    pub async fn prefetch_task_metadata(&self, task: &DownloadTask) -> bool {
        if task.source_type == DownloadSourceType::Http {
            return false;
        }
        if !self.db.get_torrent_files(&task.id).is_empty() {
            return true;
        }

        if let Some((rqbit_id, api)) = self
            .entries
            .lock()
            .ok()
            .and_then(|g| g.get(&task.id).map(|e| e.rqbit_id))
            .zip(self.api.lock().ok().and_then(|g| g.clone()))
        {
            if let Ok(details) = api.api_torrent_details(TorrentIdOrHash::Id(rqbit_id)) {
                if let Ok(val) = serde_json::to_value(&details) {
                    let files = extract_files_from_details_json(&val);
                    if !files.is_empty() {
                        self.sync_details_json_to_db(task, &val);
                        return true;
                    }
                }
            }
            return false;
        }

        if task.source_type == DownloadSourceType::Torrent {
            let updated = self.prepare_torrent_task_from_source(task.clone()).await;
            self.db.upsert_task(&updated);
            return !self.db.get_torrent_files(&task.id).is_empty();
        }

        if let Some(parsed) = self.fetch_magnet_metadata(&task.source_url, 25).await {
            let updated = self.save_parsed_torrent_to_db(task.clone(), &parsed, None);
            self.db.upsert_task(&updated);
            return !parsed.files.is_empty();
        }

        false
    }

    pub async fn poll_task_stats(&self, task: &DownloadTask) -> Option<TorrentLiveStats> {
        let (rqbit_id, handle, already_exported) = self.entries.lock().ok().and_then(|g| {
            g.get(&task.id)
                .map(|e| (e.rqbit_id, e.handle.clone(), e.finished_exported))
        })?;

        let stats = handle.stats();
        let val = serde_json::to_value(&stats).ok()?;

        let progress_bytes = val
            .get("progress_bytes")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let total_bytes = val
            .get("total_bytes")
            .and_then(|v| v.as_u64())
            .unwrap_or(task.total_bytes);
        let finished = val
            .get("finished")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let error_msg = val
            .get("error")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        let state_str = val
            .get("state")
            .and_then(|v| v.as_str())
            .unwrap_or("live");

        let live = val.get("live");
        let dl_mbps = live
            .and_then(|l| l.get("download_speed"))
            .and_then(|s| s.get("mbps"))
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0);
        let ul_mbps = live
            .and_then(|l| l.get("upload_speed"))
            .and_then(|s| s.get("mbps"))
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0);
        let download_bps = ((dl_mbps * 1_048_576.0).max(0.0)) as u64;
        let upload_bps = ((ul_mbps * 1_048_576.0).max(0.0)) as u64;

        let peers_live = live
            .and_then(|l| l.get("snapshot"))
            .and_then(|s| s.get("peer_stats"))
            .and_then(|p| p.get("live"))
            .and_then(|v| v.as_u64())
            .unwrap_or(0);

        if self.db.get_torrent_files(&task.id).is_empty() && total_bytes > 0 {
            if let Some(api) = self.api.lock().ok().and_then(|g| g.clone()) {
                if let Ok(details) = api.api_torrent_details(TorrentIdOrHash::Id(rqbit_id)) {
                    if let Ok(dval) = serde_json::to_value(&details) {
                        self.sync_details_json_to_db(task, &dval);
                    }
                }
            }
        }

        if let Some(err) = error_msg {
            (self.callbacks.on_error)(&task.id, err.clone());
            return Some(TorrentLiveStats {
                downloaded_bytes: progress_bytes,
                total_bytes,
                download_bps: 0,
                upload_bps: 0,
                is_seeding: false,
                is_finished: false,
                state_note: Some(err),
            });
        }

        if finished && !already_exported && total_bytes > 0 {
            if let Ok(mut guard) = self.entries.lock() {
                if let Some(entry) = guard.get_mut(&task.id) {
                    entry.finished_exported = true;
                }
            }
            let exported = self.export_completed_torrent_files(task);
            (self.callbacks.on_finished)(&task.id, total_bytes, exported);
        }

        let note = if state_str.eq_ignore_ascii_case("initializing") {
            Some("Checking pieces / metadata...".to_string())
        } else if total_bytes == 0 {
            Some(format!("Resolving metadata ({} peers)", peers_live))
        } else if peers_live == 0 && !finished {
            Some("0 peers connected".to_string())
        } else {
            None
        };

        Some(TorrentLiveStats {
            downloaded_bytes: progress_bytes,
            total_bytes,
            download_bps,
            upload_bps,
            is_seeding: finished && live.is_some(),
            is_finished: finished,
            state_note: note,
        })
    }

    fn export_completed_torrent_files(&self, task: &DownloadTask) -> Vec<String> {
        let stage_dir = storage::task_staging_dir(&task.id);
        let db_files = self.db.get_torrent_files(&task.id);
        let mut exported = Vec::new();
        if db_files.is_empty() {
            collect_and_export_dir(&stage_dir, &stage_dir, &task.save_path, &mut exported);
        } else {
            for f in db_files {
                if !f.selected {
                    continue;
                }
                let local_file = stage_dir.join(&f.relative_path);
                if local_file.exists() && local_file.is_file() {
                    if let Some(dest) =
                        storage::export_completed_file(&local_file, &f.relative_path, &task.save_path)
                    {
                        exported.push(dest);
                    }
                }
            }
        }
        exported
    }

    fn sync_details_json_to_db(&self, task: &DownloadTask, val: &serde_json::Value) {
        let files = extract_files_from_details_json(val);
        if files.is_empty() {
            return;
        }
        let existing_sel: HashMap<usize, bool> = self
            .db
            .get_torrent_files(&task.id)
            .into_iter()
            .map(|f| (f.file_index, f.selected))
            .collect();
        let entities: Vec<TorrentFileItem> = files
            .iter()
            .map(|f| TorrentFileItem {
                task_id: task.id.clone(),
                file_index: f.file_index,
                relative_path: f.relative_path.clone(),
                size_bytes: f.size_bytes,
                downloaded_bytes: 0,
                selected: *existing_sel.get(&f.file_index).unwrap_or(&true),
            })
            .collect();
        self.db.replace_torrent_files(&task.id, &entities);

        let selected_total: u64 = entities
            .iter()
            .filter(|f| f.selected)
            .map(|f| f.size_bytes)
            .sum();

        if let Some(mut latest) = self.db.get_task(&task.id) {
            if let Some(name) = val.get("name").and_then(|v| v.as_str()) {
                if !name.trim().is_empty() {
                    latest.file_name = name.to_string();
                }
            }
            if let Some(hash) = val.get("info_hash").and_then(|v| v.as_str()) {
                if !hash.is_empty() {
                    latest.info_hash = Some(hash.to_ascii_lowercase());
                }
            }
            if selected_total > 0 {
                latest.total_bytes = selected_total;
            }
            self.db.upsert_task(&latest);
        }
    }

    fn save_parsed_torrent_to_db(
        &self,
        mut task: DownloadTask,
        parsed: &ParsedTorrentData,
        torrent_file_path: Option<String>,
    ) -> DownloadTask {
        let existing_sel: HashMap<usize, bool> = self
            .db
            .get_torrent_files(&task.id)
            .into_iter()
            .map(|f| (f.file_index, f.selected))
            .collect();

        let entities: Vec<TorrentFileItem> = parsed
            .files
            .iter()
            .map(|f| TorrentFileItem {
                task_id: task.id.clone(),
                file_index: f.file_index,
                relative_path: f.relative_path.clone(),
                size_bytes: f.size_bytes,
                downloaded_bytes: 0,
                selected: *existing_sel.get(&f.file_index).unwrap_or(&true),
            })
            .collect();
        if !entities.is_empty() {
            self.db.replace_torrent_files(&task.id, &entities);
        }

        let mut combined_trackers = task.trackers.clone();
        for t in &parsed.trackers {
            if !combined_trackers.contains(t) {
                combined_trackers.push(t.clone());
            }
        }
        if combined_trackers.is_empty() {
            combined_trackers.push("udp://tracker.opentrackr.org:1337/announce".to_string());
        }

        let selected_total: u64 = entities
            .iter()
            .filter(|f| f.selected)
            .map(|f| f.size_bytes)
            .sum();

        if !parsed.name.trim().is_empty() {
            task.file_name = parsed.name.clone();
        }
        if !parsed.info_hash_hex.is_empty() {
            task.info_hash = Some(parsed.info_hash_hex.clone());
        }
        if let Some(p) = torrent_file_path {
            task.torrent_file_path = Some(p);
        }
        task.total_bytes = if selected_total > 0 {
            selected_total
        } else {
            parsed.total_bytes
        };
        task.trackers = combined_trackers;
        task.status_note = None;
        task
    }
}

fn collect_and_export_dir(
    root: &PathBuf,
    cur: &PathBuf,
    save_path: &str,
    exported: &mut Vec<String>,
) {
    if let Ok(entries) = std::fs::read_dir(cur) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                collect_and_export_dir(root, &p, save_path, exported);
            } else if p.is_file() {
                let rel = p
                    .strip_prefix(root)
                    .map(|r| r.to_string_lossy().replace('\\', "/"))
                    .unwrap_or_else(|_| {
                        p.file_name()
                            .and_then(|n| n.to_str())
                            .unwrap_or("file.bin")
                            .to_string()
                    });
                if let Some(dest) = storage::export_completed_file(&p, &rel, save_path) {
                    exported.push(dest);
                }
            }
        }
    }
}

fn extract_files_from_details_json(val: &serde_json::Value) -> Vec<ParsedTorrentFileEntry> {
    let mut out = Vec::new();
    if let Some(arr) = val.get("files").and_then(|v| v.as_array()) {
        for (idx, item) in arr.iter().enumerate() {
            let included = item
                .get("included")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            let _ = included;
            let name = item
                .get("name")
                .and_then(|v| v.as_str())
                .or_else(|| {
                    item.get("components").and_then(|c| c.as_array()).map(|_| "")
                })
                .unwrap_or("file.bin");
            let rel = if !name.is_empty() {
                name.replace('\\', "/")
            } else if let Some(comps) = item.get("components").and_then(|c| c.as_array()) {
                comps
                    .iter()
                    .filter_map(|v| v.as_str())
                    .collect::<Vec<_>>()
                    .join("/")
            } else {
                format!("file-{}", idx)
            };
            let len = item.get("length").and_then(|v| v.as_u64()).unwrap_or(0);
            out.push(ParsedTorrentFileEntry {
                file_index: idx,
                relative_path: rel,
                size_bytes: len,
            });
        }
    }
    out
}

pub fn extract_magnet_info_hash(magnet: &str) -> Option<String> {
    let lower = magnet.to_ascii_lowercase();
    let idx = lower.find("urn:btih:")?;
    let after = &magnet[idx + 9..];
    let token: String = after
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric())
        .collect();
    if token.len() == 40 || token.len() == 32 {
        Some(token.to_ascii_lowercase())
    } else {
        None
    }
}

pub fn extract_magnet_trackers(magnet: &str) -> Vec<String> {
    let mut trackers = Vec::new();
    for part in magnet.split(&['&', '?'][..]) {
        if part.len() > 3 && part[..3].eq_ignore_ascii_case("tr=") {
            let decoded = percent_decode_lossy(&part[3..]).trim().to_string();
            if !decoded.is_empty() && !trackers.contains(&decoded) {
                trackers.push(decoded);
            }
        }
    }
    trackers
}

pub fn extract_magnet_display_name(magnet: &str) -> Option<String> {
    for part in magnet.split(&['&', '?'][..]) {
        if part.len() > 3 && part[..3].eq_ignore_ascii_case("dn=") {
            let decoded = percent_decode_lossy(&part[3..]).trim().to_string();
            if !decoded.is_empty() {
                return Some(decoded);
            }
        }
    }
    None
}

#[derive(Debug, Clone)]
enum BVal<'a> {
    Int(i64),
    Bytes(&'a [u8]),
    List(Vec<BVal<'a>>),
    Dict(Vec<(&'a [u8], BVal<'a>)>, &'a [u8]),
}

fn decode_bencode<'a>(data: &'a [u8], pos: &mut usize, depth: usize) -> Option<BVal<'a>> {
    if depth > 64 || *pos >= data.len() {
        return None;
    }
    match data[*pos] {
        b'i' => {
            *pos += 1;
            let end = data[*pos..].iter().position(|&b| b == b'e')?;
            let num_str = std::str::from_utf8(&data[*pos..*pos + end]).ok()?;
            let val = num_str.parse::<i64>().ok()?;
            *pos += end + 1;
            Some(BVal::Int(val))
        }
        b'l' => {
            *pos += 1;
            let mut items = Vec::new();
            while *pos < data.len() && data[*pos] != b'e' {
                items.push(decode_bencode(data, pos, depth + 1)?);
            }
            if *pos >= data.len() {
                return None;
            }
            *pos += 1;
            Some(BVal::List(items))
        }
        b'd' => {
            let start = *pos;
            *pos += 1;
            let mut entries = Vec::new();
            while *pos < data.len() && data[*pos] != b'e' {
                let key = match decode_bencode(data, pos, depth + 1)? {
                    BVal::Bytes(b) => b,
                    _ => return None,
                };
                let val = decode_bencode(data, pos, depth + 1)?;
                entries.push((key, val));
            }
            if *pos >= data.len() {
                return None;
            }
            *pos += 1;
            Some(BVal::Dict(entries, &data[start..*pos]))
        }
        b'0'..=b'9' => {
            let colon = data[*pos..].iter().position(|&b| b == b':')?;
            let len_str = std::str::from_utf8(&data[*pos..*pos + colon]).ok()?;
            let len = len_str.parse::<usize>().ok()?;
            *pos += colon + 1;
            if *pos + len > data.len() {
                return None;
            }
            let slice = &data[*pos..*pos + len];
            *pos += len;
            Some(BVal::Bytes(slice))
        }
        _ => None,
    }
}

fn dict_get<'a, 'b>(entries: &'b [(&'a [u8], BVal<'a>)], key: &[u8]) -> Option<&'b BVal<'a>> {
    entries.iter().find(|(k, _)| *k == key).map(|(_, v)| v)
}

fn parse_torrent_bytes_bencode(bytes: &[u8]) -> Option<ParsedTorrentData> {
    if bytes.is_empty() {
        return None;
    }
    let mut pos = 0;
    let root = decode_bencode(bytes, &mut pos, 0)?;
    let BVal::Dict(root_entries, _) = root else {
        return None;
    };

    let info_val = dict_get(&root_entries, b"info")?;
    let BVal::Dict(info_entries, raw_info_slice) = info_val else {
        return None;
    };

    let info_hash_bytes = sha1_digest(raw_info_slice);
    let info_hash_hex: String = info_hash_bytes
        .iter()
        .map(|b| format!("{:02x}", b))
        .collect();

    let name = dict_get(info_entries, b"name")
        .and_then(|v| match v {
            BVal::Bytes(b) => Some(String::from_utf8_lossy(b).to_string()),
            _ => None,
        })
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "torrent-transfer".to_string());

    let mut files = Vec::new();
    if let Some(BVal::List(file_list)) = dict_get(info_entries, b"files") {
        for (idx, item) in file_list.iter().enumerate() {
            if let BVal::Dict(f_entries, _) = item {
                let len = dict_get(f_entries, b"length")
                    .and_then(|v| match v {
                        BVal::Int(n) if *n >= 0 => Some(*n as u64),
                        _ => None,
                    })
                    .unwrap_or(0);
                let rel_path = dict_get(f_entries, b"path")
                    .and_then(|v| match v {
                        BVal::List(parts) => {
                            let segs: Vec<String> = parts
                                .iter()
                                .filter_map(|p| match p {
                                    BVal::Bytes(b) => {
                                        Some(String::from_utf8_lossy(b).to_string())
                                    }
                                    _ => None,
                                })
                                .collect();
                            if segs.is_empty() {
                                None
                            } else {
                                Some(segs.join("/"))
                            }
                        }
                        _ => None,
                    })
                    .unwrap_or_else(|| format!("file-{}", idx));
                files.push(ParsedTorrentFileEntry {
                    file_index: idx,
                    relative_path: rel_path,
                    size_bytes: len,
                });
            }
        }
    } else if let Some(BVal::Int(single_len)) = dict_get(info_entries, b"length") {
        files.push(ParsedTorrentFileEntry {
            file_index: 0,
            relative_path: name.clone(),
            size_bytes: (*single_len).max(0) as u64,
        });
    }

    let total_bytes: u64 = files.iter().map(|f| f.size_bytes).sum();

    let mut trackers = Vec::new();
    if let Some(BVal::Bytes(ann)) = dict_get(&root_entries, b"announce") {
        let s = String::from_utf8_lossy(ann).trim().to_string();
        if !s.is_empty() {
            trackers.push(s);
        }
    }
    if let Some(BVal::List(tiers)) = dict_get(&root_entries, b"announce-list") {
        for tier in tiers {
            if let BVal::List(urls) = tier {
                for u in urls {
                    if let BVal::Bytes(b) = u {
                        let s = String::from_utf8_lossy(b).trim().to_string();
                        if !s.is_empty() && !trackers.contains(&s) {
                            trackers.push(s);
                        }
                    }
                }
            }
        }
    }

    let is_private = dict_get(info_entries, b"private")
        .and_then(|v| match v {
            BVal::Int(n) => Some(*n == 1),
            _ => None,
        })
        .unwrap_or(false);

    if trackers.is_empty() && !is_private {
        trackers.push("udp://tracker.opentrackr.org:1337/announce".to_string());
    }

    Some(ParsedTorrentData {
        name,
        info_hash_hex,
        total_bytes,
        trackers,
        files,
        bencoded_bytes: bytes.to_vec(),
    })
}

fn sha1_digest(data: &[u8]) -> [u8; 20] {
    let mut h: [u32; 5] = [0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(data.len() + 72);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.chunks_exact(64) {
        let mut w = [0u32; 80];
        for (i, word) in chunk.chunks_exact(4).enumerate() {
            w[i] = u32::from_be_bytes([word[0], word[1], word[2], word[3]]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let mut a = h[0];
        let mut b = h[1];
        let mut c = h[2];
        let mut d = h[3];
        let mut e = h[4];
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A827999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDCu32),
                _ => (b ^ c ^ d, 0xCA62C1D6u32),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }

    let mut out = [0u8; 20];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..(i + 1) * 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}
