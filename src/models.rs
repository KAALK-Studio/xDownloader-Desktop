use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DownloadStatus {
    Downloading,
    Paused,
    Stopped,
    Queued,
    Completed,
    Failed,
}

impl DownloadStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Downloading => "DOWNLOADING",
            Self::Paused => "PAUSED",
            Self::Stopped => "STOPPED",
            Self::Queued => "QUEUED",
            Self::Completed => "COMPLETED",
            Self::Failed => "FAILED",
        }
    }

    pub fn from_str(s: &str) -> Self {
        match s {
            "DOWNLOADING" => Self::Downloading,
            "PAUSED" => Self::Paused,
            "STOPPED" => Self::Stopped,
            "QUEUED" => Self::Queued,
            "COMPLETED" => Self::Completed,
            "FAILED" => Self::Failed,
            _ => Self::Queued,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DownloadSourceType {
    Http,
    Torrent,
    Magnet,
}

impl DownloadSourceType {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Http => "HTTP",
            Self::Torrent => "Torrent",
            Self::Magnet => "Magnet",
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Http => "HTTP",
            Self::Torrent => "TORRENT",
            Self::Magnet => "MAGNET",
        }
    }

    pub fn from_str(s: &str) -> Self {
        match s {
            "HTTP" => Self::Http,
            "TORRENT" => Self::Torrent,
            "MAGNET" => Self::Magnet,
            _ => Self::Http,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RibbonTab {
    Download,
    Queue,
    View,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RibbonState {
    Collapsed,
    Expanded,
    Pinned,
}

impl RibbonState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Collapsed => "COLLAPSED",
            Self::Expanded => "EXPANDED",
            Self::Pinned => "PINNED",
        }
    }

    pub fn from_str(s: &str) -> Self {
        match s {
            "COLLAPSED" => Self::Collapsed,
            "EXPANDED" => Self::Expanded,
            "PINNED" => Self::Pinned,
            _ => Self::Expanded,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MenuSection {
    Settings,
    Appearance,
    Scheduler,
    SpeedLimiter,
    SpeedMonitor,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum StatusFilter {
    All,
    Active,
    Paused,
    Completed,
    Failed,
}

impl StatusFilter {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::All => "ALL",
            Self::Active => "ACTIVE",
            Self::Paused => "PAUSED",
            Self::Completed => "COMPLETED",
            Self::Failed => "FAILED",
        }
    }

    pub fn from_str(s: &str) -> Self {
        match s {
            "ALL" => Self::All,
            "ACTIVE" => Self::Active,
            "PAUSED" => Self::Paused,
            "COMPLETED" => Self::Completed,
            "FAILED" => Self::Failed,
            _ => Self::All,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SortOption {
    DateAdded,
    Name,
    Size,
    Type,
    Progress,
}

impl SortOption {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::DateAdded => "DATE_ADDED",
            Self::Name => "NAME",
            Self::Size => "SIZE",
            Self::Type => "TYPE",
            Self::Progress => "PROGRESS",
        }
    }

    pub fn from_str(s: &str) -> Self {
        match s {
            "DATE_ADDED" => Self::DateAdded,
            "NAME" => Self::Name,
            "SIZE" => Self::Size,
            "TYPE" => Self::Type,
            "PROGRESS" => Self::Progress,
            _ => Self::DateAdded,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LayoutMode {
    List,
    Grid,
}

impl LayoutMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::List => "LIST",
            Self::Grid => "GRID",
        }
    }

    pub fn from_str(s: &str) -> Self {
        match s {
            "LIST" => Self::List,
            "GRID" => Self::Grid,
            _ => Self::List,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SpeedUnit {
    KbS,
    MbS,
}

impl SpeedUnit {
    pub fn label(&self) -> &'static str {
        match self {
            Self::KbS => "KB/s",
            Self::MbS => "MB/s",
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::KbS => "KB_S",
            Self::MbS => "MB_S",
        }
    }

    pub fn from_str(s: &str) -> Self {
        match s {
            "KB_S" => Self::KbS,
            "MB_S" => Self::MbS,
            _ => Self::KbS,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum QueueOrderOption {
    OrderAdded,
    Name,
    Size,
    Type,
}

impl QueueOrderOption {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::OrderAdded => "ORDER_ADDED",
            Self::Name => "NAME",
            Self::Size => "SIZE",
            Self::Type => "TYPE",
        }
    }

    pub fn from_str(s: &str) -> Self {
        match s {
            "ORDER_ADDED" => Self::OrderAdded,
            "NAME" => Self::Name,
            "SIZE" => Self::Size,
            "TYPE" => Self::Type,
            _ => Self::OrderAdded,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActiveDialog {
    None,
    AddDownload,
    ItemDetails,
    ChangeLocation,
    EditTrackers,
    DeleteWithFiles,
    ExportList,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AppLanguage {
    English,
    Persian,
}

impl AppLanguage {
    pub fn is_rtl(&self) -> bool {
        matches!(self, Self::Persian)
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::English => "ENGLISH",
            Self::Persian => "PERSIAN",
        }
    }

    pub fn from_str(s: &str) -> Self {
        match s {
            "ENGLISH" => Self::English,
            "PERSIAN" => Self::Persian,
            _ => Self::English,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ThemeMode {
    System,
    Light,
    Dark,
}

impl ThemeMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::System => "SYSTEM",
            Self::Light => "LIGHT",
            Self::Dark => "DARK",
        }
    }

    pub fn from_str(s: &str) -> Self {
        match s {
            "SYSTEM" => Self::System,
            "LIGHT" => Self::Light,
            "DARK" => Self::Dark,
            _ => Self::Dark,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AccentColor {
    SageGreen,
    MutedBlue,
    Terracotta,
    Olive,
    Lavender,
    MutedTeal,
    DustyRose,
    SoftAmber,
}

impl AccentColor {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::SageGreen => "SAGE_GREEN",
            Self::MutedBlue => "MUTED_BLUE",
            Self::Terracotta => "TERRACOTTA",
            Self::Olive => "OLIVE",
            Self::Lavender => "LAVENDER",
            Self::MutedTeal => "MUTED_TEAL",
            Self::DustyRose => "DUSTY_ROSE",
            Self::SoftAmber => "SOFT_AMBER",
        }
    }

    pub fn from_str(s: &str) -> Self {
        match s {
            "SAGE_GREEN" => Self::SageGreen,
            "MUTED_BLUE" => Self::MutedBlue,
            "TERRACOTTA" => Self::Terracotta,
            "OLIVE" => Self::Olive,
            "LAVENDER" => Self::Lavender,
            "MUTED_TEAL" => Self::MutedTeal,
            "DUSTY_ROSE" => Self::DustyRose,
            "SOFT_AMBER" => Self::SoftAmber,
            _ => Self::MutedBlue,
        }
    }

    pub fn index(&self) -> i32 {
        match self {
            Self::SageGreen => 0,
            Self::MutedBlue => 1,
            Self::Terracotta => 2,
            Self::Olive => 3,
            Self::Lavender => 4,
            Self::MutedTeal => 5,
            Self::DustyRose => 6,
            Self::SoftAmber => 7,
        }
    }

    pub fn from_index(idx: i32) -> Self {
        match idx {
            0 => Self::SageGreen,
            1 => Self::MutedBlue,
            2 => Self::Terracotta,
            3 => Self::Olive,
            4 => Self::Lavender,
            5 => Self::MutedTeal,
            6 => Self::DustyRose,
            7 => Self::SoftAmber,
            _ => Self::MutedBlue,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DownloadTask {
    pub id: String,
    pub sort_order: i32,
    pub file_name: String,
    pub source_host: String,
    pub source_url: String,
    pub source_type: DownloadSourceType,
    pub status: DownloadStatus,
    pub save_path: String,
    pub downloaded_bytes: u64,
    pub total_bytes: u64,
    pub segments: i32,
    pub accept_ranges: bool,
    pub e_tag: Option<String>,
    pub last_modified: Option<String>,
    pub trackers: Vec<String>,
    pub info_hash: Option<String>,
    pub torrent_file_path: Option<String>,
    pub exported_paths: Vec<String>,
    pub is_seeding: bool,
    pub force_started: bool,
    pub status_note: Option<String>,
    pub created_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DownloadSegment {
    pub task_id: String,
    pub segment_index: i32,
    pub start_byte: u64,
    pub end_byte: i64,
    pub downloaded_bytes: u64,
    pub completed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TorrentFileItem {
    pub task_id: String,
    pub file_index: usize,
    pub relative_path: String,
    pub size_bytes: u64,
    pub downloaded_bytes: u64,
    pub selected: bool,
}

#[derive(Debug, Clone)]
pub struct DownloadTaskWithDetails {
    pub task: DownloadTask,
    pub segments: Vec<DownloadSegment>,
    pub torrent_files: Vec<TorrentFileItem>,
}

#[derive(Debug, Clone)]
pub struct StagedTorrentPreview {
    pub key: String,
    pub title: String,
    pub source_uri: String,
    pub staged_torrent_path: Option<String>,
    pub info_hash: Option<String>,
    pub trackers: Vec<String>,
    pub files: Vec<TorrentFileItem>,
    pub total_bytes: u64,
    pub is_magnet: bool,
    pub is_fetching_metadata: bool,
    pub metadata_error: Option<String>,
}

#[derive(Debug, Clone)]
pub enum PendingHttpPrompt {
    AuthRequired {
        task_id: String,
        file_name: String,
        source_url: String,
        was_force_started: bool,
        host: String,
        realm: Option<String>,
        is_proxy: bool,
        wrong_credentials: bool,
        previous_username: String,
    },
    UntrustedSsl {
        task_id: String,
        file_name: String,
        source_url: String,
        was_force_started: bool,
        host: String,
        target_url: String,
        reason: String,
        cert_sha256: Option<String>,
        cert_subject: Option<String>,
        cert_issuer: Option<String>,
    },
    InsecureRedirect {
        task_id: String,
        file_name: String,
        source_url: String,
        was_force_started: bool,
        from_url: String,
        to_url: String,
        target_host: String,
    },
}

impl PendingHttpPrompt {
    pub fn task_id(&self) -> &str {
        match self {
            Self::AuthRequired { task_id, .. }
            | Self::UntrustedSsl { task_id, .. }
            | Self::InsecureRedirect { task_id, .. } => task_id,
        }
    }

    pub fn was_force_started(&self) -> bool {
        match self {
            Self::AuthRequired { was_force_started, .. }
            | Self::UntrustedSsl { was_force_started, .. }
            | Self::InsecureRedirect { was_force_started, .. } => *was_force_started,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppSettings {
    pub theme_mode: ThemeMode,
    pub accent: AccentColor,
    pub language: AppLanguage,
    pub show_ribbon: bool,
    pub auto_hide_ribbon: bool,
    pub ribbon_state: RibbonState,
    pub show_status_bar: bool,
    pub show_button_labels: bool,
    pub show_button_icons: bool,
    pub minimize_to_tray: bool,
    pub status_filter: StatusFilter,
    pub sort_option: SortOption,
    pub layout_mode: LayoutMode,
    pub queue_order: QueueOrderOption,
    pub default_download_folder: String,
    pub max_concurrent: i32,
    pub default_segments: i32,
    pub auto_start_queue: bool,
    pub scheduler_enabled: bool,
    pub schedule_start_hour: i32,
    pub schedule_start_minute: i32,
    pub schedule_end_hour: i32,
    pub schedule_end_minute: i32,
    pub speed_limiter_enabled: bool,
    pub download_limit_value: i32,
    pub download_limit_unit: SpeedUnit,
    pub upload_limit_value: i32,
    pub upload_limit_unit: SpeedUnit,
}

impl Default for AppSettings {
    fn default() -> Self {
        Self {
            theme_mode: ThemeMode::Dark,
            accent: AccentColor::MutedBlue,
            language: AppLanguage::English,
            show_ribbon: true,
            auto_hide_ribbon: false,
            ribbon_state: RibbonState::Expanded,
            show_status_bar: true,
            show_button_labels: false,
            show_button_icons: true,
            minimize_to_tray: true,
            status_filter: StatusFilter::All,
            sort_option: SortOption::DateAdded,
            layout_mode: LayoutMode::List,
            queue_order: QueueOrderOption::OrderAdded,
            default_download_folder: crate::storage::default_download_folder_string(),
            max_concurrent: 3,
            default_segments: 8,
            auto_start_queue: true,
            scheduler_enabled: false,
            schedule_start_hour: 1,
            schedule_start_minute: 0,
            schedule_end_hour: 7,
            schedule_end_minute: 0,
            speed_limiter_enabled: false,
            download_limit_value: 2,
            download_limit_unit: SpeedUnit::MbS,
            upload_limit_value: 512,
            upload_limit_unit: SpeedUnit::KbS,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct LiveTransferMetrics {
    pub downloaded_bytes: u64,
    pub total_bytes: u64,
    pub download_speed_bps: u64,
    pub upload_speed_bps: u64,
    pub note: Option<String>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct SpeedSamplePoint {
    pub avg_download_bps: u64,
    pub avg_upload_bps: u64,
}

#[derive(Debug, Clone)]
pub struct SpeedMonitorHistory {
    pub current_avg_download_bps: u64,
    pub current_avg_upload_bps: u64,
    pub peak_scale_bps: u64,
    pub points: Vec<SpeedSamplePoint>,
}

impl Default for SpeedMonitorHistory {
    fn default() -> Self {
        Self {
            current_avg_download_bps: 0,
            current_avg_upload_bps: 0,
            peak_scale_bps: 131_072,
            points: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct GlobalSpeedSnapshot {
    pub total_download_bps: u64,
    pub total_upload_bps: u64,
    pub per_task: HashMap<String, LiveTransferMetrics>,
    pub speed_history: SpeedMonitorHistory,
}

pub fn format_transfer_bytes(bytes: u64) -> String {
    if bytes >= 1_073_741_824 {
        format!("{:.2} GB", bytes as f64 / 1_073_741_824.0)
    } else if bytes >= 1_048_576 {
        format!("{:.1} MB", bytes as f64 / 1_048_576.0)
    } else if bytes >= 1_024 {
        format!("{:.1} KB", bytes as f64 / 1_024.0)
    } else {
        format!("{} B", bytes)
    }
}

pub fn format_transfer_rate(bytes_per_sec: u64) -> String {
    format!("{}/s", format_transfer_bytes(bytes_per_sec))
}

pub fn format_eta_seconds(remaining_bytes: u64, speed_bps: u64) -> String {
    if remaining_bytes == 0 || speed_bps == 0 {
        return "-".to_string();
    }
    let total_sec = (remaining_bytes / speed_bps).max(1);
    let hours = total_sec / 3600;
    let mins = (total_sec % 3600) / 60;
    let secs = total_sec % 60;
    if hours > 0 {
        format!("{}h {}m", hours, mins)
    } else if mins > 0 {
        format!("{}m {}s", mins, secs)
    } else {
        format!("{}s", secs)
    }
}
