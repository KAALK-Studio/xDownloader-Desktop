use directories::{ProjectDirs, UserDirs};
use std::collections::HashSet;
use std::fs;
use std::io::Read;
use std::path::{Component, Path, PathBuf};

pub fn app_data_dir() -> PathBuf {
    if let Some(proj) = ProjectDirs::from("com", "Hoorband", "xDownloader") {
        let dir = proj.data_local_dir().to_path_buf();
        let _ = fs::create_dir_all(&dir);
        dir
    } else {
        let fallback = PathBuf::from(".xdownloader_data");
        let _ = fs::create_dir_all(&fallback);
        fallback
    }
}

pub fn default_download_folder() -> PathBuf {
    if let Some(user_dirs) = UserDirs::new() {
        if let Some(dl) = user_dirs.download_dir() {
            return dl.join("xDownloader");
        }
        return user_dirs.home_dir().join("Downloads").join("xDownloader");
    }
    PathBuf::from("Downloads").join("xDownloader")
}

pub fn default_download_folder_string() -> String {
    default_download_folder().to_string_lossy().to_string()
}

pub fn db_file_path() -> PathBuf {
    app_data_dir().join("xdownloader.db")
}

pub fn staging_root() -> PathBuf {
    let dir = app_data_dir().join("download_staging");
    let _ = fs::create_dir_all(&dir);
    dir
}

pub fn task_staging_dir(task_id: &str) -> PathBuf {
    let dir = staging_root().join(sanitize_segment(task_id));
    let _ = fs::create_dir_all(&dir);
    dir
}

pub fn torrents_dir() -> PathBuf {
    let dir = app_data_dir().join("torrents");
    let _ = fs::create_dir_all(&dir);
    dir
}

pub fn staged_torrents_dir() -> PathBuf {
    let dir = app_data_dir().join("staged_torrents");
    let _ = fs::create_dir_all(&dir);
    dir
}

pub fn staged_torrent_file(staging_key: &str) -> PathBuf {
    staged_torrents_dir().join(format!("{}.torrent", sanitize_segment(staging_key)))
}

pub fn cleanup_staged_torrents(keep_paths: &HashSet<String>) {
    let dir = staged_torrents_dir();
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_file() {
                let s = path.to_string_lossy().to_string();
                if !keep_paths.contains(&s) {
                    let _ = fs::remove_file(path);
                }
            }
        }
    }
}

pub fn torrent_file_for_task(task_id: &str) -> PathBuf {
    torrents_dir().join(format!("{}.torrent", sanitize_segment(task_id)))
}

pub fn part_file_for_task(task_id: &str, file_name: &str) -> PathBuf {
    let clean = sanitize_file_name(file_name);
    task_staging_dir(task_id).join(format!("{}.part", clean))
}

pub fn resolve_save_directory(save_path: &str) -> PathBuf {
    let trimmed = save_path.trim();
    if trimmed.is_empty() {
        let def = default_download_folder();
        let _ = fs::create_dir_all(&def);
        return def;
    }
    let p = PathBuf::from(trimmed);
    let resolved = if p.is_absolute() {
        p
    } else if let Some(user_dirs) = UserDirs::new() {
        user_dirs.home_dir().join(p)
    } else {
        p
    };
    let _ = fs::create_dir_all(&resolved);
    resolved
}

pub fn export_completed_file(
    source_file: &Path,
    relative_sub_path: &str,
    save_path_display: &str,
) -> Option<String> {
    if !source_file.exists() || !source_file.is_file() {
        return None;
    }

    let base_dir = resolve_save_directory(save_path_display);
    let normalized = relative_sub_path.trim_matches('/').replace('\\', "/");
    let parts: Vec<&str> = normalized
        .split('/')
        .filter(|s| !s.is_empty() && *s != "." && *s != "..")
        .collect();

    let (parent_parts, raw_file_name) = if parts.is_empty() {
        (
            &[][..],
            source_file
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("download.bin"),
        )
    } else {
        (&parts[..parts.len() - 1], parts[parts.len() - 1])
    };

    let mut target_dir = base_dir;
    for seg in parent_parts {
        target_dir = target_dir.join(sanitize_segment(seg));
    }
    if fs::create_dir_all(&target_dir).is_err() {
        return None;
    }

    let clean_name = sanitize_file_name(raw_file_name);
    let dest = unique_file_path(&target_dir, &clean_name);

    if fs::rename(source_file, &dest).is_ok() {
        return Some(dest.to_string_lossy().to_string());
    }

    if fs::copy(source_file, &dest).is_ok() {
        let _ = fs::remove_file(source_file);
        return Some(dest.to_string_lossy().to_string());
    }

    None
}

pub fn delete_task_files(task_id: &str, exported_paths: &[String]) {
    for raw in exported_paths {
        let p = PathBuf::from(raw);
        if p.is_file() {
            let _ = fs::remove_file(&p);
        } else if p.is_dir() {
            let _ = fs::remove_dir_all(&p);
        }
    }
    delete_staging_and_meta_only(task_id);
}

pub fn delete_staging_and_meta_only(task_id: &str) {
    let stage_dir = staging_root().join(sanitize_segment(task_id));
    if stage_dir.exists() {
        let _ = fs::remove_dir_all(stage_dir);
    }
    let torrent = torrent_file_for_task(task_id);
    if torrent.exists() {
        let _ = fs::remove_file(torrent);
    }
}

pub fn read_bytes_bounded(path: &Path, max_bytes: usize) -> Option<Vec<u8>> {
    let mut file = fs::File::open(path).ok()?;
    let meta = file.metadata().ok()?;
    if meta.len() > max_bytes as u64 {
        return None;
    }
    let mut buf = Vec::with_capacity(meta.len() as usize);
    let mut chunk = [0u8; 16_384];
    loop {
        let n = file.read(&mut chunk).ok()?;
        if n == 0 {
            break;
        }
        if buf.len() + n > max_bytes {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    Some(buf)
}

pub fn read_bytes_from_source_path(raw: &str, max_bytes: usize) -> Option<Vec<u8>> {
    let path = if raw.starts_with("file://") {
        url::Url::parse(raw)
            .ok()
            .and_then(|u| u.to_file_path().ok())?
    } else {
        PathBuf::from(raw)
    };
    read_bytes_bounded(&path, max_bytes)
}

pub fn sanitize_file_name(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        if matches!(ch, '\\' | '/' | ':' | '*' | '?' | '"' | '<' | '>' | '|') || ch.is_control() {
            out.push('_');
        } else {
            out.push(ch);
        }
    }
    let trimmed = out.trim().trim_matches('.');
    let final_str = if trimmed.is_empty() {
        "download.bin"
    } else {
        trimmed
    };
    final_str.chars().take(180).collect()
}

pub fn sanitize_segment(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        if matches!(ch, '\\' | '/' | ':' | '*' | '?' | '"' | '<' | '>' | '|') || ch.is_control() {
            out.push('_');
        } else {
            out.push(ch);
        }
    }
    let trimmed = out.trim();
    if trimmed.is_empty() || trimmed == "." || trimmed == ".." {
        "item".to_string()
    } else {
        trimmed.chars().take(120).collect()
    }
}

pub fn unique_file_path(dir: &Path, name: &str) -> PathBuf {
    let candidate = dir.join(name);
    if !candidate.exists() {
        return candidate;
    }
    let (stem, ext) = match name.rfind('.') {
        Some(idx) if idx > 0 => (&name[..idx], &name[idx..]),
        _ => (name, ""),
    };
    let mut counter = 1usize;
    loop {
        let next = dir.join(format!("{} ({}){}", stem, counter, ext));
        if !next.exists() {
            return next;
        }
        counter += 1;
    }
}

pub fn is_safe_relative_path(path: &Path) -> bool {
    !path
        .components()
        .any(|c| matches!(c, Component::ParentDir | Component::RootDir | Component::Prefix(_)))
}
