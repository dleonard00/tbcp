use std::collections::{HashMap, HashSet};
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use walkdir::WalkDir;

use crate::io_engine::{hash_file_xxh3, sanitize_rel_path};
use crate::protocol::{EntryKind, ManifestEntry, SyncMode};

pub const PACKED_ITEM_HDR_LEN: usize = 8; // [file_id: u32][len: u32]

#[derive(Clone, Debug)]
pub struct SourceScan {
    pub dest_is_dir: bool,
    pub entries: Vec<ManifestEntry>,
    /// Maps `ManifestEntry.id` -> local absolute source path (for files).
    pub local_paths: HashMap<u32, PathBuf>,
}

#[derive(Clone, Debug)]
pub enum ChunkTask {
    FileSlice {
        file_id: u32,
        offset: u64,
        len: u32,
    },
    PackedBatch {
        items: Vec<(u32, u32)>, // (file_id, byte_len)
        wire_payload_len: u32,
    },
}

impl ChunkTask {
    pub fn logical_data_bytes(&self) -> u64 {
        match self {
            ChunkTask::FileSlice { len, .. } => *len as u64,
            ChunkTask::PackedBatch { items, .. } => items.iter().map(|(_, l)| *l as u64).sum(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct ChunkPlan {
    pub tasks: Vec<ChunkTask>,
    /// Number of large-file chunks expected per `file_id`.
    pub large_file_chunks: HashMap<u32, u32>,
    /// Empty files (size == 0) that need creation without any RDMA chunk.
    pub empty_file_ids: Vec<u32>,
    pub total_data_bytes: u64,
    pub skipped_files: u64,
    pub skipped_bytes: u64,
}

/// Scans local source path(s) into a portable manifest.
pub fn scan_sources(sources: &[PathBuf], compute_hash: bool) -> Result<SourceScan> {
    if sources.is_empty() {
        bail!("no source paths provided");
    }

    let multi = sources.len() > 1;
    let mut dest_is_dir = multi;
    let mut entries = Vec::new();
    let mut local_paths = HashMap::new();
    let mut next_id: u32 = 0;

    for src in sources {
        let meta = fs::symlink_metadata(src)
            .with_context(|| format!("cannot stat source {}", src.display()))?;
        let src_str = src.to_string_lossy();
        let trailing_slash = src_str.ends_with('/') && src_str.len() > 1;

        if meta.file_type().is_dir() {
            dest_is_dir = true;
            let root_prefix: Option<PathBuf> = if trailing_slash {
                None
            } else {
                src.file_name().map(PathBuf::from)
            };

            // Add the top-level directory entry itself if we're preserving its name.
            if let Some(ref prefix) = root_prefix {
                let id = next_id;
                next_id += 1;
                entries.push(ManifestEntry {
                    id,
                    rel_path: prefix.to_string_lossy().into_owned(),
                    kind: EntryKind::Dir,
                    size: 0,
                    mode: meta.mode(),
                    mtime_sec: meta.mtime(),
                    mtime_nsec: meta.mtime_nsec(),
                    symlink_target: None,
                    file_hash: None,
                });
            }

            let mut walk_entries: Vec<_> = WalkDir::new(src)
                .follow_links(false)
                .min_depth(1)
                .sort_by_file_name()
                .into_iter()
                .collect::<std::result::Result<Vec<_>, _>>()
                .with_context(|| format!("failed walking directory {}", src.display()))?;

            // Deterministic ordering across runs.
            walk_entries.sort_by(|a, b| a.path().cmp(b.path()));

            for dent in walk_entries {
                let p = dent.path();
                let rel_inner = p.strip_prefix(src).unwrap_or(p);
                let rel = match &root_prefix {
                    Some(pref) => pref.join(rel_inner),
                    None => rel_inner.to_path_buf(),
                };
                let rel_str = rel.to_string_lossy().into_owned();
                let m = fs::symlink_metadata(p)
                    .with_context(|| format!("cannot stat {}", p.display()))?;
                let id = next_id;
                next_id += 1;

                if m.file_type().is_symlink() {
                    let target = fs::read_link(p)
                        .with_context(|| format!("cannot readlink {}", p.display()))?
                        .to_string_lossy()
                        .into_owned();
                    entries.push(ManifestEntry {
                        id,
                        rel_path: rel_str,
                        kind: EntryKind::Symlink,
                        size: 0,
                        mode: m.mode(),
                        mtime_sec: m.mtime(),
                        mtime_nsec: m.mtime_nsec(),
                        symlink_target: Some(target),
                        file_hash: None,
                    });
                } else if m.file_type().is_dir() {
                    entries.push(ManifestEntry {
                        id,
                        rel_path: rel_str,
                        kind: EntryKind::Dir,
                        size: 0,
                        mode: m.mode(),
                        mtime_sec: m.mtime(),
                        mtime_nsec: m.mtime_nsec(),
                        symlink_target: None,
                        file_hash: None,
                    });
                } else if m.file_type().is_file() {
                    let sz = m.len();
                    let fh = if compute_hash && sz > 0 {
                        Some(hash_file_xxh3(p)?)
                    } else {
                        None
                    };
                    local_paths.insert(id, p.to_path_buf());
                    entries.push(ManifestEntry {
                        id,
                        rel_path: rel_str,
                        kind: EntryKind::File,
                        size: sz,
                        mode: m.mode(),
                        mtime_sec: m.mtime(),
                        mtime_nsec: m.mtime_nsec(),
                        symlink_target: None,
                        file_hash: fh,
                    });
                }
            }
        } else if meta.file_type().is_symlink() {
            let name = src
                .file_name()
                .context("source symlink has no filename")?
                .to_string_lossy()
                .into_owned();
            let target = fs::read_link(src)?.to_string_lossy().into_owned();
            let id = next_id;
            next_id += 1;
            entries.push(ManifestEntry {
                id,
                rel_path: name,
                kind: EntryKind::Symlink,
                size: 0,
                mode: meta.mode(),
                mtime_sec: meta.mtime(),
                mtime_nsec: meta.mtime_nsec(),
                symlink_target: Some(target),
                file_hash: None,
            });
        } else if meta.file_type().is_file() {
            let name = src
                .file_name()
                .context("source file has no filename")?
                .to_string_lossy()
                .into_owned();
            let sz = meta.len();
            let fh = if compute_hash && sz > 0 {
                Some(hash_file_xxh3(src)?)
            } else {
                None
            };
            let id = next_id;
            next_id += 1;
            local_paths.insert(id, src.to_path_buf());
            entries.push(ManifestEntry {
                id,
                rel_path: name,
                kind: EntryKind::File,
                size: sz,
                mode: meta.mode(),
                mtime_sec: meta.mtime(),
                mtime_nsec: meta.mtime_nsec(),
                symlink_target: None,
                file_hash: fh,
            });
        } else {
            bail!("unsupported source file type: {}", src.display());
        }
    }

    Ok(SourceScan {
        dest_is_dir,
        entries,
        local_paths,
    })
}

/// Resolves the final destination path for every manifest entry on the receiver.
pub fn resolve_dest_paths(
    dest_raw: &str,
    dest_is_dir: bool,
    entries: &[ManifestEntry],
) -> Result<HashMap<u32, PathBuf>> {
    let dest = expand_tilde(dest_raw);
    let dest_ends_slash = dest_raw.ends_with('/');
    let dest_exists_as_dir = dest.is_dir();

    // Single file to explicit non-directory path -> rename/write directly to `dest`.
    let single_file_rename = !dest_is_dir
        && entries.len() == 1
        && entries[0].kind == EntryKind::File
        && !dest_ends_slash
        && !dest_exists_as_dir;

    let mut map = HashMap::with_capacity(entries.len());
    if single_file_rename {
        map.insert(entries[0].id, dest);
        return Ok(map);
    }

    // Single directory without trailing slash copied to a non-existent destination
    // (like `cp -R src dst` where `dst` doesn't exist yet): strip the leading top-level dir name
    // so `tbcp ./foo mac2:~/bar` creates `~/bar/...` rather than `~/bar/foo/...`.
    let strip_top_dir: Option<String> = if dest_is_dir
        && !dest_ends_slash
        && !dest_exists_as_dir
        && !entries.is_empty()
        && entries[0].kind == EntryKind::Dir
    {
        let top = &entries[0].rel_path;
        let all_under_top = entries.iter().all(|e| {
            e.rel_path == *top
                || e.rel_path
                    .strip_prefix(top)
                    .is_some_and(|rest| rest.starts_with('/'))
        });
        if all_under_top && !top.contains('/') {
            Some(top.clone())
        } else {
            None
        }
    } else {
        None
    };

    for e in entries {
        let rel = if let Some(ref top) = strip_top_dir {
            if e.rel_path == *top {
                map.insert(e.id, dest.clone());
                continue;
            }
            let stripped = e
                .rel_path
                .strip_prefix(top)
                .and_then(|s| s.strip_prefix('/'))
                .unwrap_or(&e.rel_path);
            sanitize_rel_path(stripped)?
        } else {
            sanitize_rel_path(&e.rel_path)?
        };
        map.insert(e.id, dest.join(rel));
    }

    Ok(map)
}

/// Computes which files can be skipped on the receiver according to `sync_mode`.
pub fn compute_skip_set(
    entries: &[ManifestEntry],
    dest_paths: &HashMap<u32, PathBuf>,
    sync_mode: SyncMode,
) -> Vec<u32> {
    if sync_mode == SyncMode::Overwrite {
        return Vec::new();
    }
    let mut skip = Vec::new();
    for e in entries {
        if e.kind != EntryKind::File {
            continue;
        }
        let Some(p) = dest_paths.get(&e.id) else {
            continue;
        };
        let Ok(m) = fs::symlink_metadata(p) else {
            continue;
        };
        if !m.file_type().is_file() || m.len() != e.size {
            continue;
        }
        match sync_mode {
            SyncMode::Update => {
                if m.mtime() == e.mtime_sec {
                    skip.push(e.id);
                }
            }
            SyncMode::Checksum => {
                if e.size == 0 {
                    skip.push(e.id);
                } else if let Some(src_hash) = e.file_hash
                    && let Ok(dst_hash) = hash_file_xxh3(p)
                    && dst_hash == src_hash
                {
                    skip.push(e.id);
                }
            }
            SyncMode::Overwrite => {}
        }
    }
    skip
}

/// Deterministic chunk plan built identically by both sender and receiver.
/// Large files (> small_threshold) are split into `chunk_size` slices;
/// small files (0 < size <= small_threshold) are packed into batched chunks.
pub fn build_chunk_plan(
    entries: &[ManifestEntry],
    skip_ids: &HashSet<u32>,
    chunk_size: u32,
) -> ChunkPlan {
    let chunk_sz_u64 = chunk_size as u64;
    let small_threshold = (chunk_sz_u64 / 2).min(1024 * 1024);

    let mut tasks = Vec::new();
    let mut large_file_chunks = HashMap::new();
    let mut empty_file_ids = Vec::new();
    let mut total_data_bytes: u64 = 0;
    let mut skipped_files: u64 = 0;
    let mut skipped_bytes: u64 = 0;

    // 1. Schedule large files first (maximizes immediate SSD/RDMA saturation).
    let mut small_files: Vec<(u32, u32)> = Vec::new();
    for e in entries {
        if e.kind != EntryKind::File {
            continue;
        }
        if skip_ids.contains(&e.id) {
            skipped_files += 1;
            skipped_bytes += e.size;
            continue;
        }
        if e.size == 0 {
            empty_file_ids.push(e.id);
            continue;
        }
        total_data_bytes += e.size;
        if e.size <= small_threshold {
            small_files.push((e.id, e.size as u32));
        } else {
            let mut offset: u64 = 0;
            let mut nchunks: u32 = 0;
            while offset < e.size {
                let len = (e.size - offset).min(chunk_sz_u64) as u32;
                tasks.push(ChunkTask::FileSlice {
                    file_id: e.id,
                    offset,
                    len,
                });
                offset += len as u64;
                nchunks += 1;
            }
            large_file_chunks.insert(e.id, nchunks);
        }
    }

    // 2. Pack small files into batched chunks of <= chunk_size bytes.
    let mut cur_items: Vec<(u32, u32)> = Vec::new();
    let mut cur_wire_len: usize = 0;
    let max_wire = chunk_size as usize;

    for (fid, flen) in small_files {
        let item_wire = PACKED_ITEM_HDR_LEN + flen as usize;
        if !cur_items.is_empty() && cur_wire_len + item_wire > max_wire {
            tasks.push(ChunkTask::PackedBatch {
                items: std::mem::take(&mut cur_items),
                wire_payload_len: cur_wire_len as u32,
            });
            cur_wire_len = 0;
        }
        cur_items.push((fid, flen));
        cur_wire_len += item_wire;
    }
    if !cur_items.is_empty() {
        tasks.push(ChunkTask::PackedBatch {
            items: cur_items,
            wire_payload_len: cur_wire_len as u32,
        });
    }

    ChunkPlan {
        tasks,
        large_file_chunks,
        empty_file_ids,
        total_data_bytes,
        skipped_files,
        skipped_bytes,
    }
}

pub fn expand_tilde(raw: &str) -> PathBuf {
    if raw == "~" {
        if let Ok(home) = std::env::var("HOME") {
            return PathBuf::from(home);
        }
    } else if let Some(rest) = raw.strip_prefix("~/")
        && let Ok(home) = std::env::var("HOME")
    {
        return PathBuf::from(home).join(rest);
    }
    PathBuf::from(raw)
}
