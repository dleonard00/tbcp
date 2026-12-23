use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::PermissionsExt;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result, bail};
use xxhash_rust::xxh3::Xxh3;

use crate::protocol::IoMode;

/// Files >= this size use F_NOCACHE on write when IoMode::Auto is selected.
pub const AUTO_DIRECT_WRITE_THRESHOLD: u64 = 4 * 1024 * 1024;

static PART_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Rejects absolute paths, `..` traversal, and NUL bytes to keep receiver writes confined.
pub fn sanitize_rel_path(rel: &str) -> Result<PathBuf> {
    if rel.is_empty() || rel.contains('\0') {
        bail!("invalid empty or NUL relative path");
    }
    let p = Path::new(rel);
    let mut clean = PathBuf::new();
    for comp in p.components() {
        match comp {
            Component::Normal(c) => clean.push(c),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                bail!("unsafe relative path from peer: {rel:?}");
            }
        }
    }
    if clean.as_os_str().is_empty() {
        bail!("relative path resolves to empty: {rel:?}");
    }
    Ok(clean)
}

#[cfg(target_os = "macos")]
pub fn set_nocache(fd: libc::c_int, enabled: bool) {
    let v: libc::c_int = if enabled { 1 } else { 0 };
    unsafe {
        let _ = libc::fcntl(fd, libc::F_NOCACHE, v);
    }
}

#[cfg(not(target_os = "macos"))]
pub fn set_nocache(_fd: libc::c_int, _enabled: bool) {}

#[cfg(target_os = "macos")]
pub fn set_rdahead(fd: libc::c_int, enabled: bool) {
    let v: libc::c_int = if enabled { 1 } else { 0 };
    unsafe {
        let _ = libc::fcntl(fd, libc::F_RDAHEAD, v);
    }
}

#[cfg(not(target_os = "macos"))]
pub fn set_rdahead(_fd: libc::c_int, _enabled: bool) {}

#[cfg(target_os = "macos")]
pub fn preallocate_file(fd: libc::c_int, size: u64) -> io::Result<()> {
    if size == 0 {
        return Ok(());
    }
    let mut store = libc::fstore_t {
        fst_flags: libc::F_ALLOCATECONTIG | libc::F_ALLOCATEALL,
        fst_posmode: libc::F_PEOFPOSMODE,
        fst_offset: 0,
        fst_length: size as libc::off_t,
        fst_bytesalloc: 0,
    };
    let rc = unsafe { libc::fcntl(fd, libc::F_PREALLOCATE, &mut store) };
    if rc < 0 {
        store.fst_flags = libc::F_ALLOCATEALL;
        let _ = unsafe { libc::fcntl(fd, libc::F_PREALLOCATE, &mut store) };
    }
    let rc2 = unsafe { libc::ftruncate(fd, size as libc::off_t) };
    if rc2 < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(not(target_os = "macos"))]
pub fn preallocate_file(fd: libc::c_int, size: u64) -> io::Result<()> {
    if size == 0 {
        return Ok(());
    }
    let rc = unsafe { libc::ftruncate(fd, size as libc::off_t) };
    if rc < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub fn open_for_read(path: &Path, io_mode: IoMode) -> Result<File> {
    let file = File::open(path).with_context(|| format!("failed to open {}", path.display()))?;
    let fd = file.as_raw_fd();
    match io_mode {
        IoMode::Direct => set_nocache(fd, true),
        IoMode::Auto | IoMode::Buffered => set_rdahead(fd, true),
    }
    Ok(file)
}

pub fn should_use_direct_write(io_mode: IoMode, file_size: u64) -> bool {
    match io_mode {
        IoMode::Direct => true,
        IoMode::Buffered => false,
        IoMode::Auto => file_size >= AUTO_DIRECT_WRITE_THRESHOLD,
    }
}

pub fn make_part_path(final_path: &Path) -> PathBuf {
    let seq = PART_COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let file_name = final_path
        .file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| "file".to_string());
    let part_name = format!(".{file_name}.tbcp.{pid}.{seq}.part");
    match final_path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p.join(part_name),
        _ => PathBuf::from(part_name),
    }
}

pub fn create_part_file(
    final_path: &Path,
    size: u64,
    io_mode: IoMode,
) -> Result<(File, PathBuf)> {
    if let Some(parent) = final_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create directory {}", parent.display()))?;
    }
    let part_path = make_part_path(final_path);
    let file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .read(true)
        .write(true)
        .open(&part_path)
        .with_context(|| format!("failed to create temp file {}", part_path.display()))?;

    let fd = file.as_raw_fd();
    if should_use_direct_write(io_mode, size) {
        set_nocache(fd, true);
    }
    if size > 0 {
        preallocate_file(fd, size)
            .with_context(|| format!("failed to preallocate {} bytes for {}", size, final_path.display()))?;
    }
    Ok((file, part_path))
}

pub fn pread_exact(file: &File, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
    let fd = file.as_raw_fd();
    while !buf.is_empty() {
        let n = unsafe {
            libc::pread(
                fd,
                buf.as_mut_ptr() as *mut libc::c_void,
                buf.len(),
                offset as libc::off_t,
            )
        };
        if n < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "unexpected EOF in pread",
            ));
        }
        let n = n as usize;
        offset += n as u64;
        buf = &mut buf[n..];
    }
    Ok(())
}

pub fn pwrite_exact(file: &File, mut buf: &[u8], mut offset: u64) -> io::Result<()> {
    let fd = file.as_raw_fd();
    while !buf.is_empty() {
        let n = unsafe {
            libc::pwrite(
                fd,
                buf.as_ptr() as *const libc::c_void,
                buf.len(),
                offset as libc::off_t,
            )
        };
        if n < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "pwrite returned 0 bytes",
            ));
        }
        let n = n as usize;
        offset += n as u64;
        buf = &buf[n..];
    }
    Ok(())
}

pub fn set_mtime_fd(fd: libc::c_int, mtime_sec: i64, mtime_nsec: i64) {
    let times = [
        libc::timespec {
            tv_sec: mtime_sec as libc::time_t,
            tv_nsec: mtime_nsec as libc::c_long,
        },
        libc::timespec {
            tv_sec: mtime_sec as libc::time_t,
            tv_nsec: mtime_nsec as libc::c_long,
        },
    ];
    unsafe {
        let _ = libc::futimens(fd, times.as_ptr());
    }
}

pub fn set_mtime_path(path: &Path, mtime_sec: i64, mtime_nsec: i64) {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    if let Ok(cpath) = CString::new(path.as_os_str().as_bytes()) {
        let times = [
            libc::timespec {
                tv_sec: mtime_sec as libc::time_t,
                tv_nsec: mtime_nsec as libc::c_long,
            },
            libc::timespec {
                tv_sec: mtime_sec as libc::time_t,
                tv_nsec: mtime_nsec as libc::c_long,
            },
        ];
        unsafe {
            let _ = libc::utimensat(libc::AT_FDCWD, cpath.as_ptr(), times.as_ptr(), libc::AT_SYMLINK_NOFOLLOW);
        }
    }
}

pub fn finalize_part_file(
    file: File,
    part_path: &Path,
    final_path: &Path,
    mode: u32,
    mtime_sec: i64,
    mtime_nsec: i64,
    do_fsync: bool,
) -> Result<()> {
    let fd = file.as_raw_fd();
    if mode != 0 {
        let perm = fs::Permissions::from_mode(mode & 0o7777);
        let _ = file.set_permissions(perm);
    }
    if mtime_sec != 0 || mtime_nsec != 0 {
        set_mtime_fd(fd, mtime_sec, mtime_nsec);
    }
    if do_fsync {
        file.sync_all()
            .with_context(|| format!("fsync failed for {}", final_path.display()))?;
    }
    drop(file);
    fs::rename(part_path, final_path).with_context(|| {
        format!(
            "failed to rename {} -> {}",
            part_path.display(),
            final_path.display()
        )
    })?;
    Ok(())
}

pub fn write_small_file_atomic(
    final_path: &Path,
    data: &[u8],
    mode: u32,
    mtime_sec: i64,
    mtime_nsec: i64,
    do_fsync: bool,
) -> Result<()> {
    let (file, part_path) = create_part_file(final_path, data.len() as u64, IoMode::Buffered)?;
    if !data.is_empty()
        && let Err(e) = pwrite_exact(&file, data, 0)
    {
        drop(file);
        let _ = fs::remove_file(&part_path);
        return Err(e).with_context(|| format!("failed writing {}", final_path.display()));
    }
    finalize_part_file(file, &part_path, final_path, mode, mtime_sec, mtime_nsec, do_fsync)
}

pub fn hash_file_xxh3(path: &Path) -> Result<u64> {
    use std::io::Read;
    let mut file = File::open(path)?;
    set_rdahead(file.as_raw_fd(), true);
    let mut hasher = Xxh3::new();
    let mut buf = vec![0u8; 1024 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.digest())
}
