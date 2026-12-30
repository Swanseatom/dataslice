//! Cryptographic provenance metadata and streaming SHA-256 hashing for reproducible DQ reports.

use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::arrow_ext::format_epoch_days;
use crate::io::FileFormat;
use crate::{Error, Result};

const HASH_BUF_SIZE: usize = 65_536;
const SECS_PER_DAY: u64 = 86_400;

static RUN_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FileProvenance {
    pub role: String,
    pub path: String,
    pub format: String,
    pub size_bytes: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Provenance {
    pub run_id: String,
    pub timestamp_utc: String,
    pub tool_name: String,
    pub tool_version: String,
    pub command: String,
    pub inputs: Vec<FileProvenance>,
}

/// Pre-analysis file identity snapshot used to detect mid-run mutation (TOCTOU).
#[derive(Debug, Clone)]
pub struct InputSnapshot {
    pub role: String,
    pub path: std::path::PathBuf,
    size_bytes: u64,
    modified: Option<SystemTime>,
    #[cfg(unix)]
    dev_ino: (u64, u64),
}

/// Snapshot of run start time and input identities captured before reading datasets.
#[derive(Debug, Clone)]
pub struct RunSnapshot {
    pub start_time: SystemTime,
    pub inputs: Vec<InputSnapshot>,
}

fn capture_input(role: &str, path: &Path) -> Result<InputSnapshot> {
    let meta = fs::metadata(path).map_err(|e| {
        Error::Io(io::Error::new(
            e.kind(),
            format!("{role} '{}': {e}", path.display()),
        ))
    })?;
    #[cfg(unix)]
    let dev_ino = {
        use std::os::unix::fs::MetadataExt;
        (meta.dev(), meta.ino())
    };
    Ok(InputSnapshot {
        role: role.to_string(),
        path: path.to_path_buf(),
        size_bytes: meta.len(),
        modified: meta.modified().ok(),
        #[cfg(unix)]
        dev_ino,
    })
}

/// Capture start timestamp and file identity metadata for all inputs prior to analysis.
pub fn snapshot_inputs(inputs: &[(&str, &Path)]) -> Result<RunSnapshot> {
    let start_time = SystemTime::now();
    let mut snapped = Vec::with_capacity(inputs.len());
    for &(role, path) in inputs {
        snapped.push(capture_input(role, path)?);
    }
    Ok(RunSnapshot {
        start_time,
        inputs: snapped,
    })
}

fn to_hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Compute the lowercase hex SHA-256 digest and byte length of a file using constant memory,
/// returning the opened file's post-read identity metadata for TOCTOU verification.
fn sha256_file_checked(path: &Path) -> Result<(String, u64, InputSnapshot)> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; HASH_BUF_SIZE];
    let mut total_bytes = 0u64;

    loop {
        match file.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                hasher.update(&buf[..n]);
                total_bytes = total_bytes.saturating_add(n as u64);
            }
            Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(Error::Io(e)),
        }
    }

    let meta = file.metadata()?;
    #[cfg(unix)]
    let dev_ino = {
        use std::os::unix::fs::MetadataExt;
        (meta.dev(), meta.ino())
    };
    let after = InputSnapshot {
        role: String::new(),
        path: path.to_path_buf(),
        size_bytes: meta.len(),
        modified: meta.modified().ok(),
        #[cfg(unix)]
        dev_ino,
    };

    let digest = hasher.finalize();
    Ok((to_hex_lower(digest.as_slice()), total_bytes, after))
}

/// Compute the lowercase hex SHA-256 digest and byte length of a file using constant memory.
pub fn sha256_file(path: &Path) -> Result<(String, u64)> {
    let (hex, total_bytes, _) = sha256_file_checked(path)?;
    Ok((hex, total_bytes))
}

fn detect_format(path: &Path) -> String {
    FileFormat::from_path(path)
        .map(|f| f.as_str().to_string())
        .unwrap_or_else(|_| {
            path.extension()
                .and_then(|e| e.to_str())
                .filter(|s| !s.is_empty())
                .map(|s| s.to_ascii_lowercase())
                .unwrap_or_else(|| "unknown".to_string())
        })
}

/// Inspect a file and return its `FileProvenance` (role, path, format, size, SHA-256).
pub fn file_provenance(role: &str, path: &Path) -> Result<FileProvenance> {
    let (sha256, size_bytes) = sha256_file(path)?;
    Ok(FileProvenance {
        role: role.to_string(),
        path: path.display().to_string(),
        format: detect_format(path),
        size_bytes,
        sha256,
    })
}

/// Format a `SystemTime` as an ISO-8601 UTC timestamp (`YYYY-MM-DDTHH:MM:SSZ`).
fn format_utc_timestamp(now: SystemTime) -> String {
    let secs = now
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let days = (secs / SECS_PER_DAY) as i32;
    let sod = secs % SECS_PER_DAY;
    let hh = sod / 3_600;
    let mm = (sod % 3_600) / 60;
    let ss = sod % 60;
    format!("{}T{hh:02}:{mm:02}:{ss:02}Z", format_epoch_days(days))
}

fn next_run_id(now: SystemTime) -> String {
    let nanos = now
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let pid = std::process::id();
    let seq = RUN_SEQ.fetch_add(1, Ordering::Relaxed);
    format!("ds-{nanos:x}-{pid:x}-{seq:x}")
}

/// Build a reproducible `Provenance` record for the given command and `(role, path)` inputs.
pub fn build_provenance(command: &str, inputs: &[(&str, &Path)]) -> Result<Provenance> {
    let snap = snapshot_inputs(inputs)?;
    finalize_provenance(command, &snap)
}

/// Hash all inputs from a pre-analysis `RunSnapshot`, returning an error if any input
/// changed (size, modification time, or Unix `(dev, ino)`) during the run.
pub fn finalize_provenance(command: &str, snapshot: &RunSnapshot) -> Result<Provenance> {
    let mut hashed = Vec::with_capacity(snapshot.inputs.len());
    for inp in &snapshot.inputs {
        let after = capture_input(&inp.role, &inp.path)?;
        #[cfg(unix)]
        let inode_changed = after.dev_ino != inp.dev_ino;
        #[cfg(not(unix))]
        let inode_changed = false;

        if inode_changed || after.size_bytes != inp.size_bytes || after.modified != inp.modified {
            return Err(Error::Io(io::Error::other(format!(
                "input file '{}' changed while analysis was running",
                inp.path.display()
            ))));
        }

        let (sha256, size_bytes, after_hash) = sha256_file_checked(&inp.path)?;
        #[cfg(unix)]
        let hash_inode_changed = after_hash.dev_ino != inp.dev_ino;
        #[cfg(not(unix))]
        let hash_inode_changed = false;

        if hash_inode_changed
            || size_bytes != inp.size_bytes
            || after_hash.size_bytes != inp.size_bytes
            || after_hash.modified != inp.modified
        {
            return Err(Error::Io(io::Error::other(format!(
                "input file '{}' changed while hashing",
                inp.path.display()
            ))));
        }

        // Re-check path metadata after hashing to catch atomic rename/replacement during read.
        let after_path = capture_input(&inp.role, &inp.path)?;
        #[cfg(unix)]
        let path_inode_changed = after_path.dev_ino != inp.dev_ino;
        #[cfg(not(unix))]
        let path_inode_changed = false;

        if path_inode_changed
            || after_path.size_bytes != inp.size_bytes
            || after_path.modified != inp.modified
        {
            return Err(Error::Io(io::Error::other(format!(
                "input file '{}' changed while hashing",
                inp.path.display()
            ))));
        }
        hashed.push(FileProvenance {
            role: inp.role.clone(),
            path: inp.path.display().to_string(),
            format: detect_format(&inp.path),
            size_bytes,
            sha256,
        });
    }

    // Revalidate every input snapshot after the entire hashing loop finishes so an
    // earlier input cannot mutate while a later (larger) input is being hashed.
    for inp in &snapshot.inputs {
        let final_meta = capture_input(&inp.role, &inp.path)?;
        #[cfg(unix)]
        let final_inode_changed = final_meta.dev_ino != inp.dev_ino;
        #[cfg(not(unix))]
        let final_inode_changed = false;

        if final_inode_changed
            || final_meta.size_bytes != inp.size_bytes
            || final_meta.modified != inp.modified
        {
            return Err(Error::Io(io::Error::other(format!(
                "input file '{}' changed before provenance finalized",
                inp.path.display()
            ))));
        }
    }

    Ok(Provenance {
        run_id: next_run_id(snapshot.start_time),
        timestamp_utc: format_utc_timestamp(snapshot.start_time),
        tool_name: "dataslice".to_string(),
        tool_version: env!("CARGO_PKG_VERSION").to_string(),
        command: command.to_string(),
        inputs: hashed,
    })
}

#[cfg(not(unix))]
fn same_file(a: &Path, b: &Path) -> bool {
    if let (Ok(ca), Ok(cb)) = (fs::canonicalize(a), fs::canonicalize(b)) {
        if ca == cb {
            return true;
        }
    }
    false
}

/// Write a `Provenance` manifest as pretty-printed JSON (with trailing newline).
/// Refuses to overwrite any file listed in `provenance.inputs`.
/// Callers that may handle non-UTF-8 paths should prefer [`write_manifest_checked`].
pub fn write_manifest(path: &Path, provenance: &Provenance) -> Result<()> {
    for inp in &provenance.inputs {
        if inp.path.contains('\u{FFFD}') {
            return Err(Error::InvalidRule(format!(
                "provenance contains lossy non-UTF-8 path '{}'; use write_manifest_checked with original Path values",
                inp.path
            )));
        }
    }
    let input_paths: Vec<std::path::PathBuf> = provenance
        .inputs
        .iter()
        .map(|i| std::path::PathBuf::from(&i.path))
        .collect();
    let refs: Vec<&Path> = input_paths
        .iter()
        .map(std::path::PathBuf::as_path)
        .collect();
    write_manifest_checked(path, provenance, &refs)
}

/// Compute the lowercase hex SHA-256 digest of an in-memory byte slice.
pub fn sha256_bytes(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    to_hex_lower(&hasher.finalize())
}

/// Build a bounded-length sibling temp filename (<= 64 UTF-8 bytes of original name)
/// to avoid `ENAMETOOLONG` near `NAME_MAX` even for multi-byte UTF-8 filenames.
fn bounded_tmp_name(name: &str, pid: u32, seq: u64, suffix: &str) -> String {
    let mut end = name.len().min(64);
    while !name.is_char_boundary(end) {
        end -= 1;
    }
    let prefix = &name[..end];
    format!(".{prefix}.dataslice-{pid}-{seq}{suffix}.tmp")
}

/// Atomically write arbitrary `bytes` to `path`, refusing to overwrite any input file
/// captured in `snapshot` (using a pinned `O_DIRECTORY` handle on Unix).
pub fn write_bytes_for_snapshot(path: &Path, bytes: &[u8], snapshot: &RunSnapshot) -> Result<()> {
    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => {
            fs::create_dir_all(p)?;
            p
        }
        _ => Path::new("."),
    };

    let pid = std::process::id();
    let seq = RUN_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = bounded_tmp_name(
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("output"),
        pid,
        seq,
        "",
    );

    #[cfg(unix)]
    {
        let ids: Vec<(u64, u64)> = snapshot.inputs.iter().map(|i| i.dev_ino).collect();
        unix_write_manifest_at(parent, path, &tmp_name, bytes, &ids)
    }

    #[cfg(not(unix))]
    {
        let refs: Vec<&Path> = snapshot.inputs.iter().map(|i| i.path.as_path()).collect();
        write_manifest_non_unix(parent, path, &tmp_name, bytes, &refs)
    }
}

/// Pre-validate that `dir` is non-empty, exists (or can be created as a directory), and
/// none of `filenames` currently resolves to an input file captured in `snapshot`.
pub fn validate_out_dir_for_snapshot(
    dir: &Path,
    filenames: &[&str],
    snapshot: &RunSnapshot,
) -> Result<()> {
    if dir.as_os_str().is_empty() {
        return Err(Error::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            "output directory path must not be empty",
        )));
    }
    fs::create_dir_all(dir)?;

    #[cfg(unix)]
    {
        let ids: Vec<(u64, u64)> = snapshot.inputs.iter().map(|i| i.dev_ino).collect();
        let dir_fd = open_pinned_dir(dir)?;
        for &name in filenames {
            let c_dest = to_cstring(name.as_bytes(), "invalid file name")?;
            check_not_input_at(dir_fd.0, &c_dest, &dir.join(name), &ids)?;
        }
        Ok(())
    }

    #[cfg(not(unix))]
    {
        let refs: Vec<&Path> = snapshot.inputs.iter().map(|i| i.path.as_path()).collect();
        for &name in filenames {
            let dest = dir.join(name);
            for &inp in &refs {
                if same_file(&dest, inp) {
                    return Err(Error::InvalidRule(format!(
                        "output path '{}' must not overwrite input file '{}'",
                        dest.display(),
                        inp.display()
                    )));
                }
            }
        }
        Ok(())
    }
}

/// Atomically write multiple named files into `dir` using a single pinned `O_DIRECTORY`
/// handle on Unix. Pre-validates *all* target filenames against `snapshot.inputs` before
/// creating any temp file, writes & syncs all temp files, and only then renames them into
/// place (preventing torn dossiers if a later filename collides with an input).
pub fn write_files_in_dir_for_snapshot(
    dir: &Path,
    files: &[(&str, &[u8])],
    snapshot: &RunSnapshot,
) -> Result<()> {
    if dir.as_os_str().is_empty() {
        return Err(Error::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            "output directory path must not be empty",
        )));
    }
    fs::create_dir_all(dir)?;

    let pid = std::process::id();
    let seq = RUN_SEQ.fetch_add(1, Ordering::Relaxed);

    #[cfg(unix)]
    {
        use std::os::unix::io::FromRawFd;

        let ids: Vec<(u64, u64)> = snapshot.inputs.iter().map(|i| i.dev_ino).collect();
        let dir_fd = open_pinned_dir(dir)?;

        let mut prepared = Vec::with_capacity(files.len());
        for (idx, &(name, bytes)) in files.iter().enumerate() {
            let c_dest = to_cstring(name.as_bytes(), "invalid file name")?;
            check_not_input_at(dir_fd.0, &c_dest, &dir.join(name), &ids)?;
            let tmp_name = bounded_tmp_name(name, pid, seq, &format!("-{idx}"));
            let c_tmp = to_cstring(tmp_name.as_bytes(), "invalid temp name")?;
            prepared.push((c_dest, c_tmp, bytes));
        }

        let mut created_tmps: Vec<std::ffi::CString> = Vec::with_capacity(prepared.len());
        for (c_dest, c_tmp, bytes) in &prepared {
            let raw_tmp = unsafe {
                libc::openat(
                    dir_fd.0,
                    c_tmp.as_ptr(),
                    libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_CLOEXEC,
                    0o666 as libc::c_uint,
                )
            };
            if raw_tmp < 0 {
                let err = io::Error::last_os_error();
                for prev in &created_tmps {
                    unsafe {
                        libc::unlinkat(dir_fd.0, prev.as_ptr(), 0);
                    }
                }
                return Err(Error::Io(err));
            }
            created_tmps.push(c_tmp.clone());
            let mut tmp = unsafe { File::from_raw_fd(raw_tmp) };
            if let Err(e) = tmp.write_all(bytes).and_then(|()| tmp.sync_all()) {
                drop(tmp);
                for prev in &created_tmps {
                    unsafe {
                        libc::unlinkat(dir_fd.0, prev.as_ptr(), 0);
                    }
                }
                return Err(Error::Io(e));
            }
            drop(tmp);
            let _ = c_dest;
        }

        for (idx, (c_dest, c_tmp, _)) in prepared.iter().enumerate() {
            if unsafe { libc::renameat(dir_fd.0, c_tmp.as_ptr(), dir_fd.0, c_dest.as_ptr()) } < 0 {
                let err = io::Error::last_os_error();
                for (_, rem_tmp, _) in &prepared[idx..] {
                    unsafe {
                        libc::unlinkat(dir_fd.0, rem_tmp.as_ptr(), 0);
                    }
                }
                return Err(Error::Io(err));
            }
        }
        Ok(())
    }

    #[cfg(not(unix))]
    {
        let refs: Vec<&Path> = snapshot.inputs.iter().map(|i| i.path.as_path()).collect();
        for &(name, _) in files {
            let dest = dir.join(name);
            for &inp in &refs {
                if same_file(&dest, inp) {
                    return Err(Error::InvalidRule(format!(
                        "output path '{}' must not overwrite input file '{}'",
                        dest.display(),
                        inp.display()
                    )));
                }
            }
        }
        let mut staged = Vec::with_capacity(files.len());
        for (idx, &(name, bytes)) in files.iter().enumerate() {
            let tmp_path = dir.join(bounded_tmp_name(name, pid, seq, &format!("-{idx}")));
            let mut tmp = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp_path)?;
            if let Err(e) = tmp.write_all(bytes).and_then(|()| tmp.sync_all()) {
                drop(tmp);
                let _ = fs::remove_file(&tmp_path);
                for (prev, _) in &staged {
                    let _ = fs::remove_file(prev);
                }
                return Err(Error::Io(e));
            }
            drop(tmp);
            staged.push((tmp_path, dir.join(name)));
        }
        for (idx, (tmp_path, dest)) in staged.iter().enumerate() {
            if let Err(e) = fs::rename(tmp_path, dest) {
                for (rem_tmp, _) in &staged[idx..] {
                    let _ = fs::remove_file(rem_tmp);
                }
                return Err(Error::Io(e));
            }
        }
        Ok(())
    }
}

/// Write a `Provenance` manifest atomically, comparing the destination against the
/// stable input identities (`dev_ino` on Unix) captured in `snapshot` before analysis.
pub fn write_manifest_for_snapshot(
    path: &Path,
    provenance: &Provenance,
    snapshot: &RunSnapshot,
) -> Result<()> {
    let mut json = serde_json::to_string_pretty(provenance)?;
    json.push('\n');
    write_bytes_for_snapshot(path, json.as_bytes(), snapshot)
}

/// Write a `Provenance` manifest atomically via an exclusively created sibling temp file
/// (`create_new(true)` + `rename`), checking against the original un-lossy `Path` slices.
/// Never truncates an existing inode (symlink or hard-link target).
/// On Unix, pins the destination directory handle (`O_DIRECTORY`) so symlink redirection
/// of a parent directory cannot cause `renameat` to overwrite an input file, and fails
/// closed if any input metadata lookup fails.
pub fn write_manifest_checked(
    path: &Path,
    provenance: &Provenance,
    input_paths: &[&Path],
) -> Result<()> {
    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => {
            fs::create_dir_all(p)?;
            p
        }
        _ => Path::new("."),
    };

    let mut json = serde_json::to_string_pretty(provenance)?;
    json.push('\n');

    let pid = std::process::id();
    let seq = RUN_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = bounded_tmp_name(
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("manifest"),
        pid,
        seq,
        "",
    );

    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let mut ids = Vec::with_capacity(input_paths.len());
        for &inp in input_paths {
            let meta = fs::metadata(inp)?;
            ids.push((meta.dev(), meta.ino()));
        }
        unix_write_manifest_at(parent, path, &tmp_name, json.as_bytes(), &ids)
    }

    #[cfg(not(unix))]
    {
        write_manifest_non_unix(parent, path, &tmp_name, json.as_bytes(), input_paths)
    }
}

#[cfg(not(unix))]
fn write_manifest_non_unix(
    parent: &Path,
    path: &Path,
    tmp_name: &str,
    bytes: &[u8],
    input_paths: &[&Path],
) -> Result<()> {
    for &inp in input_paths {
        if same_file(path, inp) {
            return Err(Error::InvalidRule(format!(
                "output path '{}' must not overwrite input file '{}'",
                path.display(),
                inp.display()
            )));
        }
    }

    let tmp_path = parent.join(tmp_name);
    let mut tmp = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp_path)?;
    if let Err(e) = tmp.write_all(bytes).and_then(|()| tmp.sync_all()) {
        drop(tmp);
        let _ = fs::remove_file(&tmp_path);
        return Err(Error::Io(e));
    }
    drop(tmp);

    if let Err(e) = fs::rename(&tmp_path, path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(Error::Io(e));
    }
    Ok(())
}

#[cfg(unix)]
struct DirFd(libc::c_int);

#[cfg(unix)]
impl Drop for DirFd {
    fn drop(&mut self) {
        unsafe {
            libc::close(self.0);
        }
    }
}

#[cfg(unix)]
fn to_cstring(bytes: &[u8], msg: &str) -> Result<std::ffi::CString> {
    std::ffi::CString::new(bytes)
        .map_err(|_| Error::Io(io::Error::new(io::ErrorKind::InvalidInput, msg)))
}

#[cfg(unix)]
fn open_pinned_dir(parent: &Path) -> Result<DirFd> {
    use std::os::unix::ffi::OsStrExt;
    let c_parent = to_cstring(parent.as_os_str().as_bytes(), "invalid parent path")?;
    let raw_dir = unsafe {
        libc::open(
            c_parent.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
        )
    };
    if raw_dir < 0 {
        return Err(Error::Io(io::Error::last_os_error()));
    }
    Ok(DirFd(raw_dir))
}

#[cfg(unix)]
fn check_not_input_at(
    dir_fd: libc::c_int,
    c_dest: &std::ffi::CString,
    dest_path: &Path,
    input_dev_inos: &[(u64, u64)],
) -> Result<()> {
    let mut dest_stat: libc::stat = unsafe { std::mem::zeroed() };
    let dest_exists = unsafe { libc::fstatat(dir_fd, c_dest.as_ptr(), &mut dest_stat, 0) } == 0;

    let mut dest_lstat: libc::stat = unsafe { std::mem::zeroed() };
    let dest_lexists = if unsafe {
        libc::fstatat(
            dir_fd,
            c_dest.as_ptr(),
            &mut dest_lstat,
            libc::AT_SYMLINK_NOFOLLOW,
        )
    } == 0
    {
        true
    } else {
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ENOENT) {
            false
        } else {
            return Err(Error::Io(err));
        }
    };

    for &(inp_dev, inp_ino) in input_dev_inos {
        #[allow(clippy::unnecessary_cast)]
        let matches_followed =
            dest_exists && dest_stat.st_dev as u64 == inp_dev && dest_stat.st_ino as u64 == inp_ino;
        #[allow(clippy::unnecessary_cast)]
        let matches_link = dest_lexists
            && dest_lstat.st_dev as u64 == inp_dev
            && dest_lstat.st_ino as u64 == inp_ino;
        if matches_followed || matches_link {
            return Err(Error::InvalidRule(format!(
                "output path '{}' must not overwrite an input file",
                dest_path.display()
            )));
        }
    }
    Ok(())
}

#[cfg(unix)]
fn unix_write_manifest_at(
    parent: &Path,
    dest_path: &Path,
    tmp_name: &str,
    bytes: &[u8],
    input_dev_inos: &[(u64, u64)],
) -> Result<()> {
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::io::FromRawFd;

    let file_name = dest_path.file_name().ok_or_else(|| {
        Error::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("output path '{}' has no file name", dest_path.display()),
        ))
    })?;

    let c_dest = to_cstring(file_name.as_bytes(), "invalid file name")?;
    let c_tmp = to_cstring(tmp_name.as_bytes(), "invalid temp name")?;
    let dir_fd = open_pinned_dir(parent)?;
    check_not_input_at(dir_fd.0, &c_dest, dest_path, input_dev_inos)?;

    let raw_tmp = unsafe {
        libc::openat(
            dir_fd.0,
            c_tmp.as_ptr(),
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_CLOEXEC,
            0o666 as libc::c_uint,
        )
    };
    if raw_tmp < 0 {
        return Err(Error::Io(io::Error::last_os_error()));
    }
    let mut tmp = unsafe { File::from_raw_fd(raw_tmp) };

    if let Err(e) = tmp.write_all(bytes).and_then(|()| tmp.sync_all()) {
        drop(tmp);
        unsafe {
            libc::unlinkat(dir_fd.0, c_tmp.as_ptr(), 0);
        }
        return Err(Error::Io(e));
    }
    drop(tmp);

    if unsafe { libc::renameat(dir_fd.0, c_tmp.as_ptr(), dir_fd.0, c_dest.as_ptr()) } < 0 {
        let err = io::Error::last_os_error();
        unsafe {
            libc::unlinkat(dir_fd.0, c_tmp.as_ptr(), 0);
        }
        return Err(Error::Io(err));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::time::Duration;

    fn temp_path(name: &str) -> std::path::PathBuf {
        let pid = std::process::id();
        std::env::temp_dir().join(format!("dataslice_{pid}_{name}"))
    }

    #[test]
    fn sha256_matches_known_abc_vector() {
        let path = temp_path("sha256_abc.bin");
        let mut f = File::create(&path).unwrap();
        f.write_all(b"abc").unwrap();
        drop(f);

        let (hex, size) = sha256_file(&path).unwrap();
        assert_eq!(size, 3);
        assert_eq!(
            hex,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn sha256_handles_empty_and_multichunk_files() {
        let empty = temp_path("sha256_empty.bin");
        File::create(&empty).unwrap();
        let (hex, size) = sha256_file(&empty).unwrap();
        assert_eq!(size, 0);
        assert_eq!(
            hex,
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        let _ = fs::remove_file(&empty);

        // > 64 KiB non-multiple of buffer size (150_000 bytes of 'a')
        let big = temp_path("sha256_big.bin");
        let data = vec![b'a'; 150_000];
        fs::write(&big, &data).unwrap();
        let (hex_big, size_big) = sha256_file(&big).unwrap();
        assert_eq!(size_big, 150_000);
        let mut expected = Sha256::new();
        expected.update(&data);
        assert_eq!(hex_big, to_hex_lower(expected.finalize().as_slice()));
        let _ = fs::remove_file(&big);
    }

    #[test]
    fn formats_utc_timestamps_and_detects_formats() {
        assert_eq!(format_utc_timestamp(UNIX_EPOCH), "1970-01-01T00:00:00Z");
        // 2024-02-29T23:59:59Z (leap day)
        let leap = UNIX_EPOCH + Duration::from_secs(1_709_251_199);
        assert_eq!(format_utc_timestamp(leap), "2024-02-29T23:59:59Z");

        assert_eq!(detect_format(Path::new("rules.json")), "json");
        assert_eq!(detect_format(Path::new("noext")), "unknown");
        assert_eq!(detect_format(Path::new("trailing.")), "unknown");
    }

    #[test]
    fn roundtrips_manifest_and_refuses_input_overwrite() {
        let dir = temp_path("manifest_dir");
        let input = dir.join("input.csv");
        let manifest_path = dir.join("nested/manifest.json");
        fs::create_dir_all(&dir).unwrap();
        fs::write(&input, "a,b\n1,2\n").unwrap();

        let p1 = build_provenance("profile", &[("input", &input)]).unwrap();
        let p2 = build_provenance("profile", &[("input", &input)]).unwrap();
        assert_ne!(p1.run_id, p2.run_id);

        // Refuse overwriting input file directly, via nonexistent parent traversal, or via hard link
        assert!(write_manifest(&input, &p1).is_err());
        let traversal = dir.join("nonexistent_sub/../input.csv");
        assert!(write_manifest_checked(&traversal, &p1, &[input.as_path()]).is_err());
        #[cfg(unix)]
        {
            let hardlink = dir.join("input_hardlink.json");
            fs::hard_link(&input, &hardlink).unwrap();
            assert!(write_manifest_checked(&hardlink, &p1, &[input.as_path()]).is_err());
        }

        write_manifest(&manifest_path, &p1).unwrap();
        let raw = fs::read_to_string(&manifest_path).unwrap();
        assert!(raw.ends_with('\n'));
        let loaded: Provenance = serde_json::from_str(&raw).unwrap();
        assert_eq!(loaded, p1);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn finalize_rejects_resized_and_replaced_inputs() {
        let dir = temp_path("toctou_dir");
        fs::create_dir_all(&dir).unwrap();
        let input = dir.join("data.csv");
        fs::write(&input, "12345").unwrap();

        // Resized input must fail finalization
        let snap1 = snapshot_inputs(&[("input", &input)]).unwrap();
        fs::write(&input, "123456789").unwrap();
        assert!(finalize_provenance("profile", &snap1).is_err());

        // Atomic same-size replacement (new inode on Unix) must fail finalization
        #[cfg(unix)]
        {
            let snap2 = snapshot_inputs(&[("input", &input)]).unwrap();
            let replacement = dir.join("replacement.csv");
            fs::write(&replacement, "abcdefghi").unwrap();
            fs::rename(&replacement, &input).unwrap();
            assert!(finalize_provenance("profile", &snap2).is_err());
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn bounded_tmp_name_caps_utf8_bytes_and_protects_input_overwrite() {
        let emoji = "🦀".repeat(70); // 280 UTF-8 bytes
        let tmp = bounded_tmp_name(&emoji, 12345, 7, "-0");
        assert!(tmp.len() <= 132, "tmp name too long: {} bytes", tmp.len());
        assert!(tmp.starts_with('.'));
        assert!(tmp.ends_with(".tmp"));

        let input = temp_path("write_bytes_guard.csv");
        fs::write(&input, b"a,b\n1,2\n").unwrap();
        let snap = snapshot_inputs(&[("input", &input)]).unwrap();
        assert!(write_bytes_for_snapshot(&input, b"clobber", &snap).is_err());
        assert_eq!(fs::read(&input).unwrap(), b"a,b\n1,2\n");
        let _ = fs::remove_file(&input);
    }
}
