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
#[serde(deny_unknown_fields)]
pub struct FileProvenance {
    pub role: String,
    pub path: String,
    pub format: String,
    pub size_bytes: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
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

/// Open `path` without blocking on FIFOs/devices (`O_NONBLOCK` on Unix), verify on the
/// opened descriptor (`fstat`) that it is a regular file, and clear `O_NONBLOCK`.
pub(crate) fn open_regular_file(path: &Path) -> io::Result<(File, fs::Metadata)> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        use std::os::unix::io::AsRawFd;

        let file = fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(path)?;
        let meta = file.metadata()?;
        if !meta.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "target is not a regular file",
            ));
        }
        let fd = file.as_raw_fd();
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
        if flags < 0 {
            return Err(io::Error::last_os_error());
        }
        if unsafe { libc::fcntl(fd, libc::F_SETFL, flags & !libc::O_NONBLOCK) } < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok((file, meta))
    }

    #[cfg(not(unix))]
    {
        let pre = fs::metadata(path)?;
        if !pre.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "target is not a regular file",
            ));
        }
        let file = File::open(path)?;
        let meta = file.metadata()?;
        if !meta.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "target is not a regular file",
            ));
        }
        Ok((file, meta))
    }
}

/// Compute the lowercase hex SHA-256 digest and byte length of a file using constant memory,
/// returning the opened file's post-read identity metadata for TOCTOU verification.
fn sha256_file_checked(path: &Path) -> Result<(String, u64, InputSnapshot)> {
    let (mut file, _open_meta) = open_regular_file(path)?;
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

/// Which manifest sections [`verify_manifest`] should validate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum VerifyScope {
    #[default]
    All,
    InputsOnly,
    OutputsOnly,
}

impl VerifyScope {
    pub fn as_str(self) -> &'static str {
        match self {
            VerifyScope::All => "all",
            VerifyScope::InputsOnly => "inputs_only",
            VerifyScope::OutputsOnly => "outputs_only",
        }
    }
}

/// Whether a verified artifact came from `inputs` or `outputs`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerifySection {
    Input,
    Output,
}

impl VerifySection {
    pub fn as_str(self) -> &'static str {
        match self {
            VerifySection::Input => "input",
            VerifySection::Output => "output",
        }
    }
}

/// Verification outcome for a single manifest artifact.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum VerifyStatus {
    Verified,
    HashMismatch,
    SizeMismatch,
    Missing,
    Error,
}

impl VerifyStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            VerifyStatus::Verified => "VERIFIED",
            VerifyStatus::HashMismatch => "HASH_MISMATCH",
            VerifyStatus::SizeMismatch => "SIZE_MISMATCH",
            VerifyStatus::Missing => "MISSING",
            VerifyStatus::Error => "ERROR",
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct VerifyOptions {
    /// Optional base directory used to resolve relative artifact paths recorded in the manifest.
    pub base_dir: Option<std::path::PathBuf>,
    pub scope: VerifyScope,
}

#[derive(Debug, Clone, Serialize)]
pub struct VerifiedArtifact {
    pub section: VerifySection,
    pub role: String,
    pub path: String,
    pub resolved_path: String,
    pub format: String,
    pub expected_size_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actual_size_bytes: Option<u64>,
    pub expected_sha256: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actual_sha256: Option<String>,
    pub status: VerifyStatus,
    pub passed: bool,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct VerifyReport {
    pub manifest_path: String,
    pub run_id: String,
    pub timestamp_utc: String,
    pub tool_name: String,
    pub tool_version: String,
    pub command: String,
    pub scope: VerifyScope,
    pub verified_count: usize,
    pub failed_count: usize,
    pub all_verified: bool,
    pub artifacts: Vec<VerifiedArtifact>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ParsedManifest {
    run_id: String,
    timestamp_utc: String,
    tool_name: String,
    tool_version: String,
    command: String,
    inputs: Vec<FileProvenance>,
    #[serde(default)]
    outputs: Option<Vec<FileProvenance>>,
    #[serde(default)]
    #[allow(dead_code)]
    disclaimer: Option<String>,
}

fn is_valid_sha256_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn resolve_verify_path(
    section: VerifySection,
    raw_path: &Path,
    manifest_dir: &Path,
    base_dir: Option<&Path>,
    scope: VerifyScope,
) -> std::path::PathBuf {
    match section {
        VerifySection::Input => {
            if raw_path.is_relative() {
                match base_dir {
                    Some(base) => base.join(raw_path),
                    None => raw_path.to_path_buf(),
                }
            } else {
                raw_path.to_path_buf()
            }
        }
        VerifySection::Output => {
            let Some(fname) = raw_path.file_name() else {
                return raw_path.to_path_buf();
            };
            match base_dir {
                None => manifest_dir.join(fname),
                Some(base) => match scope {
                    VerifyScope::OutputsOnly => base.join(fname),
                    VerifyScope::All | VerifyScope::InputsOnly => {
                        let sibling = manifest_dir.join(fname);
                        if sibling.exists() {
                            sibling
                        } else {
                            base.join(fname)
                        }
                    }
                },
            }
        }
    }
}

fn verify_one_entry(
    section: VerifySection,
    entry: &FileProvenance,
    manifest_dir: &Path,
    base_dir: Option<&Path>,
    scope: VerifyScope,
) -> VerifiedArtifact {
    let raw_path = Path::new(&entry.path);
    let resolved_buf = resolve_verify_path(section, raw_path, manifest_dir, base_dir, scope);
    let resolved_str = resolved_buf.display().to_string();

    if entry.path.contains('\u{FFFD}') {
        return VerifiedArtifact {
            section,
            role: entry.role.clone(),
            path: entry.path.clone(),
            resolved_path: resolved_str,
            format: entry.format.clone(),
            expected_size_bytes: entry.size_bytes,
            actual_size_bytes: None,
            expected_sha256: entry.sha256.clone(),
            actual_sha256: None,
            status: VerifyStatus::Error,
            passed: false,
            detail: "manifest path contains lossy non-UTF-8 replacement characters".to_string(),
        };
    }

    let (mut file, before_meta) = match open_regular_file(&resolved_buf) {
        Ok(pair) => pair,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return VerifiedArtifact {
                section,
                role: entry.role.clone(),
                path: entry.path.clone(),
                resolved_path: resolved_str,
                format: entry.format.clone(),
                expected_size_bytes: entry.size_bytes,
                actual_size_bytes: None,
                expected_sha256: entry.sha256.clone(),
                actual_sha256: None,
                status: VerifyStatus::Missing,
                passed: false,
                detail: "file not found".to_string(),
            };
        }
        Err(e) => {
            return VerifiedArtifact {
                section,
                role: entry.role.clone(),
                path: entry.path.clone(),
                resolved_path: resolved_str,
                format: entry.format.clone(),
                expected_size_bytes: entry.size_bytes,
                actual_size_bytes: None,
                expected_sha256: entry.sha256.clone(),
                actual_sha256: None,
                status: VerifyStatus::Error,
                passed: false,
                detail: e.to_string(),
            };
        }
    };

    #[cfg(unix)]
    let before_dev_ino = {
        use std::os::unix::fs::MetadataExt;
        (before_meta.dev(), before_meta.ino())
    };
    let before_size = before_meta.len();
    let before_mtime = before_meta.modified().ok();

    let mut hasher = Sha256::new();
    let mut buf = [0u8; HASH_BUF_SIZE];
    let mut actual_size = 0u64;
    loop {
        match file.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                hasher.update(&buf[..n]);
                actual_size = actual_size.saturating_add(n as u64);
            }
            Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => {
                return VerifiedArtifact {
                    section,
                    role: entry.role.clone(),
                    path: entry.path.clone(),
                    resolved_path: resolved_str,
                    format: entry.format.clone(),
                    expected_size_bytes: entry.size_bytes,
                    actual_size_bytes: None,
                    expected_sha256: entry.sha256.clone(),
                    actual_sha256: None,
                    status: VerifyStatus::Error,
                    passed: false,
                    detail: format!("read error: {e}"),
                };
            }
        }
    }
    let actual_sha256 = to_hex_lower(hasher.finalize().as_slice());

    let fd_meta = match file.metadata() {
        Ok(m) => m,
        Err(e) => {
            return VerifiedArtifact {
                section,
                role: entry.role.clone(),
                path: entry.path.clone(),
                resolved_path: resolved_str,
                format: entry.format.clone(),
                expected_size_bytes: entry.size_bytes,
                actual_size_bytes: None,
                expected_sha256: entry.sha256.clone(),
                actual_sha256: None,
                status: VerifyStatus::Error,
                passed: false,
                detail: format!("metadata error: {e}"),
            };
        }
    };
    let path_meta = match fs::metadata(&resolved_buf) {
        Ok(m) => m,
        Err(_) => {
            return VerifiedArtifact {
                section,
                role: entry.role.clone(),
                path: entry.path.clone(),
                resolved_path: resolved_str,
                format: entry.format.clone(),
                expected_size_bytes: entry.size_bytes,
                actual_size_bytes: None,
                expected_sha256: entry.sha256.clone(),
                actual_sha256: None,
                status: VerifyStatus::Error,
                passed: false,
                detail: "file changed while hashing".to_string(),
            };
        }
    };

    #[cfg(unix)]
    let inode_changed = {
        use std::os::unix::fs::MetadataExt;
        (fd_meta.dev(), fd_meta.ino()) != before_dev_ino
            || (path_meta.dev(), path_meta.ino()) != before_dev_ino
    };
    #[cfg(not(unix))]
    let inode_changed = false;

    if inode_changed
        || !path_meta.is_file()
        || actual_size != before_size
        || fd_meta.len() != before_size
        || path_meta.len() != before_size
        || fd_meta.modified().ok() != before_mtime
        || path_meta.modified().ok() != before_mtime
    {
        return VerifiedArtifact {
            section,
            role: entry.role.clone(),
            path: entry.path.clone(),
            resolved_path: resolved_str,
            format: entry.format.clone(),
            expected_size_bytes: entry.size_bytes,
            actual_size_bytes: None,
            expected_sha256: entry.sha256.clone(),
            actual_sha256: None,
            status: VerifyStatus::Error,
            passed: false,
            detail: "file changed while hashing".to_string(),
        };
    }

    if actual_size != entry.size_bytes {
        return VerifiedArtifact {
            section,
            role: entry.role.clone(),
            path: entry.path.clone(),
            resolved_path: resolved_str,
            format: entry.format.clone(),
            expected_size_bytes: entry.size_bytes,
            actual_size_bytes: Some(actual_size),
            expected_sha256: entry.sha256.clone(),
            actual_sha256: Some(actual_sha256),
            status: VerifyStatus::SizeMismatch,
            passed: false,
            detail: format!(
                "size mismatch: expected {} bytes, got {actual_size} bytes",
                entry.size_bytes
            ),
        };
    }

    if actual_sha256 != entry.sha256 {
        let detail = format!(
            "sha256 mismatch: expected {}…, got {}…",
            &entry.sha256[..16],
            &actual_sha256[..16]
        );
        return VerifiedArtifact {
            section,
            role: entry.role.clone(),
            path: entry.path.clone(),
            resolved_path: resolved_str,
            format: entry.format.clone(),
            expected_size_bytes: entry.size_bytes,
            actual_size_bytes: Some(actual_size),
            expected_sha256: entry.sha256.clone(),
            actual_sha256: Some(actual_sha256),
            status: VerifyStatus::HashMismatch,
            passed: false,
            detail,
        };
    }

    VerifiedArtifact {
        section,
        role: entry.role.clone(),
        path: entry.path.clone(),
        resolved_path: resolved_str,
        format: entry.format.clone(),
        expected_size_bytes: entry.size_bytes,
        actual_size_bytes: Some(actual_size),
        expected_sha256: entry.sha256.clone(),
        actual_sha256: Some(actual_sha256),
        status: VerifyStatus::Verified,
        passed: true,
        detail: format!("sha256 & size verified ({actual_size} bytes)"),
    }
}

/// Verify the cryptographic SHA-256 digests and byte lengths recorded in a standalone
/// provenance manifest (`--manifest`) or an evidence dossier `manifest.json`.
pub fn verify_manifest(manifest_path: &Path, options: &VerifyOptions) -> Result<VerifyReport> {
    let (manifest_file, _) = open_regular_file(manifest_path).map_err(|e| {
        Error::Io(io::Error::new(
            e.kind(),
            format!("manifest '{}': {e}", manifest_path.display()),
        ))
    })?;
    if let Some(ref base) = options.base_dir {
        if base.as_os_str().is_empty() {
            return Err(Error::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "base_dir must not be empty",
            )));
        }
        let bmeta = fs::metadata(base).map_err(|e| {
            Error::Io(io::Error::new(
                e.kind(),
                format!("base_dir '{}': {e}", base.display()),
            ))
        })?;
        if !bmeta.is_dir() {
            return Err(Error::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("base_dir '{}' is not a directory", base.display()),
            )));
        }
    }

    let reader = io::BufReader::new(manifest_file);
    let parsed: ParsedManifest = serde_json::from_reader(reader)?;

    for (field, val) in [
        ("run_id", parsed.run_id.as_str()),
        ("timestamp_utc", parsed.timestamp_utc.as_str()),
        ("tool_name", parsed.tool_name.as_str()),
        ("tool_version", parsed.tool_version.as_str()),
        ("command", parsed.command.as_str()),
    ] {
        if val.trim().is_empty() {
            return Err(Error::InvalidRule(format!(
                "manifest '{field}' must not be empty"
            )));
        }
    }
    if parsed.inputs.is_empty() {
        return Err(Error::InvalidRule(
            "manifest 'inputs' must contain at least one entry".to_string(),
        ));
    }
    if parsed.outputs.as_ref().is_some_and(Vec::is_empty) {
        return Err(Error::InvalidRule(
            "manifest 'outputs' must not be an empty array".to_string(),
        ));
    }

    for entry in parsed.inputs.iter().chain(parsed.outputs.iter().flatten()) {
        if entry.role.trim().is_empty() {
            return Err(Error::InvalidRule(
                "manifest entry role must not be empty".to_string(),
            ));
        }
        if entry.path.is_empty() {
            return Err(Error::InvalidRule(format!(
                "manifest entry '{}' path must not be empty",
                entry.role
            )));
        }
        if entry.format.trim().is_empty() {
            return Err(Error::InvalidRule(format!(
                "manifest entry '{}' format must not be empty",
                entry.role
            )));
        }
        if !is_valid_sha256_hex(&entry.sha256) {
            return Err(Error::InvalidRule(format!(
                "manifest entry '{}' ('{}') has invalid sha256 digest '{}' (expected 64 lowercase hex chars)",
                entry.role, entry.path, entry.sha256
            )));
        }
    }

    let mut targets: Vec<(VerifySection, &FileProvenance)> = Vec::new();
    if matches!(options.scope, VerifyScope::All | VerifyScope::InputsOnly) {
        for inp in &parsed.inputs {
            targets.push((VerifySection::Input, inp));
        }
    }
    if matches!(options.scope, VerifyScope::All | VerifyScope::OutputsOnly) {
        match &parsed.outputs {
            Some(outs) => {
                for out in outs {
                    targets.push((VerifySection::Output, out));
                }
            }
            None if options.scope == VerifyScope::OutputsOnly => {
                return Err(Error::InvalidRule(format!(
                    "manifest '{}' has no 'outputs' section to verify with --outputs-only",
                    manifest_path.display()
                )));
            }
            None => {}
        }
    }

    if targets.is_empty() {
        return Err(Error::InvalidRule(format!(
            "manifest '{}' contains no artifacts for scope '{}'",
            manifest_path.display(),
            options.scope.as_str()
        )));
    }

    let manifest_dir = manifest_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let base_ref = options.base_dir.as_deref();
    let mut artifacts = Vec::with_capacity(targets.len());
    for (sec, entry) in targets {
        artifacts.push(verify_one_entry(
            sec,
            entry,
            manifest_dir,
            base_ref,
            options.scope,
        ));
    }

    let verified_count = artifacts.iter().filter(|a| a.passed).count();
    let failed_count = artifacts.len() - verified_count;

    Ok(VerifyReport {
        manifest_path: manifest_path.display().to_string(),
        run_id: parsed.run_id,
        timestamp_utc: parsed.timestamp_utc,
        tool_name: parsed.tool_name,
        tool_version: parsed.tool_version,
        command: parsed.command,
        scope: options.scope,
        verified_count,
        failed_count,
        all_verified: failed_count == 0,
        artifacts,
    })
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

    #[test]
    fn verify_manifest_detects_tampering_resizing_missing_and_scopes() {
        let pid = std::process::id();
        let dir = std::env::temp_dir().join(format!("dataslice_verify_test_{pid}"));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let inp = dir.join("input.csv");
        let out_file = dir.join("report.md");
        fs::write(&inp, b"x,y\n1,2\n").unwrap();
        fs::write(&out_file, b"# Report\n").unwrap();

        let prov = build_provenance("evidence", &[("input", inp.as_path())]).unwrap();
        let out_entry = file_provenance("report_md", &out_file).unwrap();
        let manifest_path = dir.join("manifest.json");
        let manifest_val = serde_json::json!({
            "run_id": prov.run_id,
            "timestamp_utc": prov.timestamp_utc,
            "tool_name": prov.tool_name,
            "tool_version": prov.tool_version,
            "command": prov.command,
            "inputs": prov.inputs,
            "outputs": [out_entry],
            "disclaimer": "test disclaimer"
        });
        fs::write(
            &manifest_path,
            serde_json::to_vec_pretty(&manifest_val).unwrap(),
        )
        .unwrap();

        // 1. Clean dossier verifies 2/2
        let ok = verify_manifest(&manifest_path, &VerifyOptions::default()).unwrap();
        assert!(ok.all_verified);
        assert_eq!(ok.verified_count, 2);
        assert_eq!(ok.failed_count, 0);

        // 2. Same-size byte flip -> HashMismatch
        fs::write(&out_file, b"# ReporX\n").unwrap();
        let hash_bad = verify_manifest(&manifest_path, &VerifyOptions::default()).unwrap();
        assert!(!hash_bad.all_verified);
        assert_eq!(hash_bad.artifacts[1].status, VerifyStatus::HashMismatch);

        // 3. InputsOnly ignores tampered output
        let inp_only = verify_manifest(
            &manifest_path,
            &VerifyOptions {
                base_dir: None,
                scope: VerifyScope::InputsOnly,
            },
        )
        .unwrap();
        assert!(inp_only.all_verified);
        assert_eq!(inp_only.verified_count, 1);

        // Restore output, resize input -> SizeMismatch, OutputsOnly still passes
        fs::write(&out_file, b"# Report\n").unwrap();
        fs::write(&inp, b"x,y\n1,2,3\n").unwrap();
        let size_bad = verify_manifest(&manifest_path, &VerifyOptions::default()).unwrap();
        assert_eq!(size_bad.artifacts[0].status, VerifyStatus::SizeMismatch);

        // Remove input -> Missing, OutputsOnly passes
        fs::remove_file(&inp).unwrap();
        let miss = verify_manifest(&manifest_path, &VerifyOptions::default()).unwrap();
        assert_eq!(miss.artifacts[0].status, VerifyStatus::Missing);
        let out_only = verify_manifest(
            &manifest_path,
            &VerifyOptions {
                base_dir: None,
                scope: VerifyScope::OutputsOnly,
            },
        )
        .unwrap();
        assert!(out_only.all_verified);

        // Standalone manifest rejects --outputs-only and malformed sha256
        fs::write(&inp, b"x,y\n1,2\n").unwrap();
        let standalone_path = dir.join("standalone.json");
        write_manifest(&standalone_path, &prov).unwrap();
        assert!(verify_manifest(
            &standalone_path,
            &VerifyOptions {
                base_dir: None,
                scope: VerifyScope::OutputsOnly,
            },
        )
        .is_err());

        let bad_hex_path = dir.join("bad_hex.json");
        fs::write(
            &bad_hex_path,
            r#"{"run_id":"r","timestamp_utc":"t","tool_name":"d","tool_version":"0.3","command":"c","inputs":[{"role":"input","path":"a","format":"csv","size_bytes":1,"sha256":"NOT_HEX"}]}"#,
        )
        .unwrap();
        assert!(verify_manifest(&bad_hex_path, &VerifyOptions::default()).is_err());

        // Schema strictness: unknown fields on Provenance/manifest & empty inputs/outputs rejected
        let valid_sha = "a".repeat(64);
        assert!(serde_json::from_str::<Provenance>(
            r#"{"run_id":"r","timestamp_utc":"t","tool_name":"d","tool_version":"0.3","command":"c","inputs":[],"extra":1}"#
        )
        .is_err());
        for bad_manifest in [
            format!(
                r#"{{"run_id":"r","timestamp_utc":"t","tool_name":"d","tool_version":"0.3","command":"c","inputs":[],"outputs":[{{"role":"o","path":"a","format":"md","size_bytes":1,"sha256":"{valid_sha}"}}]}}"#
            ),
            format!(
                r#"{{"run_id":"r","timestamp_utc":"t","tool_name":"d","tool_version":"0.3","command":"c","inputs":[{{"role":"i","path":"a","format":"csv","size_bytes":1,"sha256":"{valid_sha}"}}],"outputs":[]}}"#
            ),
            format!(
                r#"{{"run_id":" ","timestamp_utc":"t","tool_name":"d","tool_version":"0.3","command":"c","inputs":[{{"role":"i","path":"a","format":"csv","size_bytes":1,"sha256":"{valid_sha}"}}]}}"#
            ),
            format!(
                r#"{{"run_id":"r","timestamp_utc":"t","tool_name":"d","tool_version":"0.3","command":"c","extra":true,"inputs":[{{"role":"i","path":"a","format":"csv","size_bytes":1,"sha256":"{valid_sha}"}}]}}"#
            ),
        ] {
            let p = dir.join("strict_bad.json");
            fs::write(&p, bad_manifest).unwrap();
            assert!(verify_manifest(&p, &VerifyOptions::default()).is_err());
        }

        // Copied-dossier isolation: dossier_a intact, dossier_b tampered/deleted -> MUST NOT leak to dossier_a
        let dossier_a = dir.join("dossier_a");
        let dossier_b = dir.join("dossier_b");
        fs::create_dir_all(&dossier_a).unwrap();
        fs::create_dir_all(&dossier_b).unwrap();
        let rep_a = dossier_a.join("report.html");
        fs::write(&rep_a, b"<html>clean</html>").unwrap();
        let out_a = file_provenance("report_html", &rep_a).unwrap();
        let man_a = serde_json::json!({
            "run_id": prov.run_id,
            "timestamp_utc": prov.timestamp_utc,
            "tool_name": prov.tool_name,
            "tool_version": prov.tool_version,
            "command": "evidence",
            "inputs": prov.inputs,
            "outputs": [out_a],
        });
        let man_bytes = serde_json::to_vec_pretty(&man_a).unwrap();
        fs::write(dossier_a.join("manifest.json"), &man_bytes).unwrap();
        fs::write(dossier_b.join("manifest.json"), &man_bytes).unwrap();
        fs::write(dossier_b.join("report.html"), b"<html>TAMPER</html>").unwrap();

        let copied_tamper = verify_manifest(
            &dossier_b.join("manifest.json"),
            &VerifyOptions {
                base_dir: None,
                scope: VerifyScope::OutputsOnly,
            },
        )
        .unwrap();
        assert!(!copied_tamper.all_verified);
        assert_eq!(
            copied_tamper.artifacts[0].status,
            VerifyStatus::SizeMismatch
        );

        fs::remove_file(dossier_b.join("report.html")).unwrap();
        let copied_del = verify_manifest(
            &dossier_b.join("manifest.json"),
            &VerifyOptions {
                base_dir: None,
                scope: VerifyScope::OutputsOnly,
            },
        )
        .unwrap();
        assert!(!copied_del.all_verified);
        assert_eq!(copied_del.artifacts[0].status, VerifyStatus::Missing);

        // Relocated workspace with relative inputs + outputs
        let ws_reloc = dir.join("relocated_ws");
        fs::create_dir_all(ws_reloc.join("data")).unwrap();
        fs::create_dir_all(ws_reloc.join("pack")).unwrap();
        fs::write(ws_reloc.join("data/in.csv"), b"k\n1\n").unwrap();
        fs::write(ws_reloc.join("pack/report.md"), b"ok\n").unwrap();
        let in_sha = sha256_bytes(b"k\n1\n");
        let out_sha = sha256_bytes(b"ok\n");
        let rel_man = serde_json::json!({
            "run_id": "r1",
            "timestamp_utc": "2026-01-01T00:00:00Z",
            "tool_name": "dataslice",
            "tool_version": "0.3.0",
            "command": "evidence",
            "inputs": [{"role":"input","path":"data/in.csv","format":"csv","size_bytes":4,"sha256":in_sha}],
            "outputs": [{"role":"report_md","path":"old_pack/report.md","format":"md","size_bytes":3,"sha256":out_sha}]
        });
        let rel_man_path = ws_reloc.join("pack/manifest.json");
        fs::write(&rel_man_path, serde_json::to_vec_pretty(&rel_man).unwrap()).unwrap();
        let rel_all = verify_manifest(
            &rel_man_path,
            &VerifyOptions {
                base_dir: Some(ws_reloc.clone()),
                scope: VerifyScope::All,
            },
        )
        .unwrap();
        assert!(rel_all.all_verified);
        assert_eq!(rel_all.verified_count, 2);

        // Non-regular targets: directory and Unix named FIFO return immediately without hanging
        assert!(verify_manifest(&dossier_a, &VerifyOptions::default()).is_err());
        #[cfg(unix)]
        {
            use std::ffi::CString;
            use std::os::unix::ffi::OsStrExt;
            let fifo_path = dir.join("trap.fifo");
            let c_fifo = CString::new(fifo_path.as_os_str().as_bytes()).unwrap();
            assert_eq!(unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) }, 0);
            assert!(verify_manifest(&fifo_path, &VerifyOptions::default()).is_err());

            let fifo_man = serde_json::json!({
                "run_id": "r1",
                "timestamp_utc": "2026-01-01T00:00:00Z",
                "tool_name": "dataslice",
                "tool_version": "0.3.0",
                "command": "profile",
                "inputs": [{"role":"input","path":fifo_path.display().to_string(),"format":"csv","size_bytes":1,"sha256":valid_sha}]
            });
            let fifo_man_path = dir.join("fifo_man.json");
            fs::write(
                &fifo_man_path,
                serde_json::to_vec_pretty(&fifo_man).unwrap(),
            )
            .unwrap();
            let fifo_rep = verify_manifest(&fifo_man_path, &VerifyOptions::default()).unwrap();
            assert!(!fifo_rep.all_verified);
            assert_eq!(fifo_rep.artifacts[0].status, VerifyStatus::Error);
        }

        let _ = fs::remove_dir_all(&dir);
    }
}
