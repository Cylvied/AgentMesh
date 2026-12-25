use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::net::{UnixListener as StdUnixListener, UnixStream as StdUnixStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::watch;
use uuid::Uuid;

use crate::{
    classify_running_client_executable, IpcHandler, PlatformError, ProcessIdentity,
    MAX_IPC_FRAME_BYTES,
};

pub fn ensure_private_dir(path: &Path) -> Result<(), PlatformError> {
    if let Ok(meta) = fs::symlink_metadata(path) {
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err(PlatformError::InsecurePermissions(
                "path is symlink or not a directory".into(),
            ));
        }
        let uid = unsafe { libc::geteuid() };
        if meta.uid() != uid || (meta.mode() & 0o077) != 0 {
            return Err(PlatformError::InsecurePermissions(
                "directory permissions too broad or wrong owner".into(),
            ));
        }
        return Ok(());
    }
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    let meta = fs::symlink_metadata(path)?;
    let uid = unsafe { libc::geteuid() };
    if meta.file_type().is_symlink() || !meta.is_dir() || meta.uid() != uid || (meta.mode() & 0o077) != 0 {
        return Err(PlatformError::InsecurePermissions(
            "failed to verify private directory permissions".into(),
        ));
    }
    Ok(())
}

/// Fail-Closed check for owner-private regular files (e.g. `config.json`).
pub fn verify_private_file(path: &Path) -> Result<(), PlatformError> {
    if let Some(parent) = path.parent() {
        let pmeta = fs::symlink_metadata(parent)?;
        let uid = unsafe { libc::geteuid() };
        if pmeta.file_type().is_symlink() || !pmeta.is_dir() || pmeta.uid() != uid || (pmeta.mode() & 0o077) != 0 {
            return Err(PlatformError::InsecurePermissions(
                "parent directory must be non-symlink 0700 owned by current user".into(),
            ));
        }
    }
    let meta = fs::symlink_metadata(path)?;
    let uid = unsafe { libc::geteuid() };
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(PlatformError::InsecurePermissions(
            "file must be a regular non-symlink file".into(),
        ));
    }
    if meta.uid() != uid || (meta.mode() & 0o077) != 0 {
        return Err(PlatformError::InsecurePermissions(
            "file permissions must be 0600 owned by current user".into(),
        ));
    }
    Ok(())
}

pub fn write_private_atomic(path: &Path, bytes: &[u8]) -> Result<(), PlatformError> {
    let parent = path
        .parent()
        .ok_or_else(|| PlatformError::InvalidPath("missing parent dir".into()))?;
    ensure_private_dir(parent)?;
    let tmp = parent.join(format!(".tmp.{}", Uuid::new_v4().simple()));
    let mut f = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&tmp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    drop(f);
    fs::rename(&tmp, path)?;
    Ok(())
}

/// Atomically writes a static, non-secret client plugin file (`0600`) inside a third-party client
/// directory (e.g. `~/.config/opencode/plugin/`, `~/.claude/plugins/`, `~/.gemini/config/sidecars/`)
/// whose parent may legitimately have `0755` permissions. Still verifies parent is a non-symlink
/// directory owned by the current user, and NEVER relaxes `ensure_private_dir` for `~/.agent-mesh/`.
pub fn write_client_plugin_file_atomic(path: &Path, bytes: &[u8]) -> Result<(), PlatformError> {
    let parent = path
        .parent()
        .ok_or_else(|| PlatformError::InvalidPath("missing parent dir".into()))?;
    if !parent.exists() {
        fs::create_dir_all(parent)?;
    }
    let meta = fs::symlink_metadata(parent)?;
    let uid = unsafe { libc::geteuid() };
    if meta.file_type().is_symlink()
        || !meta.is_dir()
        || meta.uid() != uid
        || (meta.mode() & 0o022) != 0
    {
        return Err(PlatformError::InsecurePermissions(
            "client plugin parent must be a non-symlink, non-group/world-writable directory owned by current user".into(),
        ));
    }
    let tmp = parent.join(format!(".tmp.{}", Uuid::new_v4().simple()));
    let mut f = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&tmp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    drop(f);
    fs::rename(&tmp, path)?;
    Ok(())
}

/// Atomic temp-file + fsync + hard-link exclusive publication.
/// Returns `Ok(true)` if published, `Ok(false)` if `target` already exists.
pub fn publish_exclusive_hardlink(
    dir: &Path,
    target_name: &str,
    bytes: &[u8],
) -> Result<bool, PlatformError> {
    ensure_private_dir(dir)?;
    let tmp = dir.join(format!(".hl.{}.tmp", Uuid::new_v4().simple()));
    let target = dir.join(target_name);
    let mut f = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&tmp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    drop(f);
    let res = match fs::hard_link(&tmp, &target) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Ok(false),
        Err(e) => Err(PlatformError::Io(e)),
    };
    let _ = fs::remove_file(&tmp);
    res
}

/// Exclusive user-level single-instance lock backed by `flock` on an open file descriptor.
pub struct InstanceLock {
    _file: File,
}

impl InstanceLock {
    pub fn acquire(data_dir: &Path) -> Result<Self, PlatformError> {
        ensure_private_dir(data_dir)?;
        let lock_path = data_dir.join("daemon.lock");
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&lock_path)?;
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc != 0 {
            return Err(PlatformError::AlreadyRunning);
        }
        Ok(Self { _file: file })
    }
}

/// Verifies a configured start folder exists, is a directory, and does not escape via symlinks.
pub fn verify_allowed_folder(raw_path: &str) -> Result<PathBuf, PlatformError> {
    let p = Path::new(raw_path);
    if !p.is_absolute() {
        return Err(PlatformError::InvalidPath(
            "allowed folder path must be absolute".into(),
        ));
    }
    let meta = fs::symlink_metadata(p)?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(PlatformError::InvalidPath(
            "target folder is symlink or not a directory".into(),
        ));
    }
    let canonical = fs::canonicalize(p)?;
    if canonical != p {
        return Err(PlatformError::InvalidPath(
            "folder path contains symlink component".into(),
        ));
    }
    Ok(canonical)
}

/// Resolves a local directory into a canonical non-symlink path string accepted by `verify_allowed_folder`.
pub fn resolve_local_dir_for_config(path: &Path) -> Result<String, PlatformError> {
    let canon = fs::canonicalize(path)?;
    let s = canon
        .to_str()
        .ok_or_else(|| PlatformError::InvalidPath("non-utf8 path".into()))?
        .to_owned();
    verify_allowed_folder(&s)?;
    Ok(s)
}

#[cfg(target_os = "macos")]
fn process_birth_time_ns(pid: u32) -> Option<i64> {
    let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of::<libc::proc_bsdinfo>() as libc::c_int;
    let rc = unsafe {
        libc::proc_pidinfo(
            pid as libc::c_int,
            libc::PROC_PIDTBSDINFO,
            0,
            (&mut info as *mut libc::proc_bsdinfo).cast(),
            size,
        )
    };
    if rc <= 0 {
        return None;
    }
    let sec = info.pbi_start_tvsec as i64;
    let usec = info.pbi_start_tvusec as i64;
    Some(sec.saturating_mul(1_000_000_000).saturating_add(usec.saturating_mul(1000)))
}

#[cfg(target_os = "linux")]
fn process_birth_time_ns(pid: u32) -> Option<i64> {
    if let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) {
        if let Some((_, rest)) = stat.rsplit_once(')') {
            if let Some(ticks) = rest
                .split_whitespace()
                .nth(19)
                .and_then(|s| s.parse::<i64>().ok())
            {
                return Some(ticks);
            }
        }
    }
    let rc = unsafe { libc::kill(pid as libc::pid_t, 0) };
    if rc == 0 {
        Some(0)
    } else {
        None
    }
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn process_birth_time_ns(pid: u32) -> Option<i64> {
    let rc = unsafe { libc::kill(pid as libc::pid_t, 0) };
    if rc == 0 {
        Some(0)
    } else {
        None
    }
}

pub fn current_process_identity() -> ProcessIdentity {
    let pid = std::process::id();
    let birth_ts_ns = process_birth_time_ns(pid).unwrap_or(0);
    ProcessIdentity { pid, birth_ts_ns }
}

pub fn process_identity_for_pid(pid: u32) -> Option<ProcessIdentity> {
    if pid == 0 {
        return None;
    }
    process_birth_time_ns(pid).map(|birth_ts_ns| ProcessIdentity { pid, birth_ts_ns })
}

pub fn is_process_alive(identity: &ProcessIdentity) -> bool {
    if identity.pid == 0 {
        return false;
    }
    match process_birth_time_ns(identity.pid) {
        Some(actual_birth) => actual_birth == identity.birth_ts_ns,
        None => false,
    }
}

pub struct ChildProcessGuard;

impl ChildProcessGuard {
    pub fn new() -> Result<Self, PlatformError> {
        Ok(Self)
    }

    pub fn attach_pid(&self, _pid: u32) -> Result<(), PlatformError> {
        Ok(())
    }
}

pub fn ipc_socket_path(data_dir: &Path, channel: &str) -> PathBuf {
    data_dir.join("run").join(format!("{channel}.sock"))
}

#[cfg(target_os = "linux")]
fn check_peer_euid(fd: libc::c_int) -> Result<(), PlatformError> {
    let mut cred: libc::ucred = unsafe { std::mem::zeroed() };
    let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
    let rc = unsafe {
        libc::getsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&mut cred as *mut libc::ucred).cast(),
            &mut len,
        )
    };
    if rc != 0 {
        return Err(PlatformError::IpcAuthFailed(
            "getsockopt(SO_PEERCRED) failed".into(),
        ));
    }
    let expected = unsafe { libc::geteuid() };
    if cred.uid != expected {
        return Err(PlatformError::IpcAuthFailed(
            "peer uid does not match current user".into(),
        ));
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn check_peer_euid(fd: libc::c_int) -> Result<(), PlatformError> {
    let mut euid: libc::uid_t = 0;
    let mut egid: libc::gid_t = 0;
    let rc = unsafe { libc::getpeereid(fd, &mut euid, &mut egid) };
    if rc != 0 {
        return Err(PlatformError::IpcAuthFailed("getpeereid failed".into()));
    }
    let expected = unsafe { libc::geteuid() };
    if euid != expected {
        return Err(PlatformError::IpcAuthFailed(
            "peer euid does not match current user".into(),
        ));
    }
    Ok(())
}

/// Local Unix socket IPC server enforcing 0700/0600 + bidirectional `getpeereid`.
pub struct LocalIpcServer {
    sock_path: PathBuf,
    stop_tx: watch::Sender<bool>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl LocalIpcServer {
    pub fn start(
        data_dir: &Path,
        channel: &str,
        handler: IpcHandler,
    ) -> Result<Self, PlatformError> {
        ensure_private_dir(data_dir)?;
        let run_dir = data_dir.join("run");
        ensure_private_dir(&run_dir)?;
        let sock_path = ipc_socket_path(data_dir, channel);
        if sock_path.exists() {
            let _ = fs::remove_file(&sock_path);
        }
        let std_listener = StdUnixListener::bind(&sock_path)?;
        fs::set_permissions(&sock_path, fs::Permissions::from_mode(0o600))?;
        std_listener.set_nonblocking(true)?;
        let listener = UnixListener::from_std(std_listener)?;

        let (stop_tx, mut stop_rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            loop {
                let accepted = tokio::select! {
                    _ = stop_rx.changed() => break,
                    res = listener.accept() => res,
                };
                let Ok((stream, _)) = accepted else {
                    break;
                };
                if check_peer_euid(stream.as_raw_fd()).is_err() {
                    continue;
                }
                let h = Arc::clone(&handler);
                tokio::spawn(async move {
                    let _ = serve_unix_conn(stream, h).await;
                });
            }
        });

        Ok(Self {
            sock_path,
            stop_tx,
            task: Some(task),
        })
    }

    pub fn stop(&mut self) {
        let _ = self.stop_tx.send(true);
        if let Some(t) = self.task.take() {
            t.abort();
        }
        let _ = fs::remove_file(&self.sock_path);
    }
}

impl Drop for LocalIpcServer {
    fn drop(&mut self) {
        self.stop();
    }
}

async fn serve_unix_conn(mut stream: UnixStream, handler: IpcHandler) -> Result<(), PlatformError> {
    let mut len_buf = [0u8; 4];
    tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut len_buf))
        .await
        .map_err(|_| PlatformError::IpcTimeout)??;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > MAX_IPC_FRAME_BYTES {
        return Err(PlatformError::IpcFrameTooLarge(len));
    }
    let mut body = vec![0u8; len];
    tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut body))
        .await
        .map_err(|_| PlatformError::IpcTimeout)??;
    let req: serde_json::Value =
        serde_json::from_slice(&body).map_err(|e| PlatformError::IpcProtocol(e.to_string()))?;

    let resp = (handler)(req).await;
    let resp_bytes =
        serde_json::to_vec(&resp).map_err(|e| PlatformError::IpcProtocol(e.to_string()))?;
    if resp_bytes.len() > MAX_IPC_FRAME_BYTES {
        return Err(PlatformError::IpcFrameTooLarge(resp_bytes.len()));
    }
    let out_len = (resp_bytes.len() as u32).to_be_bytes();
    tokio::time::timeout(Duration::from_secs(5), async {
        stream.write_all(&out_len).await?;
        stream.write_all(&resp_bytes).await?;
        stream.flush().await
    })
    .await
    .map_err(|_| PlatformError::IpcTimeout)??;
    Ok(())
}

fn verify_socket_before_connect(sock_path: &Path) -> Result<(), PlatformError> {
    let parent = sock_path
        .parent()
        .ok_or_else(|| PlatformError::InvalidPath("missing socket parent".into()))?;
    // Client-side connect MUST NOT create `data_dir/run` (creating nested dirs via `create_dir_all`
    // before daemon init would leave parent `data_dir` with default umask 0755). Verify existing dir only.
    let pmeta = fs::symlink_metadata(parent)?;
    let uid = unsafe { libc::geteuid() };
    if pmeta.file_type().is_symlink()
        || !pmeta.is_dir()
        || pmeta.uid() != uid
        || (pmeta.mode() & 0o077) != 0
    {
        return Err(PlatformError::InsecurePermissions(
            "daemon socket parent directory permissions or owner invalid".into(),
        ));
    }
    let meta = fs::symlink_metadata(sock_path)?;
    if meta.file_type().is_symlink() || meta.uid() != uid || (meta.mode() & 0o077) != 0 {
        return Err(PlatformError::InsecurePermissions(
            "daemon socket permissions or owner invalid".into(),
        ));
    }
    Ok(())
}

/// Pure-synchronous IPC request (zero Tokio!) with client-side `getpeereid` server verification.
pub fn local_ipc_request_sync(
    data_dir: &Path,
    channel: &str,
    request: &serde_json::Value,
    timeout: Duration,
) -> Result<serde_json::Value, PlatformError> {
    let sock_path = ipc_socket_path(data_dir, channel);
    verify_socket_before_connect(&sock_path)?;
    let mut stream = StdUnixStream::connect(&sock_path)?;
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    check_peer_euid(stream.as_raw_fd())?;

    let payload =
        serde_json::to_vec(request).map_err(|e| PlatformError::IpcProtocol(e.to_string()))?;
    if payload.len() > MAX_IPC_FRAME_BYTES {
        return Err(PlatformError::IpcFrameTooLarge(payload.len()));
    }
    stream.write_all(&(payload.len() as u32).to_be_bytes())?;
    stream.write_all(&payload)?;
    stream.flush()?;

    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf)?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > MAX_IPC_FRAME_BYTES {
        return Err(PlatformError::IpcFrameTooLarge(len));
    }
    let mut resp_buf = vec![0u8; len];
    stream.read_exact(&mut resp_buf)?;
    serde_json::from_slice(&resp_buf).map_err(|e| PlatformError::IpcProtocol(e.to_string()))
}

pub async fn local_ipc_request_async(
    data_dir: &Path,
    channel: &str,
    request: &serde_json::Value,
    timeout: Duration,
) -> Result<serde_json::Value, PlatformError> {
    let sock_path = ipc_socket_path(data_dir, channel);
    verify_socket_before_connect(&sock_path)?;
    let mut stream = tokio::time::timeout(timeout, UnixStream::connect(&sock_path))
        .await
        .map_err(|_| PlatformError::IpcTimeout)??;
    check_peer_euid(stream.as_raw_fd())?;

    let payload =
        serde_json::to_vec(request).map_err(|e| PlatformError::IpcProtocol(e.to_string()))?;
    if payload.len() > MAX_IPC_FRAME_BYTES {
        return Err(PlatformError::IpcFrameTooLarge(payload.len()));
    }
    tokio::time::timeout(timeout, async {
        stream.write_all(&(payload.len() as u32).to_be_bytes()).await?;
        stream.write_all(&payload).await?;
        stream.flush().await?;
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).await?;
        let len = u32::from_be_bytes(len_buf) as usize;
        if len == 0 || len > MAX_IPC_FRAME_BYTES {
            return Err(PlatformError::IpcFrameTooLarge(len));
        }
        let mut resp_buf = vec![0u8; len];
        stream.read_exact(&mut resp_buf).await?;
        serde_json::from_slice(&resp_buf).map_err(|e| PlatformError::IpcProtocol(e.to_string()))
    })
    .await
    .map_err(|_| PlatformError::IpcTimeout)?
}

pub fn user_home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

pub fn default_antigravity_agentapi_wrapper_path() -> Option<PathBuf> {
    user_home_dir().map(|h| h.join(".gemini").join("antigravity").join("bin").join("agentapi"))
}

pub fn default_antigravity_language_server_candidates() -> Vec<PathBuf> {
    #[cfg(target_os = "macos")]
    {
        vec![
            PathBuf::from("/Applications/Antigravity.app/Contents/Resources/bin/language_server"),
            PathBuf::from("/Applications/Antigravity.app/Contents/Resources/app/extensions/antigravity/bin/language_server_macos_arm"),
            PathBuf::from("/Applications/Antigravity.app/Contents/Resources/app/extensions/antigravity/bin/language_server_macos_x64"),
            PathBuf::from("/Applications/Antigravity.app/Contents/Resources/app/extensions/antigravity/bin/language_server"),
        ]
    }
    #[cfg(not(target_os = "macos"))]
    {
        vec![
            PathBuf::from("/usr/share/antigravity/resources/bin/language_server"),
            PathBuf::from("/usr/share/antigravity/resources/app/extensions/antigravity/bin/language_server_linux_x64"),
            PathBuf::from("/usr/share/antigravity/resources/app/extensions/antigravity/bin/language_server"),
        ]
    }
}

fn find_in_path(exe_name: &str) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(exe_name);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

pub fn discover_codex_binary() -> Option<PathBuf> {
    if let Some(override_bin) = std::env::var_os("AGENT_MESH_CODEX_BIN") {
        let p = PathBuf::from(override_bin);
        if p.is_file() {
            return Some(p);
        }
    }
    #[cfg(target_os = "macos")]
    {
        for candidate in [
            "/Applications/ChatGPT.app/Contents/Resources/codex-cli/CodexCLI.app/Contents/MacOS/codex",
            "/Applications/Codex.app/Contents/Resources/codex",
            "/Applications/ChatGPT.app/Contents/Resources/codex",
        ] {
            let p = PathBuf::from(candidate);
            if p.is_file() {
                return Some(p);
            }
        }
    }
    find_in_path("codex")
}

pub fn discover_codex_desktop_log_dirs() -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    if let Some(home) = user_home_dir() {
        #[cfg(target_os = "macos")]
        {
            // Real macOS Codex Desktop log root (`~/Library/Logs/com.openai.codex`).
            dirs.push(home.join("Library").join("Logs").join("com.openai.codex"));
            dirs.push(home.join("Library").join("Logs").join("Codex"));
            dirs.push(
                home.join("Library")
                    .join("Application Support")
                    .join("Codex")
                    .join("logs"),
            );
        }
        dirs.push(home.join(".codex").join("log"));
        dirs.push(home.join(".codex").join("logs"));
    }
    dirs
}

pub fn discover_claude_binary() -> Option<PathBuf> {
    if let Some(ov) = std::env::var_os("AGENT_MESH_CLAUDE_BIN") {
        let p = PathBuf::from(ov);
        if p.is_file() {
            return Some(p);
        }
    }
    if let Some(found) = find_in_path("claude") {
        return Some(found);
    }
    if let Some(home) = user_home_dir() {
        for cand in [
            home.join(".local").join("bin").join("claude"),
            home.join(".claude").join("local").join("claude"),
        ] {
            if cand.is_file() {
                return Some(cand);
            }
        }
    }
    None
}

pub fn discover_dsh_binary() -> Option<PathBuf> {
    if let Some(ov) = std::env::var_os("AGENT_MESH_DSH_BIN") {
        let p = PathBuf::from(ov);
        if p.is_file() {
            return Some(p);
        }
    }
    #[cfg(target_os = "macos")]
    {
        for cand in [
            "/Applications/DeepSeek Harness.app/Contents/Resources/runtime/bin/dsh",
            "/Applications/DeepSeek Harness.app/Contents/Resources/app.asar.unpacked/dsh/bin/dsh",
        ] {
            let p = PathBuf::from(cand);
            if p.is_file() {
                return Some(p);
            }
        }
    }
    if let Some(found) = find_in_path("dsh") {
        return Some(found);
    }
    if let Some(home) = user_home_dir() {
        let cand = home.join(".local").join("bin").join("dsh");
        if cand.is_file() {
            return Some(cand);
        }
    }
    None
}

pub fn discover_opencode_binary() -> Option<PathBuf> {
    if let Some(ov) = std::env::var_os("AGENT_MESH_OPENCODE_BIN") {
        let p = PathBuf::from(ov);
        if p.is_file() {
            return Some(p);
        }
    }
    if let Some(found) = find_in_path("opencode") {
        return Some(found);
    }
    if let Some(home) = user_home_dir() {
        for cand in [
            home.join(".opencode").join("bin").join("opencode"),
            home.join(".local").join("bin").join("opencode"),
        ] {
            if cand.is_file() {
                return Some(cand);
            }
        }
    }
    None
}

pub fn current_parent_pid() -> Option<u32> {
    let ppid = unsafe { libc::getppid() };
    u32::try_from(ppid).ok().filter(|&p| p > 0)
}

pub fn open_uri_os(uri: &str) -> Result<(), PlatformError> {
    #[cfg(target_os = "macos")]
    {
        std::process::Command::new("/usr/bin/open")
            .arg(uri)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()?;
        Ok(())
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = uri;
        Err(PlatformError::Io(io::Error::new(
            io::ErrorKind::Unsupported,
            "URI launcher unsupported on headless unix",
        )))
    }
}

pub fn open_path_in_file_manager(path: &Path) -> Result<(), PlatformError> {
    if !path.is_dir() {
        return Err(PlatformError::InvalidPath(
            "file manager target must be an existing directory".into(),
        ));
    }
    #[cfg(target_os = "macos")]
    {
        std::process::Command::new("/usr/bin/open")
            .arg(path)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()?;
        Ok(())
    }
    #[cfg(not(target_os = "macos"))]
    {
        std::process::Command::new("xdg-open")
            .arg(path)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()?;
        Ok(())
    }
}

pub fn detect_running_client_processes() -> Vec<mesh_protocol::ClientKind> {
    let mut found = std::collections::BTreeSet::new();
    let Ok(out) = std::process::Command::new("ps")
        .args(["-axo", "comm="])
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output()
    else {
        return Vec::new();
    };
    if !out.status.success() {
        return Vec::new();
    }
    for line in String::from_utf8_lossy(&out.stdout).lines() {
        if let Some(client) = classify_running_client_executable(line) {
            found.insert(client);
        }
    }
    found.into_iter().collect()
}

pub fn copy_text_to_clipboard(text: &str) -> Result<(), PlatformError> {
    #[cfg(target_os = "macos")]
    {
        let mut child = std::process::Command::new("/usr/bin/pbcopy")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()?;
        if let Some(mut stdin) = child.stdin.take() {
            stdin.write_all(text.as_bytes())?;
        }
        let _ = child.wait()?;
        Ok(())
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = text;
        Err(PlatformError::Io(io::Error::new(
            io::ErrorKind::Unsupported,
            "clipboard unsupported on headless unix",
        )))
    }
}

#[cfg(test)]
mod unix_tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn fail_closed_rejects_world_or_group_readable_config_and_symlink_folder() {
        let td = tempfile::tempdir().unwrap();
        let priv_dir = td.path().join("mesh");
        ensure_private_dir(&priv_dir).unwrap();

        let cfg_path = priv_dir.join("config.json");
        write_private_atomic(&cfg_path, b"{}").unwrap();
        assert!(verify_private_file(&cfg_path).is_ok());

        // Broaden permissions to 0644 -> MUST fail closed!
        fs::set_permissions(&cfg_path, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(matches!(
            verify_private_file(&cfg_path),
            Err(PlatformError::InsecurePermissions(_))
        ));

        // Symlink folder escape -> MUST be rejected by verify_allowed_folder!
        let real_dir = td.path().join("real");
        fs::create_dir_all(&real_dir).unwrap();
        let link_dir = td.path().join("link");
        symlink(&real_dir, &link_dir).unwrap();
        assert!(matches!(
            verify_allowed_folder(link_dir.to_str().unwrap()),
            Err(PlatformError::InvalidPath(_))
        ));
    }

    #[test]
    fn client_socket_check_never_creates_dirs_and_rejects_broad_or_symlink_parent() {
        let td = tempfile::tempdir().unwrap();
        let missing_data = td.path().join("nonexistent-mesh");
        let sock = ipc_socket_path(&missing_data, "sidecar");
        assert!(verify_socket_before_connect(&sock).is_err());
        // Client check MUST NOT create `~/.agent-mesh` or `run/`!
        assert!(!missing_data.exists());

        // Broad 0755 parent -> rejected!
        let broad_run = td.path().join("broad").join("run");
        fs::create_dir_all(&broad_run).unwrap();
        fs::set_permissions(&broad_run, fs::Permissions::from_mode(0o755)).unwrap();
        let broad_sock = broad_run.join("sidecar.sock");
        fs::write(&broad_sock, b"").unwrap();
        assert!(matches!(
            verify_socket_before_connect(&broad_sock),
            Err(PlatformError::InsecurePermissions(_))
        ));

        // Symlinked parent -> rejected!
        let priv_real = td.path().join("priv-real");
        ensure_private_dir(&priv_real).unwrap();
        let link_parent = td.path().join("link-run");
        symlink(&priv_real, &link_parent).unwrap();
        assert!(matches!(
            verify_socket_before_connect(&link_parent.join("sidecar.sock")),
            Err(PlatformError::InsecurePermissions(_))
        ));
    }

    #[test]
    fn client_plugin_atomic_write_accepts_0755_owned_dir_and_rejects_symlink() {
        let td = tempfile::tempdir().unwrap();
        let third_party = td.path().join("opencode-plugin");
        fs::create_dir_all(&third_party).unwrap();
        fs::set_permissions(&third_party, fs::Permissions::from_mode(0o755)).unwrap();

        let target = third_party.join("agent-mesh.js");
        write_client_plugin_file_atomic(&target, b"export default {};").unwrap();
        let meta = fs::symlink_metadata(&target).unwrap();
        assert_eq!(meta.mode() & 0o777, 0o600);

        let link_dir = td.path().join("link-plugin-dir");
        symlink(&third_party, &link_dir).unwrap();
        assert!(matches!(
            write_client_plugin_file_atomic(&link_dir.join("agent-mesh.js"), b"x"),
            Err(PlatformError::InsecurePermissions(_))
        ));

        // Group/world-writable parent (0777) MUST be rejected!
        let writable_dir = td.path().join("writable-plugin-dir");
        fs::create_dir_all(&writable_dir).unwrap();
        fs::set_permissions(&writable_dir, fs::Permissions::from_mode(0o777)).unwrap();
        assert!(matches!(
            write_client_plugin_file_atomic(&writable_dir.join("agent-mesh.js"), b"x"),
            Err(PlatformError::InsecurePermissions(_))
        ));
    }
}
