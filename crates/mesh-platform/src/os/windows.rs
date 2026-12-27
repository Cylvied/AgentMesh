use std::ffi::OsStr;
use std::fs::{self, OpenOptions};
use std::io::{self, Read, Write};
use std::os::windows::ffi::OsStrExt;
use std::os::windows::fs::MetadataExt;
use std::os::windows::io::AsRawHandle;
use std::path::{Component, Path, PathBuf};
use std::ptr;
use std::sync::Arc;
use std::time::Duration;

use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::windows::named_pipe::{ClientOptions, NamedPipeServer, ServerOptions};
use tokio::sync::watch;
use uuid::Uuid;
use windows_sys::Win32::Foundation::{
    CloseHandle, GetLastError, GlobalFree, LocalFree, ERROR_ALREADY_EXISTS,
    ERROR_INSUFFICIENT_BUFFER, ERROR_SUCCESS, FILETIME, HANDLE, INVALID_HANDLE_VALUE,
};
use windows_sys::Win32::Security::Authorization::{
    ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
    GetNamedSecurityInfoW, GetSecurityInfo, SDDL_REVISION_1, SE_FILE_OBJECT, SE_KERNEL_OBJECT,
};
use windows_sys::Win32::Security::{
    EqualSid, GetTokenInformation, TokenOwner, TokenUser, OWNER_SECURITY_INFORMATION,
    PSECURITY_DESCRIPTOR, PSID, SECURITY_ATTRIBUTES, TOKEN_OWNER, TOKEN_QUERY, TOKEN_USER,
};
use windows_sys::Win32::Storage::FileSystem::{
    GetFileAttributesW, FILE_ATTRIBUTE_REPARSE_POINT, INVALID_FILE_ATTRIBUTES,
};
use windows_sys::Win32::Storage::Packaging::Appx::{
    GetPackagePathByFullName, GetPackagesByPackageFamily,
};
use windows_sys::Win32::System::DataExchange::{
    CloseClipboard, EmptyClipboard, OpenClipboard, SetClipboardData,
};
use windows_sys::Win32::System::Diagnostics::ToolHelp::{
    CreateToolhelp32Snapshot, Process32FirstW, Process32NextW, PROCESSENTRY32W, TH32CS_SNAPPROCESS,
};
use windows_sys::Win32::System::IO::CancelIoEx;
use windows_sys::Win32::System::JobObjects::{
    AssignProcessToJobObject, CreateJobObjectW, JobObjectExtendedLimitInformation,
    SetInformationJobObject, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
    JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
};
use windows_sys::Win32::System::Memory::{GlobalAlloc, GlobalLock, GlobalUnlock, GMEM_MOVEABLE};
use windows_sys::Win32::System::Ole::CF_UNICODETEXT;
use windows_sys::Win32::System::Threading::{
    CreateMutexW, GetCurrentProcess, GetProcessTimes, OpenProcess, OpenProcessToken,
    QueryFullProcessImageNameW, PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_SET_QUOTA,
    PROCESS_TERMINATE,
};
use windows_sys::Win32::UI::Shell::ShellExecuteW;
use windows_sys::Win32::UI::WindowsAndMessaging::SW_SHOWNORMAL;

use crate::{
    classify_running_client_executable, IpcHandler, PlatformError, ProcessIdentity,
    MAX_IPC_FRAME_BYTES,
};

pub(super) fn to_wide(s: &OsStr) -> Vec<u16> {
    s.encode_wide().chain(std::iter::once(0)).collect()
}

fn query_token_info_buf(
    token: HANDLE,
    class: windows_sys::Win32::Security::TOKEN_INFORMATION_CLASS,
) -> Result<Vec<u8>, PlatformError> {
    let mut len: u32 = 0;
    unsafe {
        GetTokenInformation(token, class, ptr::null_mut(), 0, &mut len);
    }
    if len == 0 {
        return Err(PlatformError::InsecurePermissions(
            "GetTokenInformation length query failed".into(),
        ));
    }
    let mut buf = vec![0u8; len as usize];
    let ok = unsafe { GetTokenInformation(token, class, buf.as_mut_ptr().cast(), len, &mut len) };
    if ok == 0 {
        return Err(PlatformError::InsecurePermissions(
            "GetTokenInformation failed".into(),
        ));
    }
    Ok(buf)
}

fn current_token_sids() -> Result<(Vec<u8>, Vec<u8>, String), PlatformError> {
    let mut token: HANDLE = ptr::null_mut();
    let ok = unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) };
    if ok == 0 {
        return Err(PlatformError::InsecurePermissions(
            "OpenProcessToken failed".into(),
        ));
    }
    let user_buf = query_token_info_buf(token, TokenUser);
    let owner_buf = query_token_info_buf(token, TokenOwner);
    unsafe { CloseHandle(token) };
    let user_buf = user_buf?;
    let owner_buf = owner_buf?;

    let tu = unsafe { &*(user_buf.as_ptr() as *const TOKEN_USER) };
    let sid = tu.User.Sid;
    let mut wide_sid: *mut u16 = ptr::null_mut();
    let ok = unsafe { ConvertSidToStringSidW(sid, &mut wide_sid) };
    if ok == 0 || wide_sid.is_null() {
        return Err(PlatformError::InsecurePermissions(
            "ConvertSidToStringSidW failed".into(),
        ));
    }
    let mut n = 0usize;
    while unsafe { *wide_sid.add(n) } != 0 {
        n += 1;
    }
    let sid_str = String::from_utf16_lossy(unsafe { std::slice::from_raw_parts(wide_sid, n) });
    unsafe { LocalFree(wide_sid.cast()) };
    Ok((user_buf, owner_buf, sid_str))
}

pub(super) fn current_user_sid_bytes() -> Result<(Vec<u8>, String), PlatformError> {
    let (user_buf, _, sid_str) = current_token_sids()?;
    Ok((user_buf, sid_str))
}

pub(super) struct OwnedSecurityDescriptor(pub(super) PSECURITY_DESCRIPTOR);

impl Drop for OwnedSecurityDescriptor {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { LocalFree(self.0.cast()) };
        }
    }
}

fn owner_only_sd() -> Result<OwnedSecurityDescriptor, PlatformError> {
    let (_, sid_str) = current_user_sid_bytes()?;
    // Protected DACL granting full access strictly to the current user SID.
    let sddl = format!("D:P(A;;GA;;;{sid_str})");
    let wide = to_wide(OsStr::new(&sddl));
    let mut sd: PSECURITY_DESCRIPTOR = ptr::null_mut();
    let ok = unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            wide.as_ptr(),
            SDDL_REVISION_1,
            &mut sd,
            ptr::null_mut(),
        )
    };
    if ok == 0 || sd.is_null() {
        return Err(PlatformError::InsecurePermissions(
            "failed to build owner-only security descriptor".into(),
        ));
    }
    Ok(OwnedSecurityDescriptor(sd))
}

/// Accepts objects owned by the current process token's `TokenUser` SID OR its default
/// `TokenOwner` SID (on non-elevated Windows accounts both equal the user SID; on elevated
/// Administrator sessions such as GitHub Actions `windows-latest`, NTFS and Named Pipes
/// assign `TokenOwner` = `BUILTIN\Administrators` to newly created objects).
fn verify_owner_sid_matches(owner_sid: PSID) -> Result<(), PlatformError> {
    let (user_buf, owner_buf, _) = current_token_sids()?;
    let tu = unsafe { &*(user_buf.as_ptr() as *const TOKEN_USER) };
    let to = unsafe { &*(owner_buf.as_ptr() as *const TOKEN_OWNER) };
    let matches_user = unsafe { EqualSid(owner_sid, tu.User.Sid) } != 0;
    let matches_owner = unsafe { EqualSid(owner_sid, to.Owner) } != 0;
    if !matches_user && !matches_owner {
        return Err(PlatformError::InsecurePermissions(
            "object owner SID does not match current user".into(),
        ));
    }
    Ok(())
}

pub(super) fn verify_path_owner(path: &Path) -> Result<(), PlatformError> {
    let wide = to_wide(path.as_os_str());
    let attrs = unsafe { GetFileAttributesW(wide.as_ptr()) };
    if attrs == INVALID_FILE_ATTRIBUTES {
        return Err(PlatformError::Io(io::Error::last_os_error()));
    }
    if (attrs & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
        return Err(PlatformError::InsecurePermissions(
            "reparse point / symlink / junction rejected".into(),
        ));
    }
    let mut owner: PSID = ptr::null_mut();
    let mut sd: PSECURITY_DESCRIPTOR = ptr::null_mut();
    let rc = unsafe {
        GetNamedSecurityInfoW(
            wide.as_ptr(),
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION,
            &mut owner,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            &mut sd,
        )
    };
    if rc != 0 {
        return Err(PlatformError::InsecurePermissions(
            "GetNamedSecurityInfoW failed".into(),
        ));
    }
    let _guard = OwnedSecurityDescriptor(sd);
    verify_owner_sid_matches(owner)
}

pub fn ensure_private_dir(path: &Path) -> Result<(), PlatformError> {
    if !path.exists() {
        fs::create_dir_all(path)?;
    }
    if !path.is_dir() {
        return Err(PlatformError::InsecurePermissions("not a directory".into()));
    }
    verify_path_owner(path)
}

pub fn verify_private_file(path: &Path) -> Result<(), PlatformError> {
    if let Some(parent) = path.parent() {
        ensure_private_dir(parent)?;
    }
    let meta = fs::symlink_metadata(path)?;
    if !meta.is_file() || (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
        return Err(PlatformError::InsecurePermissions(
            "file must be regular non-reparse file".into(),
        ));
    }
    verify_path_owner(path)
}

pub fn write_client_plugin_file_atomic(path: &Path, bytes: &[u8]) -> Result<(), PlatformError> {
    write_private_atomic(path, bytes)
}

pub fn write_private_atomic(path: &Path, bytes: &[u8]) -> Result<(), PlatformError> {
    let parent = path
        .parent()
        .ok_or_else(|| PlatformError::InvalidPath("missing parent dir".into()))?;
    ensure_private_dir(parent)?;
    let tmp = parent.join(format!(".tmp.{}", Uuid::new_v4().simple()));
    let mut f = OpenOptions::new().write(true).create_new(true).open(&tmp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    drop(f);
    // Bounded retry for transient Windows sharing violations.
    let mut last_err = None;
    for attempt in 0..5 {
        match fs::rename(&tmp, path) {
            Ok(()) => return Ok(()),
            Err(e) => {
                last_err = Some(e);
                std::thread::sleep(Duration::from_millis(10 * (attempt + 1)));
            }
        }
    }
    let _ = fs::remove_file(&tmp);
    Err(PlatformError::Io(last_err.unwrap()))
}

pub fn publish_exclusive_hardlink(
    dir: &Path,
    target_name: &str,
    bytes: &[u8],
) -> Result<bool, PlatformError> {
    ensure_private_dir(dir)?;
    let tmp = dir.join(format!(".hl.{}.tmp", Uuid::new_v4().simple()));
    let target = dir.join(target_name);
    let mut f = OpenOptions::new().write(true).create_new(true).open(&tmp)?;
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

pub struct InstanceLock {
    handle: HANDLE,
}

unsafe impl Send for InstanceLock {}
unsafe impl Sync for InstanceLock {}

impl InstanceLock {
    pub fn acquire(data_dir: &Path) -> Result<Self, PlatformError> {
        ensure_private_dir(data_dir)?;
        let (_, sid_str) = current_user_sid_bytes()?;
        let mut h = Sha256::new();
        h.update(sid_str.as_bytes());
        h.update([0]);
        h.update(data_dir.to_string_lossy().as_bytes());
        let name = format!("Local\\agentmesh-instance-{:x}", h.finalize());
        let wide = to_wide(OsStr::new(&name));
        let sd = owner_only_sd()?;
        let sa = SECURITY_ATTRIBUTES {
            nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: sd.0,
            bInheritHandle: 0,
        };
        let handle = unsafe { CreateMutexW(&sa, 1, wide.as_ptr()) };
        if handle.is_null() || handle == INVALID_HANDLE_VALUE {
            return Err(PlatformError::Io(io::Error::last_os_error()));
        }
        if unsafe { GetLastError() } == ERROR_ALREADY_EXISTS {
            unsafe { CloseHandle(handle) };
            return Err(PlatformError::AlreadyRunning);
        }
        Ok(Self { handle })
    }
}

impl Drop for InstanceLock {
    fn drop(&mut self) {
        if !self.handle.is_null() && self.handle != INVALID_HANDLE_VALUE {
            unsafe { CloseHandle(self.handle) };
        }
    }
}

/// Verifies target folder is local absolute drive path, rejecting UNC, device paths, symlinks, and junctions.
pub fn verify_allowed_folder(raw_path: &str) -> Result<PathBuf, PlatformError> {
    if raw_path.starts_with(r"\\") {
        return Err(PlatformError::InvalidPath(
            "UNC and Windows device paths are forbidden".into(),
        ));
    }
    let p = Path::new(raw_path);
    if !p.is_absolute() {
        return Err(PlatformError::InvalidPath(
            "folder path must be absolute".into(),
        ));
    }
    let mut cur = PathBuf::new();
    for comp in p.components() {
        match comp {
            Component::Prefix(_) | Component::RootDir => cur.push(comp.as_os_str()),
            Component::Normal(seg) => {
                cur.push(seg);
                let wide = to_wide(cur.as_os_str());
                let attrs = unsafe { GetFileAttributesW(wide.as_ptr()) };
                if attrs == INVALID_FILE_ATTRIBUTES {
                    return Err(PlatformError::Io(io::Error::last_os_error()));
                }
                if (attrs & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
                    return Err(PlatformError::InvalidPath(
                        "symlink or junction component rejected".into(),
                    ));
                }
            }
            Component::CurDir | Component::ParentDir => {
                return Err(PlatformError::InvalidPath(
                    "relative path segments forbidden".into(),
                ));
            }
        }
    }
    if !cur.is_dir() {
        return Err(PlatformError::InvalidPath("not a directory".into()));
    }
    Ok(cur)
}

/// Resolves a local drive directory into a normal absolute drive path (`C:\...`) accepted by
/// `verify_allowed_folder`, stripping Rust's Windows `\\?\` local-drive prefix while still
/// rejecting UNC (`\\?\UNC\...`) and symlink/junction components.
pub fn resolve_local_dir_for_config(path: &Path) -> Result<String, PlatformError> {
    let canon = fs::canonicalize(path)?;
    let raw = canon
        .to_str()
        .ok_or_else(|| PlatformError::InvalidPath("non-utf8 path".into()))?;
    let normalized = if let Some(rest) = raw.strip_prefix(r"\\?\") {
        if rest.starts_with("UNC\\") || rest.starts_with("unc\\") {
            return Err(PlatformError::InvalidPath(
                "UNC paths are forbidden".into(),
            ));
        }
        rest.to_owned()
    } else {
        raw.to_owned()
    };
    verify_allowed_folder(&normalized)?;
    Ok(normalized)
}

fn process_birth_filetime(pid: u32) -> Option<i64> {
    let h = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
    if h.is_null() || h == INVALID_HANDLE_VALUE {
        return None;
    }
    let mut creation: FILETIME = unsafe { std::mem::zeroed() };
    let mut exit: FILETIME = unsafe { std::mem::zeroed() };
    let mut kernel: FILETIME = unsafe { std::mem::zeroed() };
    let mut user: FILETIME = unsafe { std::mem::zeroed() };
    let ok = unsafe { GetProcessTimes(h, &mut creation, &mut exit, &mut kernel, &mut user) };
    unsafe { CloseHandle(h) };
    if ok == 0 {
        return None;
    }
    let ft = ((creation.dwHighDateTime as u64) << 32) | (creation.dwLowDateTime as u64);
    Some(ft as i64)
}

pub fn current_process_identity() -> ProcessIdentity {
    let pid = std::process::id();
    let birth_ts_ns = process_birth_filetime(pid).unwrap_or(0);
    ProcessIdentity { pid, birth_ts_ns }
}

pub fn process_identity_for_pid(pid: u32) -> Option<ProcessIdentity> {
    if pid == 0 {
        return None;
    }
    process_birth_filetime(pid).map(|birth_ts_ns| ProcessIdentity { pid, birth_ts_ns })
}

pub fn is_process_alive(identity: &ProcessIdentity) -> bool {
    if identity.pid == 0 {
        return false;
    }
    match process_birth_filetime(identity.pid) {
        Some(actual) => actual == identity.birth_ts_ns,
        None => false,
    }
}

pub struct ChildProcessGuard {
    job: HANDLE,
}

unsafe impl Send for ChildProcessGuard {}
unsafe impl Sync for ChildProcessGuard {}

impl ChildProcessGuard {
    pub fn new() -> Result<Self, PlatformError> {
        let job = unsafe { CreateJobObjectW(ptr::null(), ptr::null()) };
        if job.is_null() || job == INVALID_HANDLE_VALUE {
            return Err(PlatformError::Io(io::Error::last_os_error()));
        }
        let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
        info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        let ok = unsafe {
            SetInformationJobObject(
                job,
                JobObjectExtendedLimitInformation,
                (&info as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
                std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            )
        };
        if ok == 0 {
            unsafe { CloseHandle(job) };
            return Err(PlatformError::Io(io::Error::last_os_error()));
        }
        Ok(Self { job })
    }

    pub fn attach_pid(&self, pid: u32) -> Result<(), PlatformError> {
        let proc_h = unsafe { OpenProcess(PROCESS_SET_QUOTA | PROCESS_TERMINATE, 0, pid) };
        if proc_h.is_null() || proc_h == INVALID_HANDLE_VALUE {
            return Err(PlatformError::Io(io::Error::last_os_error()));
        }
        let ok = unsafe { AssignProcessToJobObject(self.job, proc_h) };
        unsafe { CloseHandle(proc_h) };
        if ok == 0 {
            return Err(PlatformError::Io(io::Error::last_os_error()));
        }
        Ok(())
    }
}

impl Drop for ChildProcessGuard {
    fn drop(&mut self) {
        if !self.job.is_null() && self.job != INVALID_HANDLE_VALUE {
            unsafe { CloseHandle(self.job) };
        }
    }
}

fn pipe_name(data_dir: &Path, channel: &str) -> Result<String, PlatformError> {
    let (_, sid_str) = current_user_sid_bytes()?;
    let canon = fs::canonicalize(data_dir).unwrap_or_else(|_| data_dir.to_owned());
    let mut h = Sha256::new();
    h.update(sid_str.as_bytes());
    h.update([0]);
    h.update(canon.to_string_lossy().as_bytes());
    Ok(format!("\\\\.\\pipe\\agentmesh-{channel}-{:x}", h.finalize()))
}

fn create_pipe_instance(name: &str, first: bool) -> Result<NamedPipeServer, PlatformError> {
    let sd = owner_only_sd()?;
    let sa = SECURITY_ATTRIBUTES {
        nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: sd.0,
        bInheritHandle: 0,
    };
    unsafe {
        // R-05: Omit `.max_instances(...)` so Tokio defaults to PIPE_UNLIMITED_INSTANCES
        // (Tokio 1.55 asserts `instances < 255` when `.max_instances` is called explicitly).
        ServerOptions::new()
            .first_pipe_instance(first)
            .reject_remote_clients(true)
            .create_with_security_attributes_raw(
                name,
                (&sa as *const SECURITY_ATTRIBUTES).cast_mut().cast(),
            )
    }
    .map_err(PlatformError::Io)
}

fn verify_pipe_handle_owner(handle: HANDLE) -> Result<(), PlatformError> {
    let mut owner: PSID = ptr::null_mut();
    let mut sd: PSECURITY_DESCRIPTOR = ptr::null_mut();
    let rc = unsafe {
        GetSecurityInfo(
            handle,
            SE_KERNEL_OBJECT,
            OWNER_SECURITY_INFORMATION,
            &mut owner,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            &mut sd,
        )
    };
    if rc != 0 {
        return Err(PlatformError::IpcAuthFailed(
            "GetSecurityInfo on named pipe failed".into(),
        ));
    }
    let _guard = OwnedSecurityDescriptor(sd);
    verify_owner_sid_matches(owner)
}

pub struct LocalIpcServer {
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
        let name = pipe_name(data_dir, channel)?;
        let mut listener = create_pipe_instance(&name, true)?;
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            loop {
                let connected = tokio::select! {
                    _ = stop_rx.changed() => break,
                    res = listener.connect() => res,
                };
                if connected.is_err() {
                    break;
                }
                let next = loop {
                    match create_pipe_instance(&name, false) {
                        Ok(n) => break n,
                        // R-05: Never permanently terminate the accept loop on transient instance-capacity saturation!
                        Err(_) => {
                            tokio::select! {
                                _ = stop_rx.changed() => return,
                                _ = tokio::time::sleep(Duration::from_millis(50)) => {}
                            }
                        }
                    }
                };
                let stream = std::mem::replace(&mut listener, next);
                let h = Arc::clone(&handler);
                tokio::spawn(async move {
                    let _ = serve_pipe_conn(stream, h).await;
                });
            }
        });
        Ok(Self {
            stop_tx,
            task: Some(task),
        })
    }

    pub fn stop(&mut self) {
        let _ = self.stop_tx.send(true);
        if let Some(t) = self.task.take() {
            t.abort();
        }
    }
}

impl Drop for LocalIpcServer {
    fn drop(&mut self) {
        self.stop();
    }
}

async fn serve_pipe_conn(
    mut stream: NamedPipeServer,
    handler: IpcHandler,
) -> Result<(), PlatformError> {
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

/// Pure-synchronous Named Pipe request (zero Tokio!) with server owner SID verification
/// and strict end-to-end deadline enforcement covering pipe-name resolution, open, SID check,
/// write, and read (P1-09).
pub fn local_ipc_request_sync(
    data_dir: &Path,
    channel: &str,
    request: &serde_json::Value,
    timeout: Duration,
) -> Result<serde_json::Value, PlatformError> {
    let payload =
        serde_json::to_vec(request).map_err(|e| PlatformError::IpcProtocol(e.to_string()))?;
    if payload.len() > MAX_IPC_FRAME_BYTES {
        return Err(PlatformError::IpcFrameTooLarge(payload.len()));
    }
    if timeout.is_zero() {
        return Err(PlatformError::IpcTimeout);
    }

    let data_dir_owned = data_dir.to_path_buf();
    let channel_owned = channel.to_owned();
    let deadline = std::time::Instant::now() + timeout;
    let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let worker_cancelled = Arc::clone(&cancelled);
    let handle_guard = Arc::new(std::sync::Mutex::new(None::<usize>));
    let worker_guard = Arc::clone(&handle_guard);
    let (tx, rx) = std::sync::mpsc::sync_channel(1);

    std::thread::spawn(move || {
        let res = (|| -> Result<serde_json::Value, PlatformError> {
            if worker_cancelled.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(PlatformError::IpcTimeout);
            }
            let name = pipe_name(&data_dir_owned, &channel_owned)?;
            let mut f = loop {
                if worker_cancelled.load(std::sync::atomic::Ordering::SeqCst) {
                    return Err(PlatformError::IpcTimeout);
                }
                match OpenOptions::new().read(true).write(true).open(&name) {
                    Ok(file) => break file,
                    Err(e)
                        if e.raw_os_error() == Some(231)
                            && std::time::Instant::now() < deadline =>
                    {
                        std::thread::sleep(Duration::from_millis(15));
                    }
                    Err(e) => return Err(PlatformError::Io(e)),
                }
            };
            if worker_cancelled.load(std::sync::atomic::Ordering::SeqCst) {
                drop(f);
                return Err(PlatformError::IpcTimeout);
            }
            if let Ok(mut g) = worker_guard.lock() {
                *g = Some(f.as_raw_handle() as usize);
            }
            let io_res = (|| -> Result<serde_json::Value, PlatformError> {
                verify_pipe_handle_owner(f.as_raw_handle() as HANDLE)?;
                // Single contiguous frame write prevents any split-header timeout window (P1-09).
                let mut frame = Vec::with_capacity(4 + payload.len());
                frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                frame.extend_from_slice(&payload);
                if worker_cancelled.load(std::sync::atomic::Ordering::SeqCst) {
                    return Err(PlatformError::IpcTimeout);
                }
                f.write_all(&frame)?;
                f.flush()?;
                let mut len_buf = [0u8; 4];
                f.read_exact(&mut len_buf)?;
                let len = u32::from_be_bytes(len_buf) as usize;
                if len == 0 || len > MAX_IPC_FRAME_BYTES {
                    return Err(PlatformError::IpcFrameTooLarge(len));
                }
                let mut resp_buf = vec![0u8; len];
                f.read_exact(&mut resp_buf)?;
                serde_json::from_slice(&resp_buf)
                    .map_err(|e| PlatformError::IpcProtocol(e.to_string()))
            })();
            if let Ok(mut g) = worker_guard.lock() {
                *g = None;
            }
            drop(f);
            io_res
        })();
        let _ = tx.send(res);
    });

    match rx.recv_timeout(timeout) {
        Ok(res) => res,
        Err(_) => {
            cancelled.store(true, std::sync::atomic::Ordering::SeqCst);
            if let Ok(g) = handle_guard.lock() {
                if let Some(raw) = *g {
                    unsafe {
                        CancelIoEx(raw as HANDLE, ptr::null());
                    }
                }
            }
            Err(PlatformError::IpcTimeout)
        }
    }
}

pub async fn local_ipc_request_async(
    data_dir: &Path,
    channel: &str,
    request: &serde_json::Value,
    timeout: Duration,
) -> Result<serde_json::Value, PlatformError> {
    let name = pipe_name(data_dir, channel)?;
    let mut client = tokio::time::timeout(timeout, async {
        loop {
            match ClientOptions::new().open(&name) {
                Ok(c) => return Ok(c),
                Err(e) if e.raw_os_error() == Some(231) => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(e) => return Err(PlatformError::Io(e)),
            }
        }
    })
    .await
    .map_err(|_| PlatformError::IpcTimeout)??;
    verify_pipe_handle_owner(client.as_raw_handle() as HANDLE)?;

    let payload =
        serde_json::to_vec(request).map_err(|e| PlatformError::IpcProtocol(e.to_string()))?;
    if payload.len() > MAX_IPC_FRAME_BYTES {
        return Err(PlatformError::IpcFrameTooLarge(payload.len()));
    }
    tokio::time::timeout(timeout, async {
        client.write_all(&(payload.len() as u32).to_be_bytes()).await?;
        client.write_all(&payload).await?;
        client.flush().await?;
        let mut len_buf = [0u8; 4];
        client.read_exact(&mut len_buf).await?;
        let len = u32::from_be_bytes(len_buf) as usize;
        if len == 0 || len > MAX_IPC_FRAME_BYTES {
            return Err(PlatformError::IpcFrameTooLarge(len));
        }
        let mut resp_buf = vec![0u8; len];
        client.read_exact(&mut resp_buf).await?;
        serde_json::from_slice(&resp_buf).map_err(|e| PlatformError::IpcProtocol(e.to_string()))
    })
    .await
    .map_err(|_| PlatformError::IpcTimeout)?
}

pub fn user_home_dir() -> Option<PathBuf> {
    std::env::var_os("USERPROFILE")
        .or_else(|| std::env::var_os("HOME"))
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

pub fn default_antigravity_agentapi_wrapper_path() -> Option<PathBuf> {
    user_home_dir().map(|h| {
        h.join(".gemini")
            .join("antigravity")
            .join("bin")
            .join("agentapi.bat")
    })
}

pub fn default_antigravity_language_server_candidates() -> Vec<PathBuf> {
    let mut out = Vec::new();
    if let Some(local_app) = std::env::var_os("LOCALAPPDATA") {
        let app_root = PathBuf::from(&local_app)
            .join("Programs")
            .join("antigravity");
        out.push(app_root.join("resources").join("bin").join("language_server.exe"));
        let ext_base = app_root
            .join("resources")
            .join("app")
            .join("extensions")
            .join("antigravity")
            .join("bin");
        out.push(ext_base.join("language_server_windows_x64.exe"));
        out.push(ext_base.join("language_server.exe"));
    }
    if let Some(pf) = std::env::var_os("PROGRAMFILES") {
        let app_root = PathBuf::from(pf).join("Antigravity");
        out.push(app_root.join("resources").join("bin").join("language_server.exe"));
        let ext_base = app_root
            .join("resources")
            .join("app")
            .join("extensions")
            .join("antigravity")
            .join("bin");
        out.push(ext_base.join("language_server_windows_x64.exe"));
        out.push(ext_base.join("language_server.exe"));
    }
    out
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

fn parse_appx_version_tuple(dir_name: &str) -> Vec<u64> {
    // e.g. `OpenAI.Codex_26.1218.6710.0_x64__2p2nqsd0c76g0` -> [26, 1218, 6710, 0]
    dir_name
        .split('_')
        .nth(1)
        .map(|ver| {
            ver.split('.')
                .filter_map(|seg| seg.parse::<u64>().ok())
                .collect()
        })
        .unwrap_or_default()
}

unsafe fn wide_ptr_to_string(p: *const u16) -> Option<String> {
    if p.is_null() {
        return None;
    }
    let mut n = 0usize;
    while *p.add(n) != 0 {
        n += 1;
    }
    Some(String::from_utf16_lossy(std::slice::from_raw_parts(p, n)))
}

/// Discovers Store/MSIX `OpenAI.Codex` via Win32 AppModel APIs without requiring
/// `ListDirectory` permissions on `C:\Program Files\WindowsApps` (works in non-elevated
/// `RunLevel Limited` tray processes even when Codex Desktop is not currently running).
pub(super) fn discover_codex_via_appmodel() -> Option<PathBuf> {
    let mut family_names = std::collections::BTreeSet::new();
    // Official OpenAI Codex Desktop Store package family name fallback.
    family_names.insert("OpenAI.Codex_2p2nqsd0c76g0".to_owned());

    if let Some(local_app) = std::env::var_os("LOCALAPPDATA") {
        let local_app = PathBuf::from(local_app);
        for parent in [
            local_app.join("Packages"),
            local_app.join("Microsoft").join("WindowsApps"),
        ] {
            if let Ok(entries) = fs::read_dir(&parent) {
                for entry in entries.flatten() {
                    let name = entry.file_name().to_string_lossy().to_string();
                    if name.starts_with("OpenAI.Codex_") {
                        family_names.insert(name);
                    }
                }
            }
        }
    }

    let mut candidates: Vec<(Vec<u64>, String, PathBuf)> = Vec::new();
    for family in family_names {
        let wide_family = to_wide(OsStr::new(&family));
        let mut count: u32 = 0;
        let mut buf_len: u32 = 0;
        let rc1 = unsafe {
            GetPackagesByPackageFamily(
                wide_family.as_ptr(),
                &mut count,
                ptr::null_mut(),
                &mut buf_len,
                ptr::null_mut(),
            )
        };
        if (rc1 != ERROR_INSUFFICIENT_BUFFER && rc1 != ERROR_SUCCESS) || count == 0 || buf_len == 0
        {
            continue;
        }
        let mut ptrs: Vec<*mut u16> = vec![ptr::null_mut(); count as usize];
        let mut buf: Vec<u16> = vec![0u16; buf_len as usize];
        let rc2 = unsafe {
            GetPackagesByPackageFamily(
                wide_family.as_ptr(),
                &mut count,
                ptrs.as_mut_ptr(),
                &mut buf_len,
                buf.as_mut_ptr(),
            )
        };
        if rc2 != ERROR_SUCCESS {
            continue;
        }
        for full_ptr in ptrs.iter().copied().take(count as usize) {
            let full_const = full_ptr.cast_const();
            let Some(full_name) = (unsafe { wide_ptr_to_string(full_const) }) else {
                continue;
            };
            let mut path_len: u32 = 0;
            let rc3 =
                unsafe { GetPackagePathByFullName(full_const, &mut path_len, ptr::null_mut()) };
            if (rc3 != ERROR_INSUFFICIENT_BUFFER && rc3 != ERROR_SUCCESS) || path_len == 0 {
                continue;
            }
            let mut path_buf = vec![0u16; path_len as usize];
            let rc4 = unsafe {
                GetPackagePathByFullName(full_const, &mut path_len, path_buf.as_mut_ptr())
            };
            if rc4 != ERROR_SUCCESS {
                continue;
            }
            let end = path_buf
                .iter()
                .position(|&c| c == 0)
                .unwrap_or(path_buf.len());
            let install_dir = String::from_utf16_lossy(&path_buf[..end]);
            let exe = PathBuf::from(install_dir)
                .join("app")
                .join("resources")
                .join("codex.exe");
            if exe.is_file() {
                candidates.push((parse_appx_version_tuple(&full_name), full_name, exe));
            }
        }
    }

    candidates.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    candidates.pop().map(|(_, _, best)| best)
}

/// Non-elevated fallback that inspects running `codex.exe` processes via
/// `QueryFullProcessImageNameW` (covers custom CLI/npm installs outside `PATH`).
fn discover_running_codex_binary() -> Option<PathBuf> {
    let mut preferred: Option<PathBuf> = None;
    let mut fallback: Option<PathBuf> = None;
    unsafe {
        let snap = CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0);
        if snap == INVALID_HANDLE_VALUE || snap.is_null() {
            return None;
        }
        let mut entry: PROCESSENTRY32W = std::mem::zeroed();
        entry.dwSize = std::mem::size_of::<PROCESSENTRY32W>() as u32;
        if Process32FirstW(snap, &mut entry) != 0 {
            loop {
                let end = entry
                    .szExeFile
                    .iter()
                    .position(|&c| c == 0)
                    .unwrap_or(entry.szExeFile.len());
                let name = String::from_utf16_lossy(&entry.szExeFile[..end]);
                if name.eq_ignore_ascii_case("codex.exe") {
                    let h = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, entry.th32ProcessID);
                    if !h.is_null() && h != INVALID_HANDLE_VALUE {
                        let mut buf = [0u16; 4096];
                        let mut len = buf.len() as u32;
                        let ok = QueryFullProcessImageNameW(h, 0, buf.as_mut_ptr(), &mut len);
                        CloseHandle(h);
                        if ok != 0 && len > 0 {
                            let path =
                                PathBuf::from(String::from_utf16_lossy(&buf[..len as usize]));
                            if path.is_file() {
                                let lower = path.to_string_lossy().to_ascii_lowercase();
                                if lower.contains("windowsapps")
                                    || lower.ends_with(r"\app\resources\codex.exe")
                                {
                                    preferred = Some(path);
                                    break;
                                } else if fallback.is_none() {
                                    fallback = Some(path);
                                }
                            }
                        }
                    }
                }
                if Process32NextW(snap, &mut entry) == 0 {
                    break;
                }
            }
        }
        CloseHandle(snap);
    }
    preferred.or(fallback)
}

pub fn discover_codex_binary() -> Option<PathBuf> {
    if let Some(override_bin) = std::env::var_os("AGENT_MESH_CODEX_BIN") {
        let p = PathBuf::from(override_bin);
        if p.is_file() {
            return Some(p);
        }
    }
    if let Some(found) = discover_codex_via_appmodel() {
        return Some(found);
    }
    if let Some(found) = discover_running_codex_binary() {
        return Some(found);
    }
    // Check Appx OpenAI.Codex_* package under %PROGRAMFILES%\WindowsApps (Phase 0 C02)
    // using numeric version sorting so higher versions always win over lexicographic ties.
    if let Some(pf) = std::env::var_os("PROGRAMFILES") {
        let apps_dir = PathBuf::from(pf).join("WindowsApps");
        if let Ok(entries) = fs::read_dir(&apps_dir) {
            let mut candidates: Vec<(Vec<u64>, String, PathBuf)> = entries
                .flatten()
                .filter_map(|e| {
                    let name = e.file_name().to_string_lossy().to_string();
                    if name.starts_with("OpenAI.Codex_") {
                        let p = e.path().join("app").join("resources").join("codex.exe");
                        if p.is_file() {
                            return Some((parse_appx_version_tuple(&name), name, p));
                        }
                    }
                    None
                })
                .collect();
            candidates.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
            if let Some((_, _, best)) = candidates.pop() {
                return Some(best);
            }
        }
    }
    find_in_path("codex.exe")
        .or_else(|| find_in_path("codex.cmd"))
        .or_else(|| find_in_path("codex"))
}

pub fn discover_codex_desktop_log_dirs() -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    // Phase 0 C08 exact WindowsApps path:
    // %LOCALAPPDATA%\Packages\OpenAI.Codex_*\LocalCache\Local\Codex\Logs
    if let Some(local_app) = std::env::var_os("LOCALAPPDATA") {
        let local_app = PathBuf::from(local_app);
        let packages = local_app.join("Packages");
        if let Ok(entries) = fs::read_dir(&packages) {
            let mut pkg_logs: Vec<PathBuf> = entries
                .flatten()
                .filter_map(|e| {
                    let name = e.file_name().to_string_lossy().to_string();
                    if name.starts_with("OpenAI.Codex_") {
                        let p = e
                            .path()
                            .join("LocalCache")
                            .join("Local")
                            .join("Codex")
                            .join("Logs");
                        if p.is_dir() {
                            return Some(p);
                        }
                    }
                    None
                })
                .collect();
            pkg_logs.sort();
            dirs.extend(pkg_logs);
        }
        dirs.push(local_app.join("Codex").join("Logs"));
    }
    if let Some(home) = user_home_dir() {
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
    if let Some(home) = user_home_dir() {
        let local = home.join(".local").join("bin").join("claude.exe");
        if local.is_file() {
            return Some(local);
        }
    }
    find_in_path("claude.exe").or_else(|| find_in_path("claude"))
}

pub fn discover_dsh_binary() -> Option<PathBuf> {
    if let Some(ov) = std::env::var_os("AGENT_MESH_DSH_BIN") {
        let p = PathBuf::from(ov);
        if p.is_file() {
            return Some(p);
        }
    }
    if let Some(found) = find_in_path("dsh.exe").or_else(|| find_in_path("dsh")) {
        return Some(found);
    }
    if let Some(local_app) = std::env::var_os("LOCALAPPDATA") {
        for rel in [
            r"Programs\DeepSeek Harness\resources\app.asar.unpacked\dsh\bin\dsh.exe",
            r"Programs\DeepSeek Harness\resources\runtime\bin\dsh.exe",
        ] {
            let p = PathBuf::from(&local_app).join(rel);
            if p.is_file() {
                return Some(p);
            }
        }
    }
    if let Some(pf) = std::env::var_os("PROGRAMFILES") {
        for rel in [
            r"DeepSeek Harness\resources\app.asar.unpacked\dsh\bin\dsh.exe",
            r"DeepSeek Harness\resources\runtime\bin\dsh.exe",
        ] {
            let p = PathBuf::from(&pf).join(rel);
            if p.is_file() {
                return Some(p);
            }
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
    if let Some(appdata) = std::env::var_os("APPDATA") {
        let npm = PathBuf::from(appdata).join("npm").join("node_modules");
        for rel in [
            "@opencode\\cli\\bin\\opencode.exe",
            "opencode-ai\\bin\\opencode.exe",
        ] {
            let p = npm.join(rel);
            if p.is_file() {
                return Some(p);
            }
        }
    }
    find_in_path("opencode.exe").or_else(|| find_in_path("opencode"))
}

pub fn current_parent_pid() -> Option<u32> {
    let self_pid = std::process::id();
    unsafe {
        let snap = CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0);
        if snap == INVALID_HANDLE_VALUE || snap.is_null() {
            return None;
        }
        let mut entry: PROCESSENTRY32W = std::mem::zeroed();
        entry.dwSize = std::mem::size_of::<PROCESSENTRY32W>() as u32;
        let mut found = None;
        if Process32FirstW(snap, &mut entry) != 0 {
            loop {
                if entry.th32ProcessID == self_pid {
                    if entry.th32ParentProcessID != 0 {
                        found = Some(entry.th32ParentProcessID);
                    }
                    break;
                }
                if Process32NextW(snap, &mut entry) == 0 {
                    break;
                }
            }
        }
        CloseHandle(snap);
        found
    }
}

pub fn open_uri_os(uri: &str) -> Result<(), PlatformError> {
    let op = to_wide(OsStr::new("open"));
    let target = to_wide(OsStr::new(uri));
    let res = unsafe {
        ShellExecuteW(
            ptr::null_mut(),
            op.as_ptr(),
            target.as_ptr(),
            ptr::null(),
            ptr::null(),
            SW_SHOWNORMAL,
        )
    };
    if (res as usize) <= 32 {
        return Err(PlatformError::Io(io::Error::last_os_error()));
    }
    Ok(())
}

pub fn open_path_in_file_manager(path: &Path) -> Result<(), PlatformError> {
    if !path.is_dir() {
        return Err(PlatformError::InvalidPath(
            "file manager target must be an existing directory".into(),
        ));
    }
    let op = to_wide(OsStr::new("open"));
    let target = to_wide(path.as_os_str());
    let res = unsafe {
        ShellExecuteW(
            ptr::null_mut(),
            op.as_ptr(),
            target.as_ptr(),
            ptr::null(),
            ptr::null(),
            SW_SHOWNORMAL,
        )
    };
    if (res as usize) <= 32 {
        return Err(PlatformError::Io(io::Error::last_os_error()));
    }
    Ok(())
}

pub fn detect_running_client_processes() -> Vec<mesh_protocol::ClientKind> {
    let mut found = std::collections::BTreeSet::new();
    unsafe {
        let snap = CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0);
        if snap == INVALID_HANDLE_VALUE || snap.is_null() {
            return Vec::new();
        }
        let mut entry: PROCESSENTRY32W = std::mem::zeroed();
        entry.dwSize = std::mem::size_of::<PROCESSENTRY32W>() as u32;
        if Process32FirstW(snap, &mut entry) != 0 {
            loop {
                let end = entry
                    .szExeFile
                    .iter()
                    .position(|&c| c == 0)
                    .unwrap_or(entry.szExeFile.len());
                let name = String::from_utf16_lossy(&entry.szExeFile[..end]);
                if let Some(client) = classify_running_client_executable(&name) {
                    found.insert(client);
                }
                if Process32NextW(snap, &mut entry) == 0 {
                    break;
                }
            }
        }
        CloseHandle(snap);
    }
    found.into_iter().collect()
}

pub fn copy_text_to_clipboard(text: &str) -> Result<(), PlatformError> {
    let wide = to_wide(OsStr::new(text));
    let byte_len = wide.len().saturating_mul(std::mem::size_of::<u16>());
    unsafe {
        if OpenClipboard(ptr::null_mut()) == 0 {
            return Err(PlatformError::Io(io::Error::last_os_error()));
        }
        if EmptyClipboard() == 0 {
            CloseClipboard();
            return Err(PlatformError::Io(io::Error::last_os_error()));
        }
        let hmem = GlobalAlloc(GMEM_MOVEABLE, byte_len);
        if hmem.is_null() {
            CloseClipboard();
            return Err(PlatformError::Io(io::Error::last_os_error()));
        }
        let locked = GlobalLock(hmem);
        if locked.is_null() {
            GlobalFree(hmem);
            CloseClipboard();
            return Err(PlatformError::Io(io::Error::last_os_error()));
        }
        ptr::copy_nonoverlapping(wide.as_ptr(), locked.cast::<u16>(), wide.len());
        GlobalUnlock(hmem);
        let set_res = SetClipboardData(CF_UNICODETEXT as u32, hmem);
        if set_res.is_null() {
            GlobalFree(hmem);
            CloseClipboard();
            return Err(PlatformError::Io(io::Error::last_os_error()));
        }
        CloseClipboard();
    }
    Ok(())
}
