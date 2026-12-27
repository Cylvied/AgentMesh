mod os;
pub mod project;
pub mod project_view;
pub mod tailscale;

use std::future::Future;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use mesh_protocol::{validate_session_id, ClientKind, MeshConfig};
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const MAX_IPC_FRAME_BYTES: usize = 1024 * 1024;
pub const IPC_TIMEOUT_CONTROL: Duration = Duration::from_secs(8);
pub const IPC_TIMEOUT_LONG_POLL_REPLIES: Duration = Duration::from_secs(25);
pub const IPC_TIMEOUT_DELIVERY: Duration = Duration::from_secs(30);

pub type IpcHandler = Arc<
    dyn Fn(serde_json::Value) -> Pin<Box<dyn Future<Output = serde_json::Value> + Send>>
        + Send
        + Sync,
>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessIdentity {
    pub pid: u32,
    pub birth_ts_ns: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedCommandOutput {
    pub exit_code: Option<i32>,
    pub success: bool,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub timed_out: bool,
}

#[derive(Debug, Error)]
pub enum PlatformError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("insecure file or directory permissions: {0}")]
    InsecurePermissions(String),
    #[error("invalid path: {0}")]
    InvalidPath(String),
    #[error("another agent-mesh instance is already running")]
    AlreadyRunning,
    #[error("IPC authentication failed: {0}")]
    IpcAuthFailed(String),
    #[error("IPC frame too large: {0} bytes")]
    IpcFrameTooLarge(usize),
    #[error("IPC timed out")]
    IpcTimeout,
    #[error("IPC protocol error: {0}")]
    IpcProtocol(String),
    #[error("Tailscale unavailable: {0}")]
    TailscaleUnavailable(String),
    #[error("Tailscale node identity mismatch: {0}")]
    TailscaleIdentityMismatch(String),
    #[error("config error: {0}")]
    Config(String),
}

pub use os::{
    copy_text_to_clipboard, current_parent_pid, current_process_identity,
    default_antigravity_agentapi_wrapper_path, default_antigravity_language_server_candidates,
    detect_running_client_processes, discover_claude_binary, discover_codex_binary,
    discover_codex_desktop_log_dirs, discover_dsh_binary, discover_opencode_binary,
    ensure_private_dir, is_process_alive, local_ipc_request_async, local_ipc_request_sync,
    open_path_in_file_manager, process_identity_for_pid, publish_exclusive_hardlink,
    resolve_local_dir_for_config, user_home_dir, verify_allowed_folder, verify_private_file,
    write_client_plugin_file_atomic, write_private_atomic, ChildProcessGuard, InstanceLock,
    LocalIpcServer,
};

/// Classifies a running process executable path or image name into one of the 5 supported clients.
/// Strictly ignores `agent-mesh`, background sandbox services, and macOS Claude Desktop Electron UI
/// so only genuine coding-agent host processes are reported.
pub fn classify_running_client_executable(raw_exec: &str) -> Option<ClientKind> {
    let trimmed = raw_exec.trim();
    if trimmed.is_empty() {
        return None;
    }
    let normalized = trimmed.replace('\\', "/");
    let base = normalized.rsplit('/').next().unwrap_or(&normalized);
    let base_lower = base.to_ascii_lowercase();
    let full_lower = normalized.to_ascii_lowercase();

    if base_lower == "agent-mesh" || base_lower == "agent-mesh.exe" {
        return None;
    }
    if base_lower == "antigravity"
        || base_lower == "antigravity.exe"
        || ((base_lower == "language_server" || base_lower == "language_server.exe")
            && full_lower.contains("antigravity"))
    {
        return Some(ClientKind::Antigravity);
    }
    if base_lower == "codex"
        || base_lower == "codex.exe"
        || base_lower == "codex (aperitif)"
    {
        return Some(ClientKind::Codex);
    }
    // On Unix/macOS require lowercase `claude` CLI binary (avoiding macOS `/Applications/Claude.app/Contents/MacOS/Claude` chat app);
    // on Windows match `claude.exe`.
    if base == "claude" || base_lower == "claude.exe" {
        return Some(ClientKind::Claude);
    }
    if base_lower == "dsh"
        || base_lower == "dsh.exe"
        || base_lower == "deepseek harness"
        || base_lower == "deepseek harness.exe"
    {
        return Some(ClientKind::Dsh);
    }
    if base_lower == "opencode" || base_lower == "opencode.exe" {
        return Some(ClientKind::OpenCode);
    }
    None
}

/// Parses leading/embedded `major.minor` from a version string like `v2.5.1`, `1.19.6`, or `2.1.347 (Claude Code)`.
pub fn parse_semver_major_minor(raw: &str) -> Option<(u64, u64)> {
    for token in raw.split_whitespace() {
        let trimmed = token.trim_start_matches(['v', 'V']);
        let mut parts = trimmed.split('.');
        let major = parts.next()?.parse::<u64>().ok();
        let minor_raw = parts.next().map(|s| {
            s.chars()
                .take_while(|c| c.is_ascii_digit())
                .collect::<String>()
        });
        if let (Some(maj), Some(min_s)) = (major, minor_raw) {
            if let Ok(min) = min_s.parse::<u64>() {
                return Some((maj, min));
            }
        }
    }
    None
}

/// Runs `<bin> --version` under `ChildProcessGuard` with a bounded 2s timeout and returns the first non-empty line.
pub fn query_binary_version_line(bin: &Path) -> Option<String> {
    let out = run_managed_command(
        bin,
        &["--version".to_owned()],
        &[],
        &[],
        Duration::from_secs(2),
        4096,
    )
    .ok()?;
    let combined = if !out.stdout.is_empty() {
        String::from_utf8_lossy(&out.stdout).into_owned()
    } else {
        String::from_utf8_lossy(&out.stderr).into_owned()
    };
    combined
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .map(str::to_owned)
}

/// Default local read-only SQLite paths for Antigravity App and CLI (`A09`).
pub fn default_antigravity_db_paths() -> (Option<PathBuf>, Option<PathBuf>) {
    match user_home_dir() {
        Some(home) => (
            Some(
                home.join(".gemini")
                    .join("antigravity")
                    .join("conversation_summaries.db"),
            ),
            Some(
                home.join(".gemini")
                    .join("antigravity-cli")
                    .join("conversation_summaries.db"),
            ),
        ),
        None => (None, None),
    }
}

/// Default local read-only SQLite path for Codex (`$CODEX_HOME/state_5.sqlite` or `~/.codex/state_5.sqlite`).
pub fn default_codex_state_db_path() -> Option<PathBuf> {
    if let Some(codex_home) = std::env::var_os("CODEX_HOME").filter(|v| !v.is_empty()) {
        return Some(PathBuf::from(codex_home).join("state_5.sqlite"));
    }
    user_home_dir().map(|h| h.join(".codex").join("state_5.sqlite"))
}

/// Opens `codex://threads/wake/<thread_id>` strictly without message payload or shell interpolation (§5.2).
pub fn open_codex_wake_uri(thread_id: &str) -> Result<(), PlatformError> {
    validate_session_id(thread_id)
        .map_err(|_| PlatformError::InvalidPath("invalid codex thread_id for wake URI".into()))?;
    let uri = format!("codex://threads/wake/{thread_id}");
    os::open_uri_os(&uri)
}

/// Executes a short-lived external command under `ChildProcessGuard` (Windows Job Object) with
/// strict env removal/override, bounded output capture, and hard wall-clock kill timeout.
pub fn run_managed_command(
    program: &Path,
    args: &[String],
    env_set: &[(&str, &str)],
    env_remove: &[&str],
    timeout: Duration,
    max_output_bytes: usize,
) -> Result<ManagedCommandOutput, PlatformError> {
    let guard = ChildProcessGuard::new()?;
    let mut cmd = Command::new(program);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for key in env_remove {
        cmd.env_remove(key);
    }
    for (k, v) in env_set {
        cmd.env(k, v);
    }
    let mut child = cmd.spawn()?;
    if let Err(e) = guard.attach_pid(child.id()) {
        let _ = child.kill();
        let _ = child.wait();
        return Err(e);
    }

    let cap = max_output_bytes.max(1024) as u64;
    let stdout_pipe = child.stdout.take();
    let stderr_pipe = child.stderr.take();
    let (out_tx, out_rx) = std::sync::mpsc::sync_channel(1);
    let (err_tx, err_rx) = std::sync::mpsc::sync_channel(1);

    std::thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(mut p) = stdout_pipe {
            let _ = (&mut p).take(cap).read_to_end(&mut buf);
            // Always drain remaining output to EOF so the child never blocks on a full pipe!
            let _ = std::io::copy(&mut p, &mut std::io::sink());
        }
        let _ = out_tx.send(buf);
    });
    std::thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(mut p) = stderr_pipe {
            let _ = (&mut p).take(cap).read_to_end(&mut buf);
            let _ = std::io::copy(&mut p, &mut std::io::sink());
        }
        let _ = err_tx.send(buf);
    });

    let deadline = Instant::now() + timeout;
    let mut timed_out = false;
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break Some(st),
            Ok(None) => {
                if Instant::now() >= deadline {
                    timed_out = true;
                    let _ = child.kill();
                    let _ = child.wait();
                    break None;
                }
                std::thread::sleep(Duration::from_millis(15));
            }
            Err(e) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(PlatformError::Io(e));
            }
        }
    };

    let drain_wait = Duration::from_millis(150);
    let stdout = out_rx.recv_timeout(drain_wait).unwrap_or_default();
    let stderr = err_rx.recv_timeout(drain_wait).unwrap_or_default();

    Ok(ManagedCommandOutput {
        exit_code: status.and_then(|s| s.code()),
        success: status.is_some_and(|s| s.success()),
        stdout,
        stderr,
        timed_out,
    })
}

/// Loads and validates `config.json` with strict Fail-Closed permission enforcement.
pub fn load_verified_config(path: &Path) -> Result<MeshConfig, PlatformError> {
    verify_private_file(path)?;
    let raw = std::fs::read_to_string(path)?;
    let cfg: MeshConfig =
        serde_json::from_str(&raw).map_err(|e| PlatformError::Config(e.to_string()))?;
    cfg.validate()
        .map_err(|e| PlatformError::Config(e.to_string()))?;
    Ok(cfg)
}

#[cfg(test)]
mod tests {
    use super::*;
    use mesh_protocol::{PeerConfig, TailscaleLinkKind, WatchConfig, MAX_TEXT_BYTES};
    use std::collections::BTreeMap;

    #[test]
    fn classify_running_client_executable_matches_real_mac_and_win_hosts_without_false_positives() {
        assert_eq!(
            classify_running_client_executable("/Applications/Antigravity.app/Contents/MacOS/Antigravity"),
            Some(ClientKind::Antigravity)
        );
        assert_eq!(
            classify_running_client_executable("/Applications/Antigravity.app/Contents/Resources/bin/language_server"),
            Some(ClientKind::Antigravity)
        );
        assert_eq!(
            classify_running_client_executable("Antigravity.exe"),
            Some(ClientKind::Antigravity)
        );
        assert_eq!(
            classify_running_client_executable("/Applications/ChatGPT.app/Contents/Resources/codex-cli/CodexCLI.app/Contents/MacOS/codex"),
            Some(ClientKind::Codex)
        );
        assert_eq!(
            classify_running_client_executable("codex.exe"),
            Some(ClientKind::Codex)
        );
        assert_eq!(
            classify_running_client_executable("codex-windows-sandbox-service.exe"),
            None
        );
        assert_eq!(
            classify_running_client_executable("/Users/u/.local/bin/claude"),
            Some(ClientKind::Claude)
        );
        // macOS Claude Desktop chat app must NOT be misclassified as Claude Code CLI.
        assert_eq!(
            classify_running_client_executable("/Applications/Claude.app/Contents/MacOS/Claude"),
            None
        );
        assert_eq!(
            classify_running_client_executable("/Users/u/.agent-mesh/bin/agent-mesh"),
            None
        );
    }

    #[test]
    fn single_instance_lock_blocks_second_holder_s02() {
        let td = tempfile::tempdir().unwrap();
        let data = td.path().join("data");
        let lock1 = InstanceLock::acquire(&data).unwrap();
        let err = InstanceLock::acquire(&data).err().unwrap();
        assert!(matches!(err, PlatformError::AlreadyRunning));
        drop(lock1);
        let _lock2 = InstanceLock::acquire(&data).unwrap();
    }

    #[test]
    fn atomic_hardlink_publish_enforces_exclusive_winner_s04() {
        let td = tempfile::tempdir().unwrap();
        let dir = td.path().join("inbox");
        let first = publish_exclusive_hardlink(&dir, "item.claim", br#"{"owner":1}"#).unwrap();
        let second = publish_exclusive_hardlink(&dir, "item.claim", br#"{"owner":2}"#).unwrap();
        assert!(first);
        assert!(!second);
        let content = std::fs::read_to_string(dir.join("item.claim")).unwrap();
        assert_eq!(content, r#"{"owner":1}"#);
    }

    #[test]
    fn process_identity_tracks_live_and_dead() {
        let me = current_process_identity();
        assert!(is_process_alive(&me));
        let wrong_birth = ProcessIdentity {
            pid: me.pid,
            birth_ts_ns: me.birth_ts_ns.wrapping_add(123_456),
        };
        assert!(!is_process_alive(&wrong_birth));
    }

    #[tokio::test]
    async fn local_ipc_roundtrip_async_and_sync_s03() {
        let td = tempfile::tempdir().unwrap();
        let data = td.path().join("mesh");
        let handler: IpcHandler = Arc::new(|req| {
            Box::pin(async move {
                serde_json::json!({ "ok": true, "echo": req["msg"] })
            })
        });
        let mut srv = LocalIpcServer::start(&data, "test", handler).unwrap();

        let a_resp = local_ipc_request_async(
            &data,
            "test",
            &serde_json::json!({ "msg": "async-hi" }),
            IPC_TIMEOUT_CONTROL,
        )
        .await
        .unwrap();
        assert_eq!(a_resp["echo"], "async-hi");

        let data_clone = data.clone();
        let s_resp = tokio::task::spawn_blocking(move || {
            local_ipc_request_sync(
                &data_clone,
                "test",
                &serde_json::json!({ "msg": "sync-hi" }),
                IPC_TIMEOUT_CONTROL,
            )
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(s_resp["echo"], "sync-hi");
        srv.stop();
    }

    #[test]
    fn tailscale_status_verifies_nodes_and_accepts_derp_s06() {
        let mut peers = BTreeMap::new();
        peers.insert(
            "win".into(),
            PeerConfig {
                ip: "100.64.0.20".into(),
                port: 18765,
                node_id: Some("nEXAMPLEWIN11CNTRL".into()),
                shared_key_hex: "b".repeat(64),
            },
        );
        let cfg = MeshConfig {
            version: 1,
            host: "mac".into(),
            host_label: "Mac".into(),
            bind_tailscale_ip: "100.64.0.10".into(),
            self_node_id: Some("nEXAMPLEMAC11CNTRL".into()),
            port: 18765,
            max_hops: 10,
            max_text_bytes: MAX_TEXT_BYTES,
            share_session_titles: false,
            allow_start_session: false,
            allow_codex_exec_resume: false,
            allowed_folders: BTreeMap::new(),
            allowed_models: BTreeMap::new(),
            project_aliases: BTreeMap::new(),
            peers,
            clients: BTreeMap::new(),
            watch: WatchConfig::default(),
        };

        let sample = r#"{
            "BackendState": "Running",
            "Self": { "ID": "nEXAMPLEMAC11CNTRL", "TailscaleIPs": ["100.64.0.10"] },
            "Peer": {
                "nodekey:1": {
                    "ID": "nEXAMPLEWIN11CNTRL",
                    "TailscaleIPs": ["100.64.0.20"],
                    "Online": true,
                    "CurAddr": "",
                    "Relay": "hkg"
                }
            }
        }"#;
        let snap = tailscale::verify_tailscale_status_json(sample, &cfg).unwrap();
        assert_eq!(snap.peers["win"].link, TailscaleLinkKind::Derp("hkg".into()));

        // Wrong peer NodeID is rejected.
        let spoofed = sample.replace("nEXAMPLEWIN11CNTRL", "nSPOOFED");
        assert!(tailscale::verify_tailscale_status_json(&spoofed, &cfg).is_err());
    }
}
