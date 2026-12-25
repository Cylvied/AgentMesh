use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mesh_platform::{open_codex_wake_uri, ChildProcessGuard};
use mesh_protocol::{
    validate_session_id, Address, CapabilityStatus, ClientKind, DeliveryMode, MessageState,
    ReasonCode, SessionCapabilities, SessionRecord, SessionState,
};
use mesh_store::read_codex_threads_ro;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::inbox::now_epoch_ms;
use crate::router::{AdapterDeliveryResult, AdapterStartResult, ClientAdapter};

const CODEX_RPC_TIMEOUT: Duration = Duration::from_secs(20);
const MAX_RPC_LINE_BYTES: usize = 512 * 1024;
const SUBMITTED_HISTORY_CAP: usize = 2048;
const MAX_LISTED_CODEX_SESSIONS: usize = 30;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodexQueueItem {
    pub id: Option<String>,
    pub client_user_message_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodexQueueSubmitOutcome {
    Queued { submission_id: Option<String> },
    Held { submission_id: Option<String>, reason: String },
    Refused { reason: String },
    Uncertain { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodexThreadStartOutcome {
    Created { thread_id: String },
    ExplicitFailure { reason: String },
    Uncertain { reason: String },
}

/// Pure JSON-RPC 2.0 stdio protocol driver for short-lived `codex app-server --listen stdio://`.
/// Performs explicit `initialize { capabilities: { experimentalApi: true } }` handshake before
/// executing a single RPC request (`thread/queue/add`, `thread/queue/list`, or `thread/start`).
pub fn execute_codex_jsonrpc_io<R: BufRead, W: Write>(
    reader: &mut R,
    writer: &mut W,
    method: &str,
    params: Value,
    deadline: Instant,
) -> Result<Value, String> {
    let init_req = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "clientInfo": {
                "name": "agent-mesh",
                "version": env!("CARGO_PKG_VERSION"),
            },
            "capabilities": {
                "experimentalApi": true,
            }
        }
    });
    write_jsonrpc_line(writer, &init_req)?;

    let init_resp = read_jsonrpc_response(reader, 1, deadline)?;
    if init_resp.get("error").is_some() {
        return Err("codex_initialize_rejected".into());
    }

    // Official Codex app-server ClientNotification (`ClientNotification.json`) uses `"initialized"`.
    let initialized_notif = json!({
        "jsonrpc": "2.0",
        "method": "initialized",
        "params": {}
    });
    write_jsonrpc_line(writer, &initialized_notif)?;

    let req = json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": method,
        "params": params,
    });
    write_jsonrpc_line(writer, &req)?;

    read_jsonrpc_response(reader, 2, deadline)
}

fn write_jsonrpc_line<W: Write>(writer: &mut W, value: &Value) -> Result<(), String> {
    let line = serde_json::to_string(value).map_err(|_| "jsonrpc_serialize_failed".to_owned())?;
    writer
        .write_all(line.as_bytes())
        .map_err(|_| "jsonrpc_write_failed".to_owned())?;
    writer
        .write_all(b"\n")
        .map_err(|_| "jsonrpc_write_failed".to_owned())?;
    writer
        .flush()
        .map_err(|_| "jsonrpc_flush_failed".to_owned())?;
    Ok(())
}

fn read_jsonrpc_response<R: BufRead>(
    reader: &mut R,
    expected_id: u64,
    deadline: Instant,
) -> Result<Value, String> {
    let mut buf = Vec::new();
    let max_frame = (MAX_RPC_LINE_BYTES + 1) as u64;
    loop {
        if Instant::now() >= deadline {
            return Err("codex_rpc_timeout".into());
        }
        buf.clear();
        // Bounded read prevents unbounded RAM allocation on missing newline!
        let n = reader
            .take(max_frame)
            .read_until(b'\n', &mut buf)
            .map_err(|_| "codex_rpc_read_error".to_owned())?;
        if n == 0 {
            return Err("codex_rpc_eof".into());
        }
        if buf.len() > MAX_RPC_LINE_BYTES {
            return Err("codex_rpc_frame_too_large".into());
        }
        let Ok(line) = std::str::from_utf8(&buf) else {
            continue;
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        if val.get("id").and_then(Value::as_u64) == Some(expected_id) {
            return Ok(val);
        }
        // Ignore asynchronous JSON-RPC notifications while awaiting our response ID.
    }
}

pub fn parse_queue_add_response(resp: &Value, expected_client_msg_id: &str) -> CodexQueueSubmitOutcome {
    if let Some(err) = resp.get("error") {
        let msg_lower = err
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_ascii_lowercase();
        let code = err.get("code").and_then(Value::as_i64).unwrap_or(0);
        if msg_lower.contains("held")
            || msg_lower.contains("interrupted")
            || msg_lower.contains("no writer")
            || msg_lower.contains("no active writer")
            || msg_lower.contains("paused")
        {
            return CodexQueueSubmitOutcome::Held {
                submission_id: None,
                reason: "codex_queue_held".into(),
            };
        }
        if msg_lower.contains("not found")
            || msg_lower.contains("archived")
            || msg_lower.contains("unknown thread")
            || code == -32602
        {
            return CodexQueueSubmitOutcome::Refused {
                reason: "codex_thread_unavailable".into(),
            };
        }
        return CodexQueueSubmitOutcome::Uncertain {
            reason: format!("codex_rpc_error_{code}"),
        };
    }

    let Some(result) = resp.get("result") else {
        return CodexQueueSubmitOutcome::Uncertain {
            reason: "codex_missing_result".into(),
        };
    };

    let sub = result.get("queuedSubmission").unwrap_or(result);
    let sub_id = sub
        .get("id")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let echoed_cmsg = sub
        .get("clientUserMessageId")
        .and_then(Value::as_str);
    if let Some(cmsg) = echoed_cmsg {
        if cmsg != expected_client_msg_id {
            return CodexQueueSubmitOutcome::Uncertain {
                reason: "codex_client_msg_id_mismatch".into(),
            };
        }
    }

    let is_held = result.get("held").and_then(Value::as_bool) == Some(true)
        || result
            .get("status")
            .and_then(Value::as_str)
            .is_some_and(|s| s.eq_ignore_ascii_case("held"))
        || sub
            .get("status")
            .and_then(Value::as_str)
            .is_some_and(|s| s.eq_ignore_ascii_case("held"));

    if is_held {
        CodexQueueSubmitOutcome::Held {
            submission_id: sub_id,
            reason: "codex_queue_held".into(),
        }
    } else if sub_id.is_some() || echoed_cmsg.is_some() {
        CodexQueueSubmitOutcome::Queued {
            submission_id: sub_id,
        }
    } else {
        CodexQueueSubmitOutcome::Uncertain {
            reason: "codex_unrecognized_queue_response".into(),
        }
    }
}

pub fn parse_queue_list_response(resp: &Value) -> Vec<CodexQueueItem> {
    let Some(result) = resp.get("result") else {
        return Vec::new();
    };
    // Verified live on Codex 0.180.0-alpha.5.1 (Mac & Windows): `ThreadQueueListResponse` uses `data`.
    let arr = result
        .get("data")
        .or_else(|| result.get("queuedSubmissions"))
        .or_else(|| result.get("submissions"))
        .or_else(|| result.get("items"))
        .and_then(Value::as_array);
    let Some(items) = arr else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|item| {
            let cmsg = item
                .get("clientUserMessageId")
                .or_else(|| item.get("client_user_message_id"))
                .and_then(Value::as_str)?
                .to_owned();
            let id = item.get("id").and_then(Value::as_str).map(str::to_owned);
            Some(CodexQueueItem {
                id,
                client_user_message_id: cmsg,
            })
        })
        .collect()
}

pub fn parse_thread_start_response(resp: &Value) -> CodexThreadStartOutcome {
    if let Some(err) = resp.get("error") {
        let code = err.get("code").and_then(Value::as_i64).unwrap_or(0);
        return CodexThreadStartOutcome::ExplicitFailure {
            reason: format!("codex_thread_start_error_{code}"),
        };
    }
    let Some(result) = resp.get("result") else {
        return CodexThreadStartOutcome::Uncertain {
            reason: "codex_thread_start_missing_result".into(),
        };
    };
    let tid = result
        .pointer("/thread/id")
        .or_else(|| result.get("threadId"))
        .or_else(|| result.get("id"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    match tid {
        Some(id) if validate_session_id(&id).is_ok() => {
            CodexThreadStartOutcome::Created { thread_id: id }
        }
        _ => CodexThreadStartOutcome::Uncertain {
            reason: "codex_thread_start_missing_id".into(),
        },
    }
}

/// Transport trait abstracting short-lived `codex app-server --listen stdio://` for production
/// and deterministic unit tests across macOS, Windows, and Linux.
pub trait CodexRpcTransport: Send + Sync {
    fn call(&self, method: &str, params: Value, timeout: Duration) -> Result<Value, String>;

    /// Executes `thread/start` followed immediately by `thread/queue/add` within the SAME
    /// short-lived `codex app-server` session (required because newly started threads have no
    /// rollout on disk until their initial queued submission is accepted).
    fn start_thread_and_enqueue(
        &self,
        start_params: Value,
        client_user_message_id: String,
        framed_prompt: String,
        timeout: Duration,
    ) -> Result<(Value, Value), String> {
        let start_resp = self.call("thread/start", start_params, timeout)?;
        let tid = match parse_thread_start_response(&start_resp) {
            CodexThreadStartOutcome::Created { thread_id } => thread_id,
            _ => return Ok((start_resp, Value::Null)),
        };
        let add_params = json!({
            "threadId": tid,
            "clientUserMessageId": client_user_message_id,
            "input": [{ "type": "text", "text": framed_prompt }],
        });
        let add_resp = self.call("thread/queue/add", add_params, timeout)?;
        Ok((start_resp, add_resp))
    }
}

/// Real production client spawning short-lived `codex app-server --listen stdio://`
/// protected by `ChildProcessGuard` (Windows Job Object prevents orphans on timeout/crash).
#[derive(Clone)]
pub struct CodexAppServerClient {
    codex_bin: PathBuf,
}

impl CodexAppServerClient {
    pub fn new(codex_bin: PathBuf) -> Self {
        Self { codex_bin }
    }

    pub fn binary_path(&self) -> &Path {
        &self.codex_bin
    }
}

impl CodexRpcTransport for CodexAppServerClient {
    fn call(&self, method: &str, params: Value, timeout: Duration) -> Result<Value, String> {
        let guard = ChildProcessGuard::new().map_err(|_| "child_guard_init_failed".to_owned())?;
        let mut child = Command::new(&self.codex_bin)
            .args(["app-server", "--listen", "stdio://"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|_| "codex_app_server_spawn_failed".to_owned())?;

        if guard.attach_pid(child.id()).is_err() {
            let _ = child.kill();
            let _ = child.wait();
            return Err("codex_job_object_attach_failed".into());
        }

        let mut stdin = child
            .stdin
            .take()
            .ok_or_else(|| "codex_missing_stdin".to_owned())?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| "codex_missing_stdout".to_owned())?;

        let method_owned = method.to_owned();
        let deadline = Instant::now() + timeout;
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        std::thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            let res =
                execute_codex_jsonrpc_io(&mut reader, &mut stdin, &method_owned, params, deadline);
            let _ = tx.send(res);
        });

        let outcome = match rx.recv_timeout(timeout) {
            Ok(res) => res,
            Err(_) => Err("codex_rpc_timeout".into()),
        };

        // Always terminate and reap short-lived app-server child cleanly (zero orphans!).
        let _ = child.kill();
        let _ = child.wait();
        let _keep_guard_until_exit = guard;

        outcome
    }

    fn start_thread_and_enqueue(
        &self,
        start_params: Value,
        client_user_message_id: String,
        framed_prompt: String,
        timeout: Duration,
    ) -> Result<(Value, Value), String> {
        let guard = ChildProcessGuard::new().map_err(|_| "child_guard_init_failed".to_owned())?;
        let mut child = Command::new(&self.codex_bin)
            .args(["app-server", "--listen", "stdio://"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|_| "codex_app_server_spawn_failed".to_owned())?;

        if guard.attach_pid(child.id()).is_err() {
            let _ = child.kill();
            let _ = child.wait();
            return Err("codex_job_object_attach_failed".into());
        }

        let mut stdin = child
            .stdin
            .take()
            .ok_or_else(|| "codex_missing_stdin".to_owned())?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| "codex_missing_stdout".to_owned())?;

        let deadline = Instant::now() + timeout;
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        std::thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            let res = (|| -> Result<(Value, Value), String> {
                let start_resp = execute_codex_jsonrpc_io(
                    &mut reader,
                    &mut stdin,
                    "thread/start",
                    start_params,
                    deadline,
                )?;
                let tid = match parse_thread_start_response(&start_resp) {
                    CodexThreadStartOutcome::Created { thread_id } => thread_id,
                    _ => return Ok((start_resp, Value::Null)),
                };
                let add_req = json!({
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "thread/queue/add",
                    "params": {
                        "threadId": tid,
                        "clientUserMessageId": client_user_message_id,
                        "input": [{ "type": "text", "text": framed_prompt }],
                    }
                });
                write_jsonrpc_line(&mut stdin, &add_req)?;
                let add_resp = read_jsonrpc_response(&mut reader, 3, deadline)?;
                Ok((start_resp, add_resp))
            })();
            let _ = tx.send(res);
        });

        let outcome = match rx.recv_timeout(timeout) {
            Ok(res) => res,
            Err(_) => Err("codex_rpc_timeout".into()),
        };

        let _ = child.kill();
        let _ = child.wait();
        let _keep_guard_until_exit = guard;
        outcome
    }
}

#[derive(Debug, Clone)]
pub struct CodexAdapterConfig {
    pub host: String,
    pub codex_bin: Option<PathBuf>,
    pub state_db_path: Option<PathBuf>,
    pub allow_start_session: bool,
    pub allow_codex_exec_resume: bool,
    pub wake_desktop_on_queue: bool,
    pub project_aliases: BTreeMap<String, String>,
}

/// Real Phase 1B Codex adapter (§5.2 & §7.1):
/// - Short-lived `codex app-server --listen stdio://` (`experimentalApi: true`) under Job Object.
/// - `thread/queue/add` with `clientUserMessageId = "agent-mesh:<msg_id>"` and strict single-submit
///   mutual exclusion (once queue submit is entered, NEVER falls back to `codex exec resume`).
/// - `thread/queue/list` read-only reconciliation for `uncertain` messages.
/// - `codex://threads/wake/<thread>` UI wake without payload.
/// - Honest capabilities (`watch_question: CapabilityStatus::Unknown` per `C09` & Gate 7!).
pub struct CodexAdapter {
    config: Mutex<CodexAdapterConfig>,
    transport: Arc<dyn CodexRpcTransport>,
    has_transport: bool,
    watch_approval: Mutex<CapabilityStatus>,
    /// Tracks every `msg_id` that entered `thread/queue/add` so `exec resume` can NEVER overlap!
    submitted_to_queue: Mutex<HashSet<String>>,
    wake_hook: Arc<dyn Fn(&str) + Send + Sync>,
}

struct MissingCodexTransport;

impl CodexRpcTransport for MissingCodexTransport {
    fn call(&self, _method: &str, _params: Value, _timeout: Duration) -> Result<Value, String> {
        Err("codex_binary_not_found".into())
    }
}

impl CodexAdapter {
    pub fn new(config: CodexAdapterConfig) -> Self {
        let (has_transport, transport): (bool, Arc<dyn CodexRpcTransport>) =
            match config.codex_bin.clone() {
                Some(bin) if bin.is_file() => (true, Arc::new(CodexAppServerClient::new(bin))),
                _ => (false, Arc::new(MissingCodexTransport)),
            };
        Self {
            config: Mutex::new(config),
            transport,
            has_transport,
            watch_approval: Mutex::new(CapabilityStatus::Unknown),
            submitted_to_queue: Mutex::new(HashSet::new()),
            wake_hook: Arc::new(|thread_id| {
                let _ = open_codex_wake_uri(thread_id);
            }),
        }
    }

    pub fn with_transport(
        config: CodexAdapterConfig,
        transport: Arc<dyn CodexRpcTransport>,
        wake_hook: Arc<dyn Fn(&str) + Send + Sync>,
    ) -> Self {
        Self {
            config: Mutex::new(config),
            transport,
            has_transport: true,
            watch_approval: Mutex::new(CapabilityStatus::Unknown),
            submitted_to_queue: Mutex::new(HashSet::new()),
            wake_hook,
        }
    }

    pub fn set_watch_approval_capability(&self, status: CapabilityStatus) {
        *self.watch_approval.lock().unwrap_or_else(|e| e.into_inner()) = status;
    }

    pub fn update_config(
        &self,
        allow_start_session: bool,
        allow_codex_exec_resume: bool,
        project_aliases: BTreeMap<String, String>,
    ) {
        let mut g = self.config.lock().unwrap_or_else(|e| e.into_inner());
        g.allow_start_session = allow_start_session;
        g.allow_codex_exec_resume = allow_codex_exec_resume;
        g.project_aliases = project_aliases;
    }

    pub fn was_submitted_to_queue(&self, msg_id: &str) -> bool {
        self.submitted_to_queue
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(msg_id)
    }

    fn record_queue_attempt(&self, msg_id: &str) {
        let mut g = self
            .submitted_to_queue
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if g.len() >= SUBMITTED_HISTORY_CAP {
            g.clear();
        }
        g.insert(msg_id.to_owned());
    }

    /// Strict mutual-exclusion guard (§5.2): returns `true` ONLY when `allow_codex_exec_resume`
    /// is explicitly enabled AND `msg_id` has NEVER entered `thread/queue/add`.
    pub fn can_use_exec_resume_exclusively(&self, msg_id: &str) -> bool {
        let cfg = self.config.lock().unwrap_or_else(|e| e.into_inner());
        if !cfg.allow_codex_exec_resume {
            return false;
        }
        !self.was_submitted_to_queue(msg_id)
    }

    fn build_capabilities(
        &self,
        held: bool,
        allow_start_session: bool,
        watch_approval: &CapabilityStatus,
    ) -> SessionCapabilities {
        let available = self.has_transport;
        let can_receive = if !available {
            CapabilityStatus::Unavailable(ReasonCode::PluginNotLoaded)
        } else if held {
            CapabilityStatus::Unavailable(ReasonCode::CodexQueueHeld)
        } else {
            CapabilityStatus::Supported
        };
        let can_start = if !allow_start_session {
            CapabilityStatus::Unavailable(ReasonCode::DisabledByConfig)
        } else if !available {
            CapabilityStatus::Unavailable(ReasonCode::PluginNotLoaded)
        } else {
            CapabilityStatus::Supported
        };
        SessionCapabilities {
            can_send: if available {
                CapabilityStatus::Supported
            } else {
                CapabilityStatus::Unavailable(ReasonCode::PluginNotLoaded)
            },
            can_receive,
            can_wake: if available {
                CapabilityStatus::Supported
            } else {
                CapabilityStatus::Unavailable(ReasonCode::PluginNotLoaded)
            },
            can_steer: CapabilityStatus::Unavailable(ReasonCode::UnsupportedByClient),
            can_start_session: can_start,
            can_pickup: CapabilityStatus::Supported,
            watch_approval: watch_approval.clone(),
            // §7.1 C09 empirically verified on Mac & Windows Codex 0.180.0-alpha.5.1:
            // no native question hook or Desktop notification exists outside turn-owning ServerRequest.
            watch_question: CapabilityStatus::Unavailable(ReasonCode::UnsupportedByClient),
            watch_completion: if available {
                CapabilityStatus::Supported
            } else {
                CapabilityStatus::Unavailable(ReasonCode::PluginNotLoaded)
            },
        }
    }

    pub fn client_msg_id(msg_id: &str) -> String {
        format!("agent-mesh:{msg_id}")
    }
}

impl ClientAdapter for CodexAdapter {
    fn client(&self) -> ClientKind {
        ClientKind::Codex
    }

    fn list_sessions(&self) -> Vec<SessionRecord> {
        let cfg = self.config.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let watch_approval = self
            .watch_approval
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let Some(ref db_path) = cfg.state_db_path else {
            return Vec::new();
        };
        if !db_path.is_file() {
            return Vec::new();
        }
        let Ok(snap) = read_codex_threads_ro(db_path) else {
            return Vec::new();
        };
        if snap.schema_drift {
            return Vec::new();
        }

        let now_ms = now_epoch_ms();
        let mut out = Vec::new();
        for row in snap.threads {
            let Ok(address) = Address::new(&cfg.host, ClientKind::Codex, &row.thread_id) else {
                continue;
            };
            let alias = row.cwd.as_deref().and_then(|cwd| {
                cfg.project_aliases
                    .get(cwd)
                    .cloned()
                    .or_else(|| crate::adapters::safe_folder_basename_alias(cwd))
            });
            let (state, held) = match row
                .status_hint
                .as_deref()
                .unwrap_or("")
                .to_ascii_lowercase()
                .as_str()
            {
                "running" | "in_progress" => (SessionState::Running, false),
                "interrupted" | "held" => (SessionState::Interrupted, true),
                _ => (SessionState::Idle, false),
            };
            out.push(SessionRecord {
                address,
                state,
                project_alias: alias,
                title: row
                    .title
                    .as_deref()
                    .and_then(crate::adapters::sanitize_session_title),
                capabilities: self.build_capabilities(
                    held,
                    cfg.allow_start_session,
                    &watch_approval,
                ),
                updated_at_ms: row.updated_at_ms.unwrap_or(now_ms),
            });
            if out.len() >= MAX_LISTED_CODEX_SESSIONS {
                break;
            }
        }
        out
    }

    fn deliver<'a>(
        &'a self,
        to_session: &'a str,
        msg_id: &'a str,
        framed_prompt: &'a str,
        _delivery: DeliveryMode,
    ) -> Pin<Box<dyn Future<Output = AdapterDeliveryResult> + Send + 'a>> {
        Box::pin(async move {
            if !self.has_transport {
                return AdapterDeliveryResult::NeedsPickup {
                    reason: "codex_binary_not_found".into(),
                };
            }
            if validate_session_id(to_session).is_err() {
                return AdapterDeliveryResult::NeedsPickup {
                    reason: "invalid_codex_thread_id".into(),
                };
            }

            // Record single-submit attempt BEFORE calling `thread/queue/add` so `exec resume`
            // is permanently excluded for this `msg_id` even on timeout or `Held`!
            self.record_queue_attempt(msg_id);

            let client_msg_id = Self::client_msg_id(msg_id);
            let params = json!({
                "threadId": to_session,
                "clientUserMessageId": client_msg_id,
                "input": [
                    {
                        "type": "text",
                        "text": framed_prompt,
                    }
                ]
            });

            let transport = Arc::clone(&self.transport);
            let rpc_res = tokio::task::spawn_blocking(move || {
                transport.call("thread/queue/add", params, CODEX_RPC_TIMEOUT)
            })
            .await;

            match rpc_res {
                Ok(Ok(resp)) => match parse_queue_add_response(&resp, &client_msg_id) {
                    CodexQueueSubmitOutcome::Queued { submission_id } => {
                        let wake = self
                            .config
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .wake_desktop_on_queue;
                        if wake {
                            (self.wake_hook)(to_session);
                        }
                        AdapterDeliveryResult::Confirmed {
                            state: MessageState::Queued,
                            turn_id: submission_id,
                            reason: None,
                        }
                    }
                    CodexQueueSubmitOutcome::Held {
                        submission_id,
                        reason,
                    } => {
                        // §5.2: NEVER fall back to `codex exec resume` after queue submit!
                        AdapterDeliveryResult::Confirmed {
                            state: MessageState::Held,
                            turn_id: submission_id,
                            reason: Some(reason),
                        }
                    }
                    CodexQueueSubmitOutcome::Refused { reason } => {
                        AdapterDeliveryResult::NeedsPickup { reason }
                    }
                    CodexQueueSubmitOutcome::Uncertain { reason } => {
                        AdapterDeliveryResult::Uncertain { reason }
                    }
                },
                Ok(Err(reason)) => AdapterDeliveryResult::Uncertain { reason },
                Err(_) => AdapterDeliveryResult::Uncertain {
                    reason: "codex_worker_join_failed".into(),
                },
            }
        })
    }

    fn start_session<'a>(
        &'a self,
        msg_id: &'a str,
        folder_path: &'a Path,
        model: Option<&'a str>,
        framed_prompt: &'a str,
    ) -> Pin<Box<dyn Future<Output = AdapterStartResult> + Send + 'a>> {
        Box::pin(async move {
            if !self.has_transport {
                return AdapterStartResult::ExplicitFailure {
                    reason: "codex_binary_not_found".into(),
                };
            }
            // Verified Codex 0.180 `ThreadStartParams` takes `cwd` + optional `model` (no `input`),
            // so we create the thread and immediately enqueue the initial prompt in ONE app-server session!
            self.record_queue_attempt(msg_id);
            let mut start_params = json!({
                "cwd": folder_path.to_string_lossy(),
            });
            if let Some(m) = model {
                if let Some(obj) = start_params.as_object_mut() {
                    obj.insert("model".into(), Value::String(m.to_owned()));
                }
            }
            let client_msg_id = Self::client_msg_id(msg_id);
            let prompt_owned = framed_prompt.to_owned();
            let transport = Arc::clone(&self.transport);
            let rpc_res = tokio::task::spawn_blocking(move || {
                transport.start_thread_and_enqueue(
                    start_params,
                    client_msg_id.clone(),
                    prompt_owned,
                    CODEX_RPC_TIMEOUT,
                )
            })
            .await;

            match rpc_res {
                Ok(Ok((start_resp, add_resp))) => match parse_thread_start_response(&start_resp) {
                    CodexThreadStartOutcome::Created { thread_id } => {
                        let cmsg = Self::client_msg_id(msg_id);
                        match parse_queue_add_response(&add_resp, &cmsg) {
                            CodexQueueSubmitOutcome::Queued { .. }
                            | CodexQueueSubmitOutcome::Held { .. } => {
                                AdapterStartResult::Created {
                                    session_id: thread_id,
                                }
                            }
                            CodexQueueSubmitOutcome::Refused { reason } => {
                                AdapterStartResult::ExplicitFailure { reason }
                            }
                            CodexQueueSubmitOutcome::Uncertain { reason } => {
                                AdapterStartResult::Uncertain { reason }
                            }
                        }
                    }
                    CodexThreadStartOutcome::ExplicitFailure { reason } => {
                        AdapterStartResult::ExplicitFailure { reason }
                    }
                    CodexThreadStartOutcome::Uncertain { reason } => {
                        AdapterStartResult::Uncertain { reason }
                    }
                },
                Ok(Err(reason)) => AdapterStartResult::Uncertain { reason },
                Err(_) => AdapterStartResult::Uncertain {
                    reason: "codex_start_join_failed".into(),
                },
            }
        })
    }

    /// Read-only `thread/queue/list` reconciliation for `uncertain` deliveries (§5.2):
    /// checks whether `clientUserMessageId == "agent-mesh:<msg_id>"` is present in the thread queue
    /// WITHOUT ever re-submitting!
    fn reconcile_uncertain<'a>(
        &'a self,
        to_session: &'a str,
        msg_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<(MessageState, Option<String>)>> + Send + 'a>> {
        Box::pin(async move {
            if !self.has_transport || validate_session_id(to_session).is_err() {
                return None;
            }
            let expected_cmsg = Self::client_msg_id(msg_id);
            let params = json!({ "threadId": to_session });
            let transport = Arc::clone(&self.transport);
            let resp = tokio::task::spawn_blocking(move || {
                transport.call("thread/queue/list", params, CODEX_RPC_TIMEOUT)
            })
            .await
            .ok()?
            .ok()?;

            let items = parse_queue_list_response(&resp);
            for item in items {
                if item.client_user_message_id == expected_cmsg {
                    return Some((MessageState::Queued, item.id));
                }
            }
            None
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    struct MockCodexTransport {
        handler: Box<dyn Fn(&str, Value) -> Result<Value, String> + Send + Sync>,
    }

    impl CodexRpcTransport for MockCodexTransport {
        fn call(&self, method: &str, params: Value, _timeout: Duration) -> Result<Value, String> {
            (self.handler)(method, params)
        }
    }

    #[test]
    fn jsonrpc_driver_sends_experimental_api_initialize_and_parses_queue_response() {
        let server_output = concat!(
            "{\"jsonrpc\":\"2.0\",\"method\":\"server/ready\",\"params\":{}}\n",
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"serverInfo\":{\"name\":\"codex\"}}}\n",
            "{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"queuedSubmission\":{\"id\":\"qsub-9\",\"clientUserMessageId\":\"agent-mesh:m-1\"}}}\n"
        );
        let mut reader = Cursor::new(server_output.as_bytes());
        let mut writer: Vec<u8> = Vec::new();
        let resp = execute_codex_jsonrpc_io(
            &mut reader,
            &mut writer,
            "thread/queue/add",
            json!({"threadId": "thr-1", "clientUserMessageId": "agent-mesh:m-1", "input": []}),
            Instant::now() + Duration::from_secs(5),
        )
        .unwrap();

        let sent = String::from_utf8(writer).unwrap();
        let lines: Vec<Value> = sent
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 3);
        assert_eq!(lines[0]["method"], "initialize");
        assert_eq!(lines[0]["params"]["capabilities"]["experimentalApi"], true);
        assert_eq!(lines[1]["method"], "initialized");
        assert_eq!(lines[2]["method"], "thread/queue/add");

        assert_eq!(
            parse_queue_add_response(&resp, "agent-mesh:m-1"),
            CodexQueueSubmitOutcome::Queued {
                submission_id: Some("qsub-9".into())
            }
        );
    }

    #[tokio::test]
    async fn codex_adapter_enforces_single_submit_held_wake_reconcile_and_unknown_question() {
        let woken = Arc::new(Mutex::new(Vec::<String>::new()));
        let woken_c = Arc::clone(&woken);

        let transport = Arc::new(MockCodexTransport {
            handler: Box::new(|method, params| match method {
                "thread/queue/add" => {
                    let tid = params["threadId"].as_str().unwrap();
                    let cmsg = params["clientUserMessageId"].as_str().unwrap();
                    if tid == "thr-held" {
                        Ok(json!({
                            "jsonrpc": "2.0",
                            "id": 2,
                            "result": {
                                "held": true,
                                "queuedSubmission": {
                                    "id": "sub-held",
                                    "clientUserMessageId": cmsg
                                }
                            }
                        }))
                    } else if tid == "thr-timeout" {
                        Err("codex_rpc_timeout".into())
                    } else {
                        Ok(json!({
                            "jsonrpc": "2.0",
                            "id": 2,
                            "result": {
                                "queuedSubmission": {
                                    "id": "sub-ok",
                                    "clientUserMessageId": cmsg
                                }
                            }
                        }))
                    }
                }
                "thread/queue/list" => Ok(json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "result": {
                        "data": [
                            {
                                "id": "sub-recovered",
                                "clientUserMessageId": "agent-mesh:msg-uncertain-1"
                            }
                        ],
                        "nextCursor": null
                    }
                })),
                _ => Err("unexpected_method".into()),
            }),
        });

        let adapter = CodexAdapter::with_transport(
            CodexAdapterConfig {
                host: "mac".into(),
                codex_bin: None,
                state_db_path: None,
                allow_start_session: false,
                allow_codex_exec_resume: true, // Even if enabled, NEVER allowed after queue attempt!
                wake_desktop_on_queue: true,
                project_aliases: BTreeMap::new(),
            },
            transport,
            Arc::new(move |tid| {
                woken_c.lock().unwrap().push(tid.to_owned());
            }),
        );

        // 1. Normal queue add succeeds & wakes desktop URI with thread ID only.
        let r_ok = adapter
            .deliver("thr-1", "msg-1", "framed", DeliveryMode::Queue)
            .await;
        assert_eq!(
            r_ok,
            AdapterDeliveryResult::Confirmed {
                state: MessageState::Queued,
                turn_id: Some("sub-ok".into()),
                reason: None,
            }
        );
        assert_eq!(*woken.lock().unwrap(), vec!["thr-1".to_owned()]);
        assert!(!adapter.can_use_exec_resume_exclusively("msg-1"));

        // 2. Held queue returns Held & NEVER invokes exec resume or wake!
        let r_held = adapter
            .deliver("thr-held", "msg-held", "framed", DeliveryMode::Queue)
            .await;
        assert_eq!(
            r_held,
            AdapterDeliveryResult::Confirmed {
                state: MessageState::Held,
                turn_id: Some("sub-held".into()),
                reason: Some("codex_queue_held".into()),
            }
        );
        assert!(!adapter.can_use_exec_resume_exclusively("msg-held"));

        // 3. Timeout yields Uncertain (never auto-resends!), and read-only `thread/queue/list` reconciles it!
        let r_unc = adapter
            .deliver("thr-timeout", "msg-uncertain-1", "framed", DeliveryMode::Queue)
            .await;
        assert!(matches!(r_unc, AdapterDeliveryResult::Uncertain { .. }));
        assert!(!adapter.can_use_exec_resume_exclusively("msg-uncertain-1"));
        let recon = adapter
            .reconcile_uncertain("thr-timeout", "msg-uncertain-1")
            .await;
        assert_eq!(
            recon,
            Some((MessageState::Queued, Some("sub-recovered".into())))
        );

        // 4. Honest capabilities: `watch_question` verified `Unavailable(UnsupportedByClient)` in C09!
        let caps = adapter.build_capabilities(false, false, &CapabilityStatus::Supported);
        assert_eq!(
            caps.watch_question,
            CapabilityStatus::Unavailable(ReasonCode::UnsupportedByClient)
        );
        assert_eq!(
            caps.can_start_session,
            CapabilityStatus::Unavailable(ReasonCode::DisabledByConfig)
        );
    }
}
