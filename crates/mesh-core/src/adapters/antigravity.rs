use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mesh_platform::{
    default_antigravity_agentapi_wrapper_path, default_antigravity_language_server_candidates,
    run_managed_command,
};
use mesh_protocol::{
    validate_session_id, Address, CapabilityStatus, ClientKind, DeliveryMode, MessageState,
    ReasonCode, SessionCapabilities, SessionRecord, SessionState,
};
use mesh_store::read_antigravity_summaries_ro;
use mesh_watch::decode_antigravity_raw_summary;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::{oneshot, Notify};
use uuid::Uuid;

use crate::inbox::now_epoch_ms;
use crate::router::{AdapterDeliveryResult, AdapterStartResult, ClientAdapter};

pub const SIDECAR_TTL_MS: i64 = 45_000;
const AGENTAPI_EXEC_TIMEOUT: Duration = Duration::from_secs(15);
const CONVERSATION_HTTP_TIMEOUT: Duration = Duration::from_secs(5);
const SIDECAR_DISPATCH_TIMEOUT: Duration = Duration::from_secs(25);
const MAX_AGENTAPI_OUTPUT_BYTES: usize = 512 * 1024;
const MAX_LISTED_ANTIGRAVITY_SESSIONS: usize = 30;

const CONVERSATION_SERVICE_PREFIXES: [&str; 4] = [
    "/product.v1.ConversationService",
    "/exa.language_server_pb.ConversationService",
    "/antigravity.conversations.v1.ConversationService",
    "/ConversationService",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AntigravityHostFlavor {
    App,
    Cli,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AntigravityConversationSummary {
    pub conversation_id: String,
    #[serde(default)]
    pub project_id: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub step_count: u32,
    #[serde(default)]
    pub update_time: Option<String>,
    #[serde(default)]
    pub parent_conversation_id: Option<String>,
    #[serde(default)]
    pub run_state: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
}

impl AntigravityConversationSummary {
    /// Phase 0 Finding 1 (`A02`): 0-turn empty conversations (`step_count == 0 && update_time.is_none()`)
    /// cannot be woken by `agentapi send-message` and MUST be marked `ConversationUninitialized`.
    pub fn is_initialized(&self) -> bool {
        self.step_count > 0
            || self
                .update_time
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty())
    }

    pub fn is_top_level(&self) -> bool {
        self.parent_conversation_id
            .as_deref()
            .is_none_or(|p| p.trim().is_empty())
    }

    pub fn session_state(&self) -> SessionState {
        match self.run_state.as_deref().unwrap_or("") {
            "RUN_STATE_RUNNING" | "RUNNING" | "running" => SessionState::Running,
            "RUN_STATE_WAITING" | "WAITING" | "waiting" => {
                SessionState::WaitingApproval(mesh_protocol::ApprovalKind::Generic)
            }
            "RUN_STATE_INTERRUPTED" | "INTERRUPTED" => SessionState::Interrupted,
            _ => SessionState::Idle,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SidecarRegistration {
    pub host_instance_id: String,
    #[serde(default)]
    pub project_ids: Vec<String>,
    #[serde(default)]
    pub conversations: Vec<AntigravityConversationSummary>,
    #[serde(default)]
    pub language_server_ready: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SidecarCommand {
    SendMessage {
        command_id: String,
        conversation_id: String,
        framed_prompt: String,
    },
    CreateConversation {
        command_id: String,
        msg_id: String,
        project_id: String,
        model: Option<String>,
        framed_prompt: String,
    },
    ListConversations {
        command_id: String,
    },
    GetConversation {
        command_id: String,
        conversation_id: String,
    },
}

impl SidecarCommand {
    pub fn command_id(&self) -> &str {
        match self {
            Self::SendMessage { command_id, .. }
            | Self::CreateConversation { command_id, .. }
            | Self::ListConversations { command_id }
            | Self::GetConversation { command_id, .. } => command_id,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SidecarCommandResult {
    Delivered {
        state: MessageState,
        turn_id: Option<String>,
        reason: Option<String>,
    },
    Created {
        session_id: String,
    },
    Conversations {
        items: Vec<AntigravityConversationSummary>,
    },
    Conversation {
        item: Option<AntigravityConversationSummary>,
    },
    ExplicitFailure {
        reason: String,
    },
    Uncertain {
        reason: String,
    },
}

struct SidecarEntry {
    host_instance_id: String,
    project_ids: Vec<String>,
    conversations: Vec<AntigravityConversationSummary>,
    language_server_ready: bool,
    last_seen_ms: i64,
    pending_commands: VecDeque<SidecarCommand>,
    notify: Arc<Notify>,
}

struct RegistryInner {
    sidecars: HashMap<String, SidecarEntry>,
    /// Keyed by `command_id` -> `(owning_host_instance_id, completion_tx)`.
    in_flight: HashMap<String, (String, oneshot::Sender<SidecarCommandResult>)>,
}

/// Multi-sidecar registry (§2.2 & §5.1):
/// - Deduplicates re-registrations by `host_instance_id`.
/// - Routes commands strictly to the live Sidecar owning the target conversation/project.
/// - Holds its internal `Mutex` ONLY for microsecond map updates, NEVER across I/O or `.await`.
#[derive(Clone)]
pub struct SidecarRegistry {
    inner: Arc<Mutex<RegistryInner>>,
}

impl Default for SidecarRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl SidecarRegistry {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(RegistryInner {
                sidecars: HashMap::new(),
                in_flight: HashMap::new(),
            })),
        }
    }

    /// Registers or refreshes a Sidecar keyed by `host_instance_id` (prevents duplicate entries on reconnect)
    /// and prunes long-expired sidecars to bound memory.
    pub fn register(&self, reg: SidecarRegistration, now_ms: i64) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let prune_cutoff = SIDECAR_TTL_MS.saturating_mul(2);
        g.sidecars.retain(|id, e| {
            id == &reg.host_instance_id || now_ms.saturating_sub(e.last_seen_ms) <= prune_cutoff
        });
        let top_convs: Vec<AntigravityConversationSummary> = reg
            .conversations
            .into_iter()
            .filter(|c| c.is_top_level() && validate_session_id(&c.conversation_id).is_ok())
            .collect();
        if let Some(existing) = g.sidecars.get_mut(&reg.host_instance_id) {
            existing.project_ids = reg.project_ids;
            existing.conversations = top_convs;
            existing.language_server_ready = reg.language_server_ready;
            existing.last_seen_ms = now_ms;
        } else {
            g.sidecars.insert(
                reg.host_instance_id.clone(),
                SidecarEntry {
                    host_instance_id: reg.host_instance_id,
                    project_ids: reg.project_ids,
                    conversations: top_convs,
                    language_server_ready: reg.language_server_ready,
                    last_seen_ms: now_ms,
                    pending_commands: VecDeque::new(),
                    notify: Arc::new(Notify::new()),
                },
            );
        }
    }

    pub fn heartbeat(
        &self,
        host_instance_id: &str,
        conversations: Option<Vec<AntigravityConversationSummary>>,
        now_ms: i64,
    ) -> bool {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = g.sidecars.get_mut(host_instance_id) else {
            return false;
        };
        entry.last_seen_ms = now_ms;
        if let Some(convs) = conversations {
            entry.conversations = convs
                .into_iter()
                .filter(|c| c.is_top_level() && validate_session_id(&c.conversation_id).is_ok())
                .collect();
        }
        true
    }

    pub fn unregister(&self, host_instance_id: &str) -> bool {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.sidecars.remove(host_instance_id).is_some()
    }

    pub fn live_sidecar_count(&self, now_ms: i64) -> usize {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.sidecars
            .values()
            .filter(|e| now_ms.saturating_sub(e.last_seen_ms) <= SIDECAR_TTL_MS)
            .count()
    }

    /// Returns `true` iff exactly one live Sidecar is connected and has a verified direct
    /// `language_server` binary. Matches `resolve_owner_for_conversation`'s single-sidecar
    /// cross-project routing invariant so App DB conversations remain `can_receive = Supported`
    /// even when an Antigravity App-launched Sidecar's `ListConversations` is scoped to its own project.
    pub fn has_single_ready_sidecar(&self, now_ms: i64) -> bool {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let live: Vec<&SidecarEntry> = g
            .sidecars
            .values()
            .filter(|e| now_ms.saturating_sub(e.last_seen_ms) <= SIDECAR_TTL_MS)
            .collect();
        live.len() == 1 && live[0].language_server_ready
    }

    /// Lists all cached top-level App conversations across currently live Sidecars.
    pub fn list_live_conversations(
        &self,
        now_ms: i64,
    ) -> Vec<(String, bool, AntigravityConversationSummary)> {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut out = Vec::new();
        for entry in g.sidecars.values() {
            if now_ms.saturating_sub(entry.last_seen_ms) > SIDECAR_TTL_MS {
                continue;
            }
            for c in &entry.conversations {
                out.push((
                    entry.host_instance_id.clone(),
                    entry.language_server_ready,
                    c.clone(),
                ));
            }
        }
        out
    }

    /// Resolves the unique live Sidecar owning `conversation_id`.
    /// Returns `Ok((host_instance_id, Option<AntigravityConversationSummary>))`,
    /// or `Err(reason)` if offline or ambiguous across multiple sidecars.
    pub fn resolve_owner_for_conversation(
        &self,
        conversation_id: &str,
        now_ms: i64,
    ) -> Result<(String, Option<AntigravityConversationSummary>), &'static str> {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let live: Vec<&SidecarEntry> = g
            .sidecars
            .values()
            .filter(|e| now_ms.saturating_sub(e.last_seen_ms) <= SIDECAR_TTL_MS)
            .collect();
        if live.is_empty() {
            return Err("sidecar_offline");
        }
        let mut owners: Vec<(&SidecarEntry, AntigravityConversationSummary)> = Vec::new();
        for entry in &live {
            if let Some(conv) = entry
                .conversations
                .iter()
                .find(|c| c.conversation_id == conversation_id)
            {
                owners.push((*entry, conv.clone()));
            }
        }
        match owners.len() {
            1 => Ok((owners[0].0.host_instance_id.clone(), Some(owners[0].1.clone()))),
            n if n > 1 => Err("sidecar_conversation_ambiguous"),
            _ => {
                // If only a single live Sidecar instance exists, allow routing to it;
                // if multiple live Sidecars exist with no explicit owner, refuse conservatively!
                if live.len() == 1 {
                    Ok((live[0].host_instance_id.clone(), None))
                } else {
                    Err("sidecar_owner_ambiguous")
                }
            }
        }
    }

    pub fn resolve_owner_for_project(
        &self,
        project_hint: &str,
        now_ms: i64,
    ) -> Result<String, &'static str> {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let live: Vec<&SidecarEntry> = g
            .sidecars
            .values()
            .filter(|e| now_ms.saturating_sub(e.last_seen_ms) <= SIDECAR_TTL_MS)
            .collect();
        if live.is_empty() {
            return Err("sidecar_offline");
        }
        let matching: Vec<&SidecarEntry> = live
            .iter()
            .copied()
            .filter(|e| e.project_ids.iter().any(|p| p == project_hint))
            .collect();
        if matching.len() == 1 {
            return Ok(matching[0].host_instance_id.clone());
        }
        if matching.len() > 1 {
            return Err("sidecar_project_ambiguous");
        }
        if live.len() == 1 {
            Ok(live[0].host_instance_id.clone())
        } else {
            Err("sidecar_project_owner_unknown")
        }
    }

    /// Long-poll endpoint called by `agent-mesh agy-sidecar` to receive the next downlink command.
    pub async fn poll_command(
        &self,
        host_instance_id: &str,
        wait: Duration,
        now_ms: i64,
    ) -> Result<Option<SidecarCommand>, &'static str> {
        let notify = {
            let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let Some(entry) = g.sidecars.get_mut(host_instance_id) else {
                return Err("sidecar_not_registered");
            };
            entry.last_seen_ms = now_ms;
            if let Some(cmd) = entry.pending_commands.pop_front() {
                return Ok(Some(cmd));
            }
            Arc::clone(&entry.notify)
        };

        let notified = notify.notified();
        // Re-check after creating notified future to eliminate lost wakeup!
        {
            let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = g.sidecars.get_mut(host_instance_id) {
                if let Some(cmd) = entry.pending_commands.pop_front() {
                    return Ok(Some(cmd));
                }
            } else {
                return Err("sidecar_not_registered");
            }
        }

        let _ = tokio::time::timeout(wait, notified).await;
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = g.sidecars.get_mut(host_instance_id) else {
            return Err("sidecar_not_registered");
        };
        entry.last_seen_ms = now_epoch_ms();
        Ok(entry.pending_commands.pop_front())
    }

    /// Called by Sidecar IPC `sidecar_command_result` to complete an in-flight command.
    /// Verifies `host_instance_id` matches the Sidecar that owns `command_id`!
    pub fn complete_command(
        &self,
        host_instance_id: &str,
        command_id: &str,
        result: SidecarCommandResult,
        now_ms: i64,
    ) -> bool {
        let sender = {
            let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = g.sidecars.get_mut(host_instance_id) {
                entry.last_seen_ms = now_ms;
            }
            match g.in_flight.get(command_id) {
                Some((owner, _)) if owner == host_instance_id => {
                    g.in_flight.remove(command_id).map(|(_, tx)| tx)
                }
                _ => None,
            }
        };
        if let Some(tx) = sender {
            let _ = tx.send(result);
            true
        } else {
            false
        }
    }

    /// Dispatches a downlink command to a specific Sidecar and awaits its bounded result.
    /// If timeout occurs before the Sidecar ever dequeued the command, removes it atomically from
    /// `pending_commands` and returns `Err("sidecar_command_not_dispatched")` so it NEVER executes late!
    pub async fn dispatch_command(
        &self,
        host_instance_id: &str,
        command: SidecarCommand,
        timeout: Duration,
    ) -> Result<SidecarCommandResult, &'static str> {
        let cmd_id = command.command_id().to_owned();
        let (tx, rx) = oneshot::channel();
        let notify = {
            let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let Some(entry) = g.sidecars.get_mut(host_instance_id) else {
                return Err("sidecar_offline");
            };
            entry.pending_commands.push_back(command);
            let n = Arc::clone(&entry.notify);
            g.in_flight
                .insert(cmd_id.clone(), (host_instance_id.to_owned(), tx));
            n
        };
        notify.notify_one();

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(res)) => Ok(res),
            Ok(Err(_)) => Err("sidecar_disconnected"),
            Err(_) => {
                let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                g.in_flight.remove(&cmd_id);
                let mut removed_before_pickup = false;
                if let Some(entry) = g.sidecars.get_mut(host_instance_id) {
                    let before = entry.pending_commands.len();
                    entry.pending_commands.retain(|c| c.command_id() != cmd_id);
                    removed_before_pickup = entry.pending_commands.len() < before;
                }
                if removed_before_pickup {
                    Err("sidecar_command_not_dispatched")
                } else {
                    Err("sidecar_command_timeout")
                }
            }
        }
    }
}

/// Checks whether a path is a forbidden Windows batch/cmd script (Phase 0 Finding 1 / D-03).
fn is_forbidden_shell_batch(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("bat") || ext.eq_ignore_ascii_case("cmd"))
}

/// Extracts the underlying `language_server` / `language_server.exe` binary path from
/// `~/.gemini/antigravity/bin/agentapi` (sh) or `~\.gemini\antigravity\bin\agentapi.bat` (bat),
/// strictly refusing `.bat`/`.cmd` execution targets!
pub fn parse_language_server_from_wrapper(wrapper_content: &str) -> Option<PathBuf> {
    for raw_line in wrapper_content.lines() {
        let line = raw_line.trim();
        if line.is_empty()
            || line.starts_with('#')
            || line.starts_with("::")
            || line.to_ascii_lowercase().starts_with("rem ")
            || line.eq_ignore_ascii_case("@echo off")
        {
            continue;
        }
        let cleaned = line
            .strip_prefix('@')
            .unwrap_or(line)
            .trim()
            .strip_prefix("exec ")
            .unwrap_or(line.strip_prefix('@').unwrap_or(line).trim())
            .trim();

        // Extract quoted or unquoted path token containing `language_server`.
        if let Some(after_q) = cleaned.strip_prefix('"') {
            if let Some(end_q) = after_q.find('"') {
                let candidate = PathBuf::from(&after_q[..end_q]);
                if candidate
                    .to_string_lossy()
                    .to_ascii_lowercase()
                    .contains("language_server")
                    && !is_forbidden_shell_batch(&candidate)
                {
                    return Some(candidate);
                }
            }
        } else if let Some(after_q) = cleaned.strip_prefix('\'') {
            if let Some(end_q) = after_q.find('\'') {
                let candidate = PathBuf::from(&after_q[..end_q]);
                if candidate
                    .to_string_lossy()
                    .to_ascii_lowercase()
                    .contains("language_server")
                    && !is_forbidden_shell_batch(&candidate)
                {
                    return Some(candidate);
                }
            }
        } else {
            let token = cleaned.split_whitespace().next().unwrap_or("");
            if token.to_ascii_lowercase().contains("language_server") {
                let candidate = PathBuf::from(token);
                if !is_forbidden_shell_batch(&candidate) {
                    return Some(candidate);
                }
            }
        }
    }
    None
}

/// Reads at most 64 KiB of a candidate wrapper script so native 100 MB+ binaries
/// are never loaded into RAM when probing for `language_server` wrapper paths (Round 2 P2-3).
fn read_text_wrapper_bounded(path: &Path) -> Option<String> {
    let meta = std::fs::metadata(path).ok()?;
    if !meta.is_file() || meta.len() > 64 * 1024 {
        return None;
    }
    std::fs::read_to_string(path).ok()
}

/// Resolves the direct `language_server` / `language_server.exe` binary path (never `.bat`/`.cmd`).
pub fn resolve_language_server_binary(
    explicit_override: Option<&Path>,
    wrapper_override: Option<&Path>,
) -> Option<PathBuf> {
    if let Some(p) = explicit_override {
        if !is_forbidden_shell_batch(p) && p.is_file() {
            return Some(p.to_path_buf());
        }
    }
    // Check official Language Server injected env (`ANTIGRAVITY_AGENTAPI_EXE`) first,
    // rejecting `.bat`/`.cmd` wrappers and falling back to wrapper parsing if needed.
    for env_key in ["ANTIGRAVITY_AGENTAPI_EXE", "ANTIGRAVITY_LANGUAGE_SERVER_BIN"] {
        if let Some(env_bin) = std::env::var_os(env_key) {
            let p = PathBuf::from(env_bin);
            if p.is_file() {
                if !is_forbidden_shell_batch(&p) {
                    if let Some(content) = read_text_wrapper_bounded(&p) {
                        if let Some(extracted) = parse_language_server_from_wrapper(&content) {
                            if !is_forbidden_shell_batch(&extracted) && extracted.is_file() {
                                return Some(extracted);
                            }
                        }
                    }
                    return Some(p);
                } else if let Some(content) = read_text_wrapper_bounded(&p) {
                    if let Some(extracted) = parse_language_server_from_wrapper(&content) {
                        if !is_forbidden_shell_batch(&extracted) && extracted.is_file() {
                            return Some(extracted);
                        }
                    }
                }
            }
        }
    }
    let wrapper_path = wrapper_override
        .map(Path::to_path_buf)
        .or_else(default_antigravity_agentapi_wrapper_path);
    if let Some(wp) = wrapper_path {
        if let Some(content) = read_text_wrapper_bounded(&wp) {
            if let Some(extracted) = parse_language_server_from_wrapper(&content) {
                if !is_forbidden_shell_batch(&extracted) && extracted.is_file() {
                    return Some(extracted);
                }
            }
        }
    }
    default_antigravity_language_server_candidates()
        .into_iter()
        .find(|cand| !is_forbidden_shell_batch(cand) && cand.is_file())
}

#[derive(Clone)]
pub struct AntigravitySidecarConfig {
    pub ls_address: String,
    pub csrf_token: String,
    pub language_server_bin: Option<PathBuf>,
    pub service_prefix_override: Option<String>,
}

impl fmt::Debug for AntigravitySidecarConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AntigravitySidecarConfig")
            .field("ls_address", &"[REDACTED_LS_ADDR]")
            .field("csrf_token", &"[REDACTED]")
            .field("language_server_bin", &self.language_server_bin)
            .finish()
    }
}

/// Local executor running inside `agent-mesh agy-sidecar` (holds CSRF token solely in process memory).
pub struct AntigravityLocalExecutor {
    config: AntigravitySidecarConfig,
    http: reqwest::Client,
    detected_prefix: Mutex<Option<String>>,
}

impl fmt::Debug for AntigravityLocalExecutor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AntigravityLocalExecutor")
            .field("config", &self.config)
            .finish()
    }
}

impl AntigravityLocalExecutor {
    pub fn new(config: AntigravitySidecarConfig) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(CONVERSATION_HTTP_TIMEOUT)
            .build()
            .map_err(|_| "http_client_init_failed".to_owned())?;
        let detected_prefix = Mutex::new(config.service_prefix_override.clone());
        Ok(Self {
            config,
            http,
            detected_prefix,
        })
    }

    pub fn language_server_ready(&self) -> bool {
        self.config
            .language_server_bin
            .as_deref()
            .is_some_and(|p| !is_forbidden_shell_batch(p) && p.is_file())
    }

    fn base_ls_url(&self) -> String {
        let raw = self.config.ls_address.trim().trim_end_matches('/');
        if raw.starts_with("http://") || raw.starts_with("https://") {
            raw.to_owned()
        } else {
            format!("http://{raw}")
        }
    }

    fn active_prefix(&self) -> String {
        self.detected_prefix
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .unwrap_or_else(|| CONVERSATION_SERVICE_PREFIXES[0].to_owned())
    }

    /// Executes `language_server(.exe) agentapi send-message <conv_id> <framed_prompt>`:
    /// - NEVER passes `--as-user` (§5.1)
    /// - Strips `ANTIGRAVITY_PROJECT_ID` and `ANTIGRAVITY_CONVERSATION_ID` (cross-project wake!)
    /// - Keeps ONLY `ANTIGRAVITY_LS_ADDRESS` and `ANTIGRAVITY_CSRF_TOKEN`
    /// - Runs under `ChildProcessGuard` (Windows Job Object) with bounded timeout.
    pub async fn send_message(
        &self,
        conversation_id: &str,
        framed_prompt: &str,
    ) -> SidecarCommandResult {
        if validate_session_id(conversation_id).is_err() {
            return SidecarCommandResult::ExplicitFailure {
                reason: "invalid_conversation_id".into(),
            };
        }
        let Some(bin) = self.config.language_server_bin.clone() else {
            return SidecarCommandResult::ExplicitFailure {
                reason: "language_server_not_found".into(),
            };
        };
        if is_forbidden_shell_batch(&bin) {
            return SidecarCommandResult::ExplicitFailure {
                reason: "batch_wrapper_forbidden".into(),
            };
        }

        // Pre-flight verify target conversation exists, is top-level, and is initialized via
        // `ConversationService/GetConversation` because `agentapi send-message` exits 0 even on
        // nonexistent, archived, or CLI-only conversation IDs!
        match self.get_conversation(conversation_id).await {
            Ok(Some(conv)) => {
                if !conv.is_top_level() {
                    return SidecarCommandResult::ExplicitFailure {
                        reason: "subagent_target_forbidden".into(),
                    };
                }
                if !conv.is_initialized() {
                    return SidecarCommandResult::ExplicitFailure {
                        reason: "conversation_uninitialized".into(),
                    };
                }
            }
            Ok(None) => {
                return SidecarCommandResult::ExplicitFailure {
                    reason: "conversation_not_found".into(),
                };
            }
            Err(e) => {
                return SidecarCommandResult::ExplicitFailure { reason: e };
            }
        }

        let ls_addr = self.config.ls_address.clone();
        let csrf = self.config.csrf_token.clone();
        let conv = conversation_id.to_owned();
        let prompt = framed_prompt.to_owned();

        let res = tokio::task::spawn_blocking(move || {
            let args = vec![
                "agentapi".to_owned(),
                "send-message".to_owned(),
                conv,
                prompt,
            ];
            run_managed_command(
                &bin,
                &args,
                &[
                    ("ANTIGRAVITY_LS_ADDRESS", ls_addr.as_str()),
                    ("ANTIGRAVITY_CSRF_TOKEN", csrf.as_str()),
                ],
                &["ANTIGRAVITY_PROJECT_ID", "ANTIGRAVITY_CONVERSATION_ID"],
                AGENTAPI_EXEC_TIMEOUT,
                MAX_AGENTAPI_OUTPUT_BYTES,
            )
        })
        .await;

        match res {
            Ok(Ok(out)) if out.timed_out => SidecarCommandResult::Uncertain {
                reason: "agentapi_timeout".into(),
            },
            Ok(Ok(out)) if out.success => {
                let turn_id = serde_json::from_slice::<Value>(&out.stdout)
                    .ok()
                    .and_then(|v| {
                        v.pointer("/response/sendMessage/messageId")
                            .or_else(|| v.pointer("/response/sendMessage/turnId"))
                            .and_then(Value::as_str)
                            .map(str::to_owned)
                    });
                SidecarCommandResult::Delivered {
                    state: MessageState::Queued,
                    turn_id,
                    reason: None,
                }
            }
            Ok(Ok(out)) => {
                let stderr_lower = String::from_utf8_lossy(&out.stderr).to_ascii_lowercase();
                let reason = if stderr_lower.contains("permissiondenied")
                    || stderr_lower.contains("permission_denied")
                {
                    "agentapi_permission_denied"
                } else if stderr_lower.contains("notfound") || stderr_lower.contains("not_found") {
                    "agentapi_conversation_not_found"
                } else {
                    "agentapi_nonzero_exit"
                };
                SidecarCommandResult::ExplicitFailure {
                    reason: reason.into(),
                }
            }
            Ok(Err(_)) | Err(_) => SidecarCommandResult::ExplicitFailure {
                reason: "agentapi_spawn_failed".into(),
            },
        }
    }

    /// Calls `ConversationService/ListConversations` (probes service prefix on first read-only call).
    pub async fn list_conversations(&self) -> Result<Vec<AntigravityConversationSummary>, String> {
        let base = self.base_ls_url();
        let candidates: Vec<String> = {
            let locked = self
                .detected_prefix
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            match locked {
                Some(p) => vec![p],
                None => CONVERSATION_SERVICE_PREFIXES
                    .iter()
                    .map(|s| (*s).to_owned())
                    .collect(),
            }
        };

        let mut last_err = "list_conversations_failed".to_owned();
        for prefix in candidates {
            let url = format!("{base}{prefix}/ListConversations");
            let resp = match self
                .http
                .post(&url)
                .header("content-type", "application/json")
                .header("connect-protocol-version", "1")
                .header("x-antigravity-csrf-token", &self.config.csrf_token)
                .json(&json!({ "pageSize": 100, "includeArchived": false }))
                .send()
                .await
            {
                Ok(r) => r,
                Err(_) => {
                    last_err = "conversation_service_transport_error".into();
                    continue;
                }
            };
            let status = resp.status().as_u16();
            if status == 404 || status == 501 {
                last_err = format!("conversation_service_http_{status}");
                continue;
            }
            if !(200..300).contains(&status) {
                return Err(format!("conversation_service_http_{status}"));
            }
            let body: Value = resp
                .json()
                .await
                .map_err(|_| "conversation_service_invalid_json".to_owned())?;
            {
                let mut g = self
                    .detected_prefix
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                *g = Some(prefix);
            }
            return Ok(parse_conversation_list(&body));
        }
        Err(last_err)
    }

    /// Calls `ConversationService/GetConversation` (handles BOTH top-level Conversation JSON
    /// observed in Phase 0 Finding 1 AND wrapped `{"conversation": ...}`).
    pub async fn get_conversation(
        &self,
        conversation_id: &str,
    ) -> Result<Option<AntigravityConversationSummary>, String> {
        let url = format!(
            "{}{}/GetConversation",
            self.base_ls_url(),
            self.active_prefix()
        );
        let resp = self
            .http
            .post(&url)
            .header("content-type", "application/json")
            .header("connect-protocol-version", "1")
            .header("x-antigravity-csrf-token", &self.config.csrf_token)
            .json(&json!({ "conversationId": conversation_id }))
            .send()
            .await
            .map_err(|_| "conversation_service_transport_error".to_owned())?;
        let status = resp.status().as_u16();
        if status == 404 {
            return Ok(None);
        }
        if !(200..300).contains(&status) {
            return Err(format!("conversation_service_http_{status}"));
        }
        let body: Value = resp
            .json()
            .await
            .map_err(|_| "conversation_service_invalid_json".to_owned())?;
        Ok(parse_single_conversation(&body))
    }

    /// Calls `ConversationService/CreateConversation` ALWAYS carrying the initial `prompt`,
    /// `projectId`, and `tags: ["agentmesh:<msg_id>"]` (Phase 0 Finding 1 & §6.3 frozen reconciliation).
    pub async fn create_conversation(
        &self,
        msg_id: &str,
        project_id: &str,
        model: Option<&str>,
        framed_prompt: &str,
    ) -> SidecarCommandResult {
        if framed_prompt.trim().is_empty() {
            return SidecarCommandResult::ExplicitFailure {
                reason: "empty_initial_prompt_forbidden".into(),
            };
        }
        let url = format!(
            "{}{}/CreateConversation",
            self.base_ls_url(),
            self.active_prefix()
        );
        let mut req_body = json!({
            "projectId": project_id,
            "prompt": [{ "text": framed_prompt }],
            "tags": [format!("agentmesh:{msg_id}")],
        });
        if let Some(m) = model {
            if let Some(obj) = req_body.as_object_mut() {
                obj.insert("model".into(), Value::String(m.to_owned()));
            }
        }

        let resp = match self
            .http
            .post(&url)
            .header("content-type", "application/json")
            .header("connect-protocol-version", "1")
            .header("x-antigravity-csrf-token", &self.config.csrf_token)
            .json(&req_body)
            .send()
            .await
        {
            Ok(r) => r,
            // Transport ambiguity after sending CreateConversation -> Uncertain (frozen escrow)!
            Err(_) => {
                return SidecarCommandResult::Uncertain {
                    reason: "create_conversation_transport_uncertain".into(),
                }
            }
        };

        let status = resp.status().as_u16();
        if !(200..300).contains(&status) {
            return SidecarCommandResult::ExplicitFailure {
                reason: format!("create_conversation_http_{status}"),
            };
        }

        let body: Value = match resp.json().await {
            Ok(v) => v,
            Err(_) => {
                return SidecarCommandResult::Uncertain {
                    reason: "create_conversation_response_parse_uncertain".into(),
                }
            }
        };

        let created_id = parse_single_conversation(&body)
            .map(|c| c.conversation_id)
            .or_else(|| {
                body.get("conversationId")
                    .or_else(|| body.get("id"))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            });

        match created_id {
            Some(id) if validate_session_id(&id).is_ok() => {
                SidecarCommandResult::Created { session_id: id }
            }
            _ => SidecarCommandResult::Uncertain {
                reason: "create_conversation_missing_id".into(),
            },
        }
    }

    pub async fn execute_command(&self, cmd: SidecarCommand) -> SidecarCommandResult {
        match cmd {
            SidecarCommand::SendMessage {
                conversation_id,
                framed_prompt,
                ..
            } => self.send_message(&conversation_id, &framed_prompt).await,
            SidecarCommand::CreateConversation {
                msg_id,
                project_id,
                model,
                framed_prompt,
                ..
            } => {
                self.create_conversation(&msg_id, &project_id, model.as_deref(), &framed_prompt)
                    .await
            }
            SidecarCommand::ListConversations { .. } => match self.list_conversations().await {
                Ok(items) => SidecarCommandResult::Conversations { items },
                Err(reason) => SidecarCommandResult::ExplicitFailure { reason },
            },
            SidecarCommand::GetConversation {
                conversation_id, ..
            } => match self.get_conversation(&conversation_id).await {
                Ok(item) => SidecarCommandResult::Conversation { item },
                Err(reason) => SidecarCommandResult::ExplicitFailure { reason },
            },
        }
    }
}

pub fn parse_single_conversation(body: &Value) -> Option<AntigravityConversationSummary> {
    let obj = body
        .get("conversation")
        .and_then(Value::as_object)
        .or_else(|| body.as_object())?;
    let conv_id = obj
        .get("id")
        .or_else(|| obj.get("conversationId"))
        .or_else(|| obj.get("conversation_id"))
        .and_then(Value::as_str)?
        .trim()
        .to_owned();
    if conv_id.is_empty() {
        return None;
    }

    let metadata = obj.get("metadata").and_then(Value::as_object);
    let annotations = obj.get("annotations").and_then(Value::as_object);
    let state = obj.get("state").and_then(Value::as_object);

    if annotations
        .and_then(|a| a.get("archived"))
        .and_then(Value::as_bool)
        == Some(true)
    {
        return None;
    }

    let project_id = metadata
        .and_then(|m| m.get("projectId").or_else(|| m.get("project_id")))
        .or_else(|| obj.get("projectId"))
        .or_else(|| obj.get("project_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let title = annotations
        .and_then(|a| a.get("title"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            state
                .and_then(|st| st.get("summary"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .or_else(|| {
            obj.get("title")
                .or_else(|| obj.get("summary"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .map(str::to_owned);
    let step_count = obj
        .get("stepCount")
        .or_else(|| obj.get("step_count"))
        .and_then(Value::as_u64)
        .and_then(|n| u32::try_from(n).ok())
        .unwrap_or(0);
    let update_time = state
        .and_then(|st| st.get("updateTime").or_else(|| st.get("update_time")))
        .or_else(|| obj.get("updateTime"))
        .or_else(|| obj.get("update_time"))
        .or_else(|| obj.get("lastModifiedTime"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let parent_conversation_id = metadata
        .and_then(|m| {
            m.get("parentConversationId")
                .or_else(|| m.get("parent_conversation_id"))
        })
        .or_else(|| obj.get("parentConversationId"))
        .or_else(|| obj.get("parent_conversation_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let run_state = state
        .and_then(|st| st.get("runState").or_else(|| st.get("run_state")))
        .or_else(|| obj.get("runState"))
        .or_else(|| obj.get("run_state"))
        .or_else(|| obj.get("status"))
        .and_then(Value::as_str)
        .map(str::to_owned);

    let mut tags = Vec::new();
    for arr in [
        metadata.and_then(|m| m.get("tags")).and_then(Value::as_array),
        annotations
            .and_then(|a| a.get("tags"))
            .and_then(Value::as_array),
        obj.get("tags").and_then(Value::as_array),
    ]
    .into_iter()
    .flatten()
    {
        for t in arr.iter().filter_map(Value::as_str) {
            if !tags.iter().any(|existing| existing == t) {
                tags.push(t.to_owned());
            }
        }
    }

    Some(AntigravityConversationSummary {
        conversation_id: conv_id,
        project_id,
        title,
        step_count,
        update_time,
        parent_conversation_id,
        run_state,
        tags,
    })
}

fn decode_file_uri_to_local_path(uri: &str) -> Option<String> {
    let rest = uri.strip_prefix("file://")?;
    let mut bytes = Vec::with_capacity(rest.len());
    let raw = rest.as_bytes();
    let mut i = 0;
    while i < raw.len() {
        if raw[i] == b'%' && i + 2 < raw.len() {
            if let Ok(hex) = std::str::from_utf8(&raw[i + 1..i + 3]) {
                if let Ok(val) = u8::from_str_radix(hex, 16) {
                    bytes.push(val);
                    i += 3;
                    continue;
                }
            }
        }
        bytes.push(raw[i]);
        i += 1;
    }
    let decoded = String::from_utf8(bytes).ok()?;
    // Handle Windows `file:///C:/...` -> `C:/...`
    if decoded.len() >= 3
        && decoded.as_bytes()[0] == b'/'
        && decoded.as_bytes()[1].is_ascii_alphabetic()
        && decoded.as_bytes()[2] == b':'
    {
        Some(decoded[1..].to_owned())
    } else {
        Some(decoded)
    }
}

fn resolve_alias_from_keys(
    aliases: &BTreeMap<String, String>,
    project_key: Option<&str>,
    workspace_uris: &[String],
) -> Option<String> {
    if let Some(k) = project_key {
        if let Some(a) = aliases.get(k) {
            return Some(a.clone());
        }
    }
    for uri in workspace_uris {
        if let Some(a) = aliases.get(uri) {
            return Some(a.clone());
        }
        if let Some(path) = decode_file_uri_to_local_path(uri) {
            if let Some(a) = aliases.get(&path) {
                return Some(a.clone());
            }
            let win_slashes = path.replace('/', "\\");
            if let Some(a) = aliases.get(&win_slashes) {
                return Some(a.clone());
            }
        }
    }
    workspace_uris
        .iter()
        .find_map(|u| crate::adapters::safe_folder_basename_alias(u))
        .or_else(|| project_key.and_then(crate::adapters::safe_folder_basename_alias))
}

pub fn parse_conversation_list(body: &Value) -> Vec<AntigravityConversationSummary> {
    let arr = body
        .get("conversations")
        .and_then(Value::as_array)
        .or_else(|| body.as_array());
    let Some(items) = arr else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(parse_single_conversation)
        .filter(|c| c.is_top_level())
        .collect()
}

#[derive(Debug, Clone)]
pub struct AntigravityAdapterConfig {
    pub host: String,
    pub allow_start_session: bool,
    pub project_aliases: BTreeMap<String, String>,
    pub app_db_path: Option<PathBuf>,
    pub cli_db_path: Option<PathBuf>,
}

/// Real Phase 1B Antigravity adapter enforcing App vs CLI host split (§5.1 & D-03):
/// - App sessions route through reverse-connected `SidecarRegistry` (`language_server(.exe) agentapi` & `ConversationService`).
/// - 0-turn empty conversations are strictly marked `Unavailable(ConversationUninitialized)`.
/// - CLI sessions (from read-only `antigravity-cli/conversation_summaries.db`) are marked `Unavailable(UnsupportedByClient)` for receive/wake/start.
pub struct AntigravityAdapter {
    config: Mutex<AntigravityAdapterConfig>,
    sidecars: SidecarRegistry,
    watch_status: Mutex<CapabilityStatus>,
}

impl AntigravityAdapter {
    pub fn new(config: AntigravityAdapterConfig, sidecars: SidecarRegistry) -> Self {
        Self {
            config: Mutex::new(config),
            sidecars,
            watch_status: Mutex::new(CapabilityStatus::Unknown),
        }
    }

    pub fn sidecars(&self) -> &SidecarRegistry {
        &self.sidecars
    }

    pub fn set_watch_capability(&self, status: CapabilityStatus) {
        *self.watch_status.lock().unwrap_or_else(|e| e.into_inner()) = status;
    }

    pub fn update_config(&self, allow_start_session: bool, project_aliases: BTreeMap<String, String>) {
        let mut g = self.config.lock().unwrap_or_else(|e| e.into_inner());
        g.allow_start_session = allow_start_session;
        g.project_aliases = project_aliases;
    }

    fn build_app_capabilities(
        &self,
        initialized: bool,
        sidecar_online: bool,
        allow_start_session: bool,
        watch_status: &CapabilityStatus,
    ) -> SessionCapabilities {
        let receive = if !sidecar_online {
            CapabilityStatus::Unavailable(ReasonCode::SidecarOffline)
        } else if !initialized {
            CapabilityStatus::Unavailable(ReasonCode::ConversationUninitialized)
        } else {
            CapabilityStatus::Supported
        };
        let start = if !allow_start_session {
            CapabilityStatus::Unavailable(ReasonCode::DisabledByConfig)
        } else if !sidecar_online {
            CapabilityStatus::Unavailable(ReasonCode::SidecarOffline)
        } else {
            CapabilityStatus::Supported
        };
        SessionCapabilities {
            can_send: CapabilityStatus::Supported,
            can_receive: receive.clone(),
            can_wake: receive,
            can_steer: CapabilityStatus::Unavailable(ReasonCode::UnsupportedByClient),
            can_start_session: start,
            can_pickup: CapabilityStatus::Supported,
            watch_approval: watch_status.clone(),
            watch_question: watch_status.clone(),
            watch_completion: CapabilityStatus::Supported,
        }
    }

    fn build_cli_capabilities(&self, watch_status: &CapabilityStatus) -> SessionCapabilities {
        SessionCapabilities {
            can_send: CapabilityStatus::Supported,
            can_receive: CapabilityStatus::Unavailable(ReasonCode::UnsupportedByClient),
            can_wake: CapabilityStatus::Unavailable(ReasonCode::UnsupportedByClient),
            can_steer: CapabilityStatus::Unavailable(ReasonCode::UnsupportedByClient),
            can_start_session: CapabilityStatus::Unavailable(ReasonCode::UnsupportedByClient),
            can_pickup: CapabilityStatus::Supported,
            watch_approval: watch_status.clone(),
            watch_question: watch_status.clone(),
            watch_completion: CapabilityStatus::Supported,
        }
    }
    fn resolve_project_id_for_folder(&self, folder_path: &Path) -> Option<String> {
        let target_norm = folder_path.to_string_lossy().replace('\\', "/");
        let target_trimmed = target_norm.trim_end_matches('/');
        let app_db_opt = self
            .config
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .app_db_path
            .clone();
        if let Some(app_db) = app_db_opt.filter(|p| p.is_file()) {
            if let Ok(snap) = read_antigravity_summaries_ro(&app_db) {
                for row in snap.rows {
                    let Some(pid) = row.project_key.as_deref().filter(|s| !s.trim().is_empty())
                    else {
                        continue;
                    };
                    for uri in &row.workspace_uris {
                        if let Some(decoded) = decode_file_uri_to_local_path(uri) {
                            let cand = decoded.replace('\\', "/");
                            if cand.trim_end_matches('/').eq_ignore_ascii_case(target_trimmed) {
                                return Some(pid.to_owned());
                            }
                        }
                    }
                }
            }
        }
        None
    }
}

impl ClientAdapter for AntigravityAdapter {
    fn client(&self) -> ClientKind {
        ClientKind::Antigravity
    }

    fn list_sessions(&self) -> Vec<SessionRecord> {
        let cfg = self.config.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let watch_cap = self
            .watch_status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let now_ms = now_epoch_ms();
        let mut sessions_by_id: BTreeMap<String, SessionRecord> = BTreeMap::new();

        // 1. Live App conversations from connected Sidecars.
        for (_inst, ls_ready, conv) in self.sidecars.list_live_conversations(now_ms) {
            let Ok(address) = Address::new(&cfg.host, ClientKind::Antigravity, &conv.conversation_id)
            else {
                continue;
            };
            let alias = conv.project_id.as_deref().and_then(|k| {
                cfg.project_aliases
                    .get(k)
                    .cloned()
                    .or_else(|| crate::adapters::safe_folder_basename_alias(k))
            });
            let caps = self.build_app_capabilities(
                conv.is_initialized(),
                ls_ready,
                cfg.allow_start_session,
                &watch_cap,
            );
            sessions_by_id.insert(
                conv.conversation_id.clone(),
                SessionRecord {
                    address,
                    state: conv.session_state(),
                    project_alias: alias,
                    title: conv
                        .title
                        .as_deref()
                        .and_then(crate::adapters::sanitize_session_title),
                    capabilities: caps,
                    updated_at_ms: now_ms,
                },
            );
        }

        // 2. Fallback read-only App DB conversations.
        // When exactly one ready live Sidecar is connected, it can deliver cross-project to any
        // initialized App conversation (matching `resolve_owner_for_conversation`), even if the
        // App-launched Sidecar's own `ListConversations` is scoped to the sidecar's project.
        let single_ready_sidecar = self.sidecars.has_single_ready_sidecar(now_ms);
        if let Some(ref app_db) = cfg.app_db_path {
            if app_db.is_file() {
                if let Ok(snap) = read_antigravity_summaries_ro(app_db) {
                    if !snap.schema_drift {
                        for row in snap.rows {
                            let dec = decode_antigravity_raw_summary(&row.raw_summary);
                            let alias = resolve_alias_from_keys(
                                &cfg.project_aliases,
                                row.project_key.as_deref(),
                                &row.workspace_uris,
                            );
                            if let Some(existing) = sessions_by_id.get_mut(&row.conversation_id) {
                                if existing.project_alias.is_none() {
                                    existing.project_alias = alias;
                                }
                                if existing.title.is_none() {
                                    existing.title = row
                                        .title
                                        .or(dec.title)
                                        .as_deref()
                                        .and_then(crate::adapters::sanitize_session_title);
                                }
                                continue;
                            }
                            let Ok(address) = Address::new(
                                &cfg.host,
                                ClientKind::Antigravity,
                                &row.conversation_id,
                            ) else {
                                continue;
                            };
                            let initialized =
                                row.step_count.unwrap_or(0) > 0 || dec.step_count.unwrap_or(0) > 0;
                            let caps = self.build_app_capabilities(
                                initialized,
                                single_ready_sidecar,
                                cfg.allow_start_session,
                                &watch_cap,
                            );
                            let state = if let Some(first_w) = dec.waiting_interactions.first() {
                                match first_w.kind {
                                    mesh_watch::WatchEventKind::ApprovalRequired(ak) => {
                                        SessionState::WaitingApproval(ak)
                                    }
                                    mesh_watch::WatchEventKind::QuestionRequired => {
                                        SessionState::WaitingQuestion
                                    }
                                    _ => SessionState::Idle,
                                }
                            } else if row.is_active_for_watch() && row.status.is_some() {
                                SessionState::Running
                            } else {
                                SessionState::Idle
                            };
                            sessions_by_id.insert(
                                row.conversation_id,
                                SessionRecord {
                                    address,
                                    state,
                                    project_alias: alias,
                                    title: row
                                        .title
                                        .or(dec.title)
                                        .as_deref()
                                        .and_then(crate::adapters::sanitize_session_title),
                                    capabilities: caps,
                                    updated_at_ms: row.updated_at_ms.unwrap_or(now_ms),
                                },
                            );
                        }
                    }
                }
            }
        }

        // 3. Antigravity CLI sessions from read-only CLI DB (strictly UnsupportedByClient for receive/wake/start!).
        if let Some(ref cli_db) = cfg.cli_db_path {
            if cli_db.is_file() {
                if let Ok(snap) = read_antigravity_summaries_ro(cli_db) {
                    if !snap.schema_drift {
                        for row in snap.rows {
                            if sessions_by_id.contains_key(&row.conversation_id) {
                                continue;
                            }
                            let Ok(address) = Address::new(
                                &cfg.host,
                                ClientKind::Antigravity,
                                &row.conversation_id,
                            ) else {
                                continue;
                            };
                            let dec = decode_antigravity_raw_summary(&row.raw_summary);
                            let alias = resolve_alias_from_keys(
                                &cfg.project_aliases,
                                row.project_key.as_deref(),
                                &row.workspace_uris,
                            );
                            let caps = self.build_cli_capabilities(&watch_cap);
                            let cli_state = if row.is_active_for_watch() && row.status.is_some() {
                                SessionState::Running
                            } else {
                                SessionState::Idle
                            };
                            sessions_by_id.insert(
                                row.conversation_id,
                                SessionRecord {
                                    address,
                                    state: cli_state,
                                    project_alias: alias,
                                    title: row
                                        .title
                                        .or(dec.title)
                                        .as_deref()
                                        .and_then(crate::adapters::sanitize_session_title),
                                    capabilities: caps,
                                    updated_at_ms: row.updated_at_ms.unwrap_or(now_ms),
                                },
                            );
                        }
                    }
                }
            }
        }

        let mut out: Vec<SessionRecord> = sessions_by_id.into_values().collect();
        // Sort active/waiting sessions first, then newest updated_at_ms; bound list size so
        // IPC/HTTP/tray snapshots stay fast even when historical SQLite DBs hold 1000+ rows.
        out.sort_by(|a, b| {
            let prio = |s: &SessionRecord| -> u8 {
                match s.state {
                    SessionState::WaitingApproval(_) | SessionState::WaitingQuestion => 0,
                    SessionState::Running => 1,
                    _ if s.capabilities.can_receive == CapabilityStatus::Supported => 2,
                    _ => 3,
                }
            };
            prio(a)
                .cmp(&prio(b))
                .then_with(|| b.updated_at_ms.cmp(&a.updated_at_ms))
        });
        out.truncate(MAX_LISTED_ANTIGRAVITY_SESSIONS);
        out
    }

    fn deliver<'a>(
        &'a self,
        to_session: &'a str,
        _msg_id: &'a str,
        framed_prompt: &'a str,
        _delivery: DeliveryMode,
    ) -> Pin<Box<dyn Future<Output = AdapterDeliveryResult> + Send + 'a>> {
        Box::pin(async move {
            let now_ms = now_epoch_ms();
            let (owner_inst, conv_opt) =
                match self.sidecars.resolve_owner_for_conversation(to_session, now_ms) {
                    Ok(pair) => pair,
                    Err(reason) => {
                        return AdapterDeliveryResult::NeedsPickup {
                            reason: reason.into(),
                        };
                    }
                };

            // Phase 0 Finding 1 (`A02`): NEVER send to an uninitialized 0-turn empty conversation!
            if let Some(conv) = conv_opt {
                if !conv.is_initialized() {
                    return AdapterDeliveryResult::NeedsPickup {
                        reason: "conversation_uninitialized".into(),
                    };
                }
            }

            let cmd = SidecarCommand::SendMessage {
                command_id: Uuid::new_v4().hyphenated().to_string(),
                conversation_id: to_session.to_owned(),
                framed_prompt: framed_prompt.to_owned(),
            };
            match self
                .sidecars
                .dispatch_command(&owner_inst, cmd, SIDECAR_DISPATCH_TIMEOUT)
                .await
            {
                Ok(SidecarCommandResult::Delivered {
                    state,
                    turn_id,
                    reason,
                }) => AdapterDeliveryResult::Confirmed {
                    state,
                    turn_id,
                    reason,
                },
                Ok(SidecarCommandResult::ExplicitFailure { reason }) => {
                    AdapterDeliveryResult::NeedsPickup { reason }
                }
                Ok(SidecarCommandResult::Uncertain { reason }) => {
                    AdapterDeliveryResult::Uncertain { reason }
                }
                Ok(_) => AdapterDeliveryResult::Uncertain {
                    reason: "unexpected_sidecar_reply".into(),
                },
                Err("sidecar_offline" | "sidecar_command_not_dispatched") => {
                    AdapterDeliveryResult::NeedsPickup {
                        reason: "sidecar_not_dispatched".into(),
                    }
                }
                Err(reason) => AdapterDeliveryResult::Uncertain {
                    reason: reason.into(),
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
            let now_ms = now_epoch_ms();
            let Some(project_id) = self.resolve_project_id_for_folder(folder_path) else {
                return AdapterStartResult::ExplicitFailure {
                    reason: "antigravity_project_id_unresolved".into(),
                };
            };
            let owner_inst = match self.sidecars.resolve_owner_for_project(&project_id, now_ms) {
                Ok(inst) => inst,
                Err(reason) => {
                    return AdapterStartResult::ExplicitFailure {
                        reason: reason.into(),
                    };
                }
            };

            let cmd = SidecarCommand::CreateConversation {
                command_id: Uuid::new_v4().hyphenated().to_string(),
                msg_id: msg_id.to_owned(),
                project_id,
                model: model.map(str::to_owned),
                framed_prompt: framed_prompt.to_owned(),
            };
            match self
                .sidecars
                .dispatch_command(&owner_inst, cmd, SIDECAR_DISPATCH_TIMEOUT)
                .await
            {
                Ok(SidecarCommandResult::Created { session_id }) => {
                    AdapterStartResult::Created { session_id }
                }
                Ok(SidecarCommandResult::ExplicitFailure { reason }) => {
                    AdapterStartResult::ExplicitFailure { reason }
                }
                Ok(SidecarCommandResult::Uncertain { reason }) => {
                    AdapterStartResult::Uncertain { reason }
                }
                Ok(_) => AdapterStartResult::Uncertain {
                    reason: "unexpected_sidecar_start_reply".into(),
                },
                Err("sidecar_offline" | "sidecar_command_not_dispatched") => {
                    AdapterStartResult::ExplicitFailure {
                        reason: "sidecar_not_dispatched".into(),
                    }
                }
                Err(reason) => AdapterStartResult::Uncertain {
                    reason: reason.into(),
                },
            }
        })
    }

    fn reconcile_frozen_start<'a>(
        &'a self,
        msg_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<String>> + Send + 'a>> {
        Box::pin(async move {
            let tag = format!("agentmesh:{msg_id}");
            let now_ms = now_epoch_ms();
            let mut matched = Vec::new();
            for (_inst, _ready, conv) in self.sidecars.list_live_conversations(now_ms) {
                if conv.tags.iter().any(|t| t == &tag) {
                    matched.push(conv.conversation_id);
                }
            }
            if matched.len() == 1 {
                return matched.pop();
            }
            None
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn wrapper_parser_extracts_language_server_and_rejects_bat_scripts() {
        let mac_sh = "#!/bin/sh\nexec \"/Applications/Antigravity.app/Contents/Resources/app/extensions/antigravity/bin/language_server_macos_arm\" agentapi \"$@\"\n";
        let mac_bin = parse_language_server_from_wrapper(mac_sh).unwrap();
        assert_eq!(
            mac_bin,
            PathBuf::from(
                "/Applications/Antigravity.app/Contents/Resources/app/extensions/antigravity/bin/language_server_macos_arm"
            )
        );

        let win_bat = "@echo off\r\n@\"C:\\Users\\Alice\\AppData\\Local\\Programs\\Antigravity\\resources\\app\\extensions\\antigravity\\bin\\language_server_windows_x64.exe\" agentapi %*\r\n";
        let win_bin = parse_language_server_from_wrapper(win_bat).unwrap();
        assert!(win_bin
            .to_string_lossy()
            .ends_with("language_server_windows_x64.exe"));

        // Must NEVER accept a nested .bat file!
        let bad_bat = "@echo off\n\"C:\\temp\\language_server_wrapper.bat\" %*\n";
        assert!(parse_language_server_from_wrapper(bad_bat).is_none());
    }

    #[test]
    fn sidecar_registry_deduplicates_reconnect_and_isolates_multi_sidecar_routing() {
        let reg = SidecarRegistry::new();
        let now = now_epoch_ms();

        reg.register(
            SidecarRegistration {
                host_instance_id: "inst-a".into(),
                project_ids: vec!["proj-a".into()],
                conversations: vec![AntigravityConversationSummary {
                    conversation_id: "conv-a".into(),
                    project_id: Some("proj-a".into()),
                    title: Some("Proj A".into()),
                    step_count: 2,
                    update_time: Some("2026-12-25T00:00:00Z".into()),
                    parent_conversation_id: None,
                    run_state: Some("RUN_STATE_IDLE".into()),
                    tags: vec![],
                }],
                language_server_ready: true,
            },
            now,
        );
        // Reconnect with same host_instance_id updates in place (count remains 1!).
        reg.register(
            SidecarRegistration {
                host_instance_id: "inst-a".into(),
                project_ids: vec!["proj-a".into()],
                conversations: vec![AntigravityConversationSummary {
                    conversation_id: "conv-a".into(),
                    project_id: Some("proj-a".into()),
                    title: Some("Proj A refreshed".into()),
                    step_count: 3,
                    update_time: Some("2026-12-25T00:01:00Z".into()),
                    parent_conversation_id: None,
                    run_state: Some("RUN_STATE_IDLE".into()),
                    tags: vec![],
                }],
                language_server_ready: true,
            },
            now + 1000,
        );
        assert_eq!(reg.live_sidecar_count(now + 1000), 1);

        // Second sidecar with its own conversation: routing isolates strictly by owner!
        reg.register(
            SidecarRegistration {
                host_instance_id: "inst-b".into(),
                project_ids: vec!["proj-b".into()],
                conversations: vec![AntigravityConversationSummary {
                    conversation_id: "conv-b".into(),
                    project_id: Some("proj-b".into()),
                    title: None,
                    step_count: 0, // 0-turn empty!
                    update_time: None,
                    parent_conversation_id: None,
                    run_state: None,
                    tags: vec![],
                }],
                language_server_ready: true,
            },
            now + 1000,
        );
        assert_eq!(reg.live_sidecar_count(now + 1000), 2);
        assert_eq!(
            reg.resolve_owner_for_conversation("conv-a", now + 1000)
                .unwrap()
                .0,
            "inst-a"
        );
        assert_eq!(
            reg.resolve_owner_for_conversation("conv-b", now + 1000)
                .unwrap()
                .0,
            "inst-b"
        );
        // Unknown conversation with 2 live sidecars -> conservatively refused (ambiguous)!
        assert_eq!(
            reg.resolve_owner_for_conversation("conv-unknown", now + 1000),
            Err("sidecar_owner_ambiguous")
        );
    }

    #[tokio::test]
    async fn adapter_enforces_zero_turn_uninitialized_and_sidecar_command_roundtrip() {
        let reg = SidecarRegistry::new();
        let now = now_epoch_ms();
        reg.register(
            SidecarRegistration {
                host_instance_id: "inst-1".into(),
                project_ids: vec!["/work/demo".into()],
                conversations: vec![
                    AntigravityConversationSummary {
                        conversation_id: "conv-empty".into(),
                        project_id: Some("/work/demo".into()),
                        title: None,
                        step_count: 0,
                        update_time: None,
                        parent_conversation_id: None,
                        run_state: None,
                        tags: vec![],
                    },
                    AntigravityConversationSummary {
                        conversation_id: "conv-ready".into(),
                        project_id: Some("/work/demo".into()),
                        title: Some("Active".into()),
                        step_count: 4,
                        update_time: Some("2026-12-25T00:00:00Z".into()),
                        parent_conversation_id: None,
                        run_state: Some("RUN_STATE_IDLE".into()),
                        tags: vec!["agentmesh:msg-frozen-1".into()],
                    },
                ],
                language_server_ready: true,
            },
            now,
        );

        let adapter = AntigravityAdapter::new(
            AntigravityAdapterConfig {
                host: "mac".into(),
                allow_start_session: false,
                project_aliases: BTreeMap::new(),
                app_db_path: None,
                cli_db_path: None,
            },
            reg.clone(),
        );

        let sessions = adapter.list_sessions();
        let empty = sessions
            .iter()
            .find(|s| s.address.session_id == "conv-empty")
            .unwrap();
        assert_eq!(
            empty.capabilities.can_receive,
            CapabilityStatus::Unavailable(ReasonCode::ConversationUninitialized)
        );
        let ready = sessions
            .iter()
            .find(|s| s.address.session_id == "conv-ready")
            .unwrap();
        assert_eq!(ready.capabilities.can_receive, CapabilityStatus::Supported);
        assert_eq!(
            ready.capabilities.can_start_session,
            CapabilityStatus::Unavailable(ReasonCode::DisabledByConfig)
        );

        // Delivering to 0-turn empty conversation MUST NOT dispatch to sidecar!
        let d_empty = adapter
            .deliver("conv-empty", "m1", "hi", DeliveryMode::Queue)
            .await;
        assert!(matches!(
            d_empty,
            AdapterDeliveryResult::NeedsPickup { reason } if reason == "conversation_uninitialized"
        ));

        // Frozen start reconciliation finds `agentmesh:msg-frozen-1` tag!
        assert_eq!(
            adapter.reconcile_frozen_start("msg-frozen-1").await,
            Some("conv-ready".into())
        );

        // End-to-end command dispatch -> Sidecar poll -> complete_command!
        let reg_bg = reg.clone();
        let sidecar_task = tokio::spawn(async move {
            let cmd = reg_bg
                .poll_command("inst-1", Duration::from_secs(2), now_epoch_ms())
                .await
                .unwrap()
                .unwrap();
            let cid = cmd.command_id().to_owned();
            assert!(matches!(
                cmd,
                SidecarCommand::SendMessage { ref conversation_id, .. } if conversation_id == "conv-ready"
            ));
            reg_bg.complete_command(
                "inst-1",
                &cid,
                SidecarCommandResult::Delivered {
                    state: MessageState::Queued,
                    turn_id: Some("turn-9".into()),
                    reason: None,
                },
                now_epoch_ms(),
            );
        });

        let delivered = adapter
            .deliver("conv-ready", "m2", "framed prompt", DeliveryMode::Queue)
            .await;
        sidecar_task.await.unwrap();
        assert_eq!(
            delivered,
            AdapterDeliveryResult::Confirmed {
                state: MessageState::Queued,
                turn_id: Some("turn-9".into()),
                reason: None,
            }
        );

        // P1-3 regression: timed-out command that was NEVER popped by Sidecar is removed from
        // `pending_commands` and returns `sidecar_command_not_dispatched` (never executes late!).
        let unpicked_cmd = SidecarCommand::SendMessage {
            command_id: "cmd-unpicked".into(),
            conversation_id: "conv-ready".into(),
            framed_prompt: "must not linger".into(),
        };
        let err = reg
            .dispatch_command("inst-1", unpicked_cmd, Duration::from_millis(40))
            .await
            .unwrap_err();
        assert_eq!(err, "sidecar_command_not_dispatched");
        assert!(reg
            .poll_command("inst-1", Duration::from_millis(20), now_epoch_ms())
            .await
            .unwrap()
            .is_none());

        // P1-4 regression: start_session with unmapped folder fails explicitly (never passes raw path!).
        let start_err = adapter
            .start_session("msg-unmapped", Path::new("/unmapped/dir"), None, "hello")
            .await;
        assert_eq!(
            start_err,
            AdapterStartResult::ExplicitFailure {
                reason: "antigravity_project_id_unresolved".into()
            }
        );
    }

    #[tokio::test]
    async fn conversation_service_client_handles_create_with_prompt_and_top_level_get() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let srv = tokio::spawn(async move {
            for expected_suffix in ["CreateConversation", "GetConversation"] {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                loop {
                    let n = sock.read(&mut tmp).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        let hdr = String::from_utf8_lossy(&buf[..pos]);
                        let cl: usize = hdr
                            .lines()
                            .find_map(|l| {
                                let (k, v) = l.split_once(':')?;
                                k.eq_ignore_ascii_case("content-length")
                                    .then(|| v.trim().parse().ok())
                                    .flatten()
                            })
                            .unwrap_or(0);
                        if buf.len() >= pos + 4 + cl {
                            break;
                        }
                    }
                }
                let text = String::from_utf8_lossy(&buf);
                assert!(text.contains(expected_suffix));
                assert!(text
                    .to_ascii_lowercase()
                    .contains("x-antigravity-csrf-token: tok-123"));
                let (_, body_s) = text.split_once("\r\n\r\n").unwrap();
                let body_v: Value = serde_json::from_str(body_s).unwrap();

                let resp_json = if expected_suffix == "CreateConversation" {
                    assert_eq!(body_v["projectId"], "proj-uuid-42");
                    assert_eq!(
                        body_v["prompt"],
                        json!([{ "text": "initial framed prompt" }])
                    );
                    assert_eq!(body_v["tags"], json!(["agentmesh:msg-42"]));
                    json!({
                        "conversation": {
                            "id": "conv-created-42",
                            "metadata": { "projectId": "proj-uuid-42", "tags": ["agentmesh:msg-42"] },
                            "annotations": { "title": "Created Conv" },
                            "state": { "runState": "RUN_STATE_RUNNING", "updateTime": "2026-12-25T08:00:00Z" }
                        }
                    })
                    .to_string()
                } else {
                    // Official product.v1.ConversationService GetConversation returns nested top-level Conversation!
                    json!({
                        "id": "conv-created-42",
                        "metadata": {
                            "projectId": "proj-uuid-42",
                            "parentConversationId": "",
                            "tags": ["agentmesh:msg-42"]
                        },
                        "annotations": {
                            "title": "Created Conv"
                        },
                        "state": {
                            "summary": "Auto summary",
                            "runState": "RUN_STATE_IDLE",
                            "updateTime": "2026-12-25T08:00:00Z"
                        }
                    })
                    .to_string()
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    resp_json.len(),
                    resp_json
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
            }
        });

        let exec = AntigravityLocalExecutor::new(AntigravitySidecarConfig {
            ls_address: format!("http://{addr}"),
            csrf_token: "tok-123".into(),
            language_server_bin: None,
            service_prefix_override: Some("/product.v1.ConversationService".into()),
        })
        .unwrap();
        // Verify Debug never leaks CSRF token or LS address!
        assert!(!format!("{exec:?}").contains("tok-123"));

        let created = exec
            .create_conversation("msg-42", "proj-uuid-42", None, "initial framed prompt")
            .await;
        assert_eq!(
            created,
            SidecarCommandResult::Created {
                session_id: "conv-created-42".into()
            }
        );

        let fetched = exec.get_conversation("conv-created-42").await.unwrap().unwrap();
        assert_eq!(fetched.conversation_id, "conv-created-42");
        assert_eq!(fetched.project_id.as_deref(), Some("proj-uuid-42"));
        assert_eq!(fetched.title.as_deref(), Some("Created Conv"));
        assert_eq!(fetched.tags, vec!["agentmesh:msg-42".to_owned()]);
        assert!(fetched.is_initialized());
        srv.await.unwrap();
    }

    #[test]
    fn single_ready_sidecar_enables_app_db_cross_project_capabilities() {
        let reg = SidecarRegistry::new();
        let now = 1_798_200_000_000;
        assert!(!reg.has_single_ready_sidecar(now));

        // 1 live Sidecar with language_server_ready=true and project-scoped empty conversations:
        reg.register(
            SidecarRegistration {
                host_instance_id: "agy-app-sidecar".into(),
                project_ids: vec!["sidecar-own-proj".into()],
                conversations: vec![],
                language_server_ready: true,
            },
            now,
        );
        assert!(reg.has_single_ready_sidecar(now));

        // 2 live Sidecars without explicit owner stay conservative (false, matches sidecar_owner_ambiguous):
        reg.register(
            SidecarRegistration {
                host_instance_id: "agy-second-sidecar".into(),
                project_ids: vec![],
                conversations: vec![],
                language_server_ready: true,
            },
            now,
        );
        assert!(!reg.has_single_ready_sidecar(now));
    }
}
