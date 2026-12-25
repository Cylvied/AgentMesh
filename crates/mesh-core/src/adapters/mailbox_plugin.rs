use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mesh_platform::parse_semver_major_minor;
use mesh_protocol::{
    validate_session_id, Address, CapabilityStatus, ClientKind, DeliveryMode, MessageState,
    ReasonCode, SessionCapabilities, SessionRecord, SessionState,
};
use mesh_store::MeshStore;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::inbox::{now_epoch_ms, InboxEngine, InboxHealth, InboxMessageFile};
use crate::pause_gate::PauseGate;
use crate::router::{AdapterDeliveryResult, AdapterStartResult, ClientAdapter};

pub const PLUGIN_PRESENCE_TTL_MS: i64 = 35_000;
pub const CALL_NOTE_TTL_MS: i64 = 15_000;
pub const PLUGIN_DELIVERY_WAIT_TIMEOUT: Duration = Duration::from_secs(15);
pub const MAX_LISTED_PLUGIN_SESSIONS: usize = 30;
const CLAUDE_MIN_STEER_PATCH: (u64, u64, u64) = (2, 1, 333);

/// Session snapshot reported by a thin JS host plugin (Claude Code / `dsh` / OpenCode >= 2.1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PluginSessionInfo {
    pub session_id: String,
    #[serde(default = "default_session_state")]
    pub state: SessionState,
    #[serde(default)]
    pub project_key: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub can_steer: bool,
    #[serde(default = "default_true")]
    pub can_receive: bool,
    #[serde(default)]
    pub updated_at_ms: i64,
}

fn default_session_state() -> SessionState {
    SessionState::Idle
}

fn default_true() -> bool {
    true
}

/// Presence heartbeat sent by a thin JS host plugin over `inbox_plugin` IPC.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PluginPresenceHeartbeat {
    pub client: ClientKind,
    pub host_instance_id: String,
    #[serde(default)]
    pub client_version: Option<String>,
    #[serde(default)]
    pub plugin_version: Option<String>,
    #[serde(default)]
    pub host_kind: Option<String>,
    #[serde(default)]
    pub can_steer: bool,
    #[serde(default)]
    pub can_start_session: bool,
    #[serde(default)]
    pub watch_approval_supported: Option<bool>,
    #[serde(default)]
    pub watch_question_supported: Option<bool>,
    #[serde(default)]
    pub watch_completion_supported: Option<bool>,
    /// For Claude Code `/resume` tracking (`F02`): previous session IDs superseded by the current active session.
    #[serde(default)]
    pub superseded_session_ids: Vec<String>,
    #[serde(default)]
    pub sessions: Vec<PluginSessionInfo>,
}

/// Active MCP tool-call correlation note reported by `dsh` Cordis `tools/execute` (`F05`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DshCallNote {
    pub host_instance_id: String,
    #[serde(default)]
    pub host_pid: Option<u32>,
    pub call_id: String,
    pub agent_id: String,
    pub tool_name: String,
    #[serde(default)]
    pub args_hash: Option<String>,
    pub ts_ms: i64,
}

#[derive(Debug, Clone)]
struct DshCallNoteEntry {
    note: DshCallNote,
    consumed: bool,
}

#[derive(Debug, Clone)]
struct PluginInstanceEntry {
    heartbeat: PluginPresenceHeartbeat,
    last_seen_ms: i64,
}

#[derive(Debug, Default)]
struct RegistryInner {
    instances: HashMap<(ClientKind, String), PluginInstanceEntry>,
    dsh_call_notes: HashMap<String, DshCallNoteEntry>,
    /// Tracks superseded Claude session IDs (`old_session_id -> (host_instance_id, new_session_id, ts_ms)`).
    claude_superseded: HashMap<String, (String, String, i64)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DshCallerResolution {
    Unique { agent_id: String, call_id: String },
    Ambiguous,
    NotFound,
}

/// Thread-safe registry tracking live JS host plugins (Claude Code / `dsh` / OpenCode >= 2.1),
/// `dsh` active MCP call notes (`F05`), and Claude `/resume` identity refreshes (`F02`).
#[derive(Debug, Clone)]
pub struct PluginPresenceRegistry {
    inner: Arc<Mutex<RegistryInner>>,
    dispatch_notify: Arc<Notify>,
}

impl Default for PluginPresenceRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl PluginPresenceRegistry {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(RegistryInner::default())),
            dispatch_notify: Arc::new(Notify::new()),
        }
    }

    pub fn notify_dispatch_settled(&self) {
        self.dispatch_notify.notify_waiters();
    }

    pub fn dispatch_notifier(&self) -> Arc<Notify> {
        Arc::clone(&self.dispatch_notify)
    }

    pub fn record_heartbeat(&self, mut hb: PluginPresenceHeartbeat, now_ms: i64) {
        hb.sessions
            .retain(|s| validate_session_id(&s.session_id).is_ok());
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let prune_cutoff = PLUGIN_PRESENCE_TTL_MS.saturating_mul(2);
        g.instances
            .retain(|_, e| now_ms.saturating_sub(e.last_seen_ms) <= prune_cutoff);

        // Track Claude `/resume` superseded session IDs so stale `CLAUDE_CODE_SESSION_ID` env
        // bindings cannot silently impersonate a resumed session (F02).
        // P1-5: Always clear the NOW-ACTIVE session ID from `claude_superseded` so resuming
        // `A -> B -> A` restores A cleanly instead of locking A out for 1 hour!
        if hb.client == ClientKind::Claude {
            if let Some(active) = hb.sessions.first() {
                g.claude_superseded.remove(&active.session_id);
                for old_id in &hb.superseded_session_ids {
                    if old_id != &active.session_id && validate_session_id(old_id).is_ok() {
                        g.claude_superseded.insert(
                            old_id.clone(),
                            (
                                hb.host_instance_id.clone(),
                                active.session_id.clone(),
                                now_ms,
                            ),
                        );
                    }
                }
            }
            g.claude_superseded
                .retain(|_, (_, _, ts)| now_ms.saturating_sub(*ts) <= 3_600_000);
        }

        g.instances.insert(
            (hb.client, hb.host_instance_id.clone()),
            PluginInstanceEntry {
                heartbeat: hb,
                last_seen_ms: now_ms,
            },
        );
    }

    pub fn unregister_instance(&self, client: ClientKind, host_instance_id: &str) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.instances.remove(&(client, host_instance_id.to_owned()));
    }

    pub fn has_live_plugin(&self, client: ClientKind, now_ms: i64) -> bool {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.instances.iter().any(|((c, _), e)| {
            *c == client && now_ms.saturating_sub(e.last_seen_ms) <= PLUGIN_PRESENCE_TTL_MS
        })
    }

    pub fn live_instances(&self, client: ClientKind, now_ms: i64) -> Vec<PluginPresenceHeartbeat> {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.instances
            .iter()
            .filter(|((c, _), e)| {
                *c == client && now_ms.saturating_sub(e.last_seen_ms) <= PLUGIN_PRESENCE_TTL_MS
            })
            .map(|(_, e)| e.heartbeat.clone())
            .collect()
    }

    /// Checks whether a Claude `CLAUDE_CODE_SESSION_ID` has been superseded by `/resume` (`F02`).
    /// Returns `Some(new_session_id)` if superseded; caller can reject stale identity conservatively.
    pub fn claude_session_superseded_by(&self, session_id: &str, now_ms: i64) -> Option<String> {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let (inst, new_sid, ts) = g.claude_superseded.get(session_id)?;
        if now_ms.saturating_sub(*ts) > 3_600_000 {
            return None;
        }
        // Only apply if that plugin instance is still live.
        let inst_live = g
            .instances
            .get(&(ClientKind::Claude, inst.clone()))
            .is_some_and(|e| now_ms.saturating_sub(e.last_seen_ms) <= PLUGIN_PRESENCE_TTL_MS);
        if inst_live {
            Some(new_sid.clone())
        } else {
            None
        }
    }

    /// Registers an active `dsh` Cordis `tools/execute` call note (`F05`).
    pub fn record_dsh_call_note(&self, note: DshCallNote, now_ms: i64) -> bool {
        if note.call_id.trim().is_empty()
            || validate_session_id(&note.agent_id).is_err()
            || note.tool_name.trim().is_empty()
            || note.host_pid.is_none()
            || note
                .args_hash
                .as_deref()
                .is_none_or(|h| h.trim().is_empty())
        {
            return false;
        }
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.dsh_call_notes
            .retain(|_, n| now_ms.saturating_sub(n.note.ts_ms) <= CALL_NOTE_TTL_MS);
        g.dsh_call_notes.insert(
            note.call_id.clone(),
            DshCallNoteEntry {
                note,
                consumed: false,
            },
        );
        true
    }

    pub fn clear_dsh_call_note(&self, call_id: &str) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.dsh_call_notes.remove(call_id);
    }

    /// Resolves `dsh` MCP caller strictly without guessing (`F05`, P0-2):
    /// - REQUIRES a non-empty canonical `args_hash`, a matching `caller_host_pid`, and an unconsumed note.
    /// - NEVER falls back to matching by `tool_name` alone (prevents cross-session ACL impersonation!).
    /// - Single-use claim: once a unique note resolves a caller, it is marked `consumed = true` so a
    ///   subsequent call (e.g. while a peer session is long-polling `mesh_get_replies`) cannot reuse it!
    /// - If TWO OR MORE unconsumed notes match concurrently, returns `Ambiguous` without consuming any.
    /// - If ZERO match, returns `NotFound`.
    pub fn resolve_dsh_caller(
        &self,
        tool_name: &str,
        args_hash: Option<&str>,
        caller_host_pid: Option<u32>,
        now_ms: i64,
    ) -> DshCallerResolution {
        let Some(ah) = args_hash.filter(|s| !s.is_empty()) else {
            return DshCallerResolution::NotFound;
        };
        let Some(pid) = caller_host_pid.filter(|&p| p > 0) else {
            return DshCallerResolution::NotFound;
        };
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.dsh_call_notes
            .retain(|_, n| now_ms.saturating_sub(n.note.ts_ms) <= CALL_NOTE_TTL_MS);

        let normalized_tool = normalize_mcp_tool_name(tool_name);
        let matching_keys: Vec<String> = g
            .dsh_call_notes
            .iter()
            .filter(|(_, entry)| {
                !entry.consumed
                    && entry.note.host_pid == Some(pid)
                    && normalize_mcp_tool_name(&entry.note.tool_name) == normalized_tool
                    && entry.note.args_hash.as_deref() == Some(ah)
            })
            .map(|(k, _)| k.clone())
            .collect();

        match matching_keys.len() {
            0 => DshCallerResolution::NotFound,
            1 => {
                let entry = g.dsh_call_notes.get_mut(&matching_keys[0]).unwrap();
                entry.consumed = true;
                DshCallerResolution::Unique {
                    agent_id: entry.note.agent_id.clone(),
                    call_id: entry.note.call_id.clone(),
                }
            }
            _ => DshCallerResolution::Ambiguous,
        }
    }
}

fn normalize_mcp_tool_name(raw: &str) -> &str {
    raw.rsplit("__").next().unwrap_or(raw)
}

/// Parses `major.minor.patch` for Claude steer gate (`>= 2.1.333`).
pub fn parse_semver_triple(raw: &str) -> Option<(u64, u64, u64)> {
    for token in raw.split_whitespace() {
        let trimmed = token.trim_start_matches(['v', 'V']);
        let parts: Vec<&str> = trimmed.split('.').collect();
        if parts.len() >= 3 {
            let maj = parts[0].parse::<u64>().ok()?;
            let min = parts[1].parse::<u64>().ok()?;
            let pat_str: String = parts[2]
                .chars()
                .take_while(|c| c.is_ascii_digit())
                .collect();
            let pat = pat_str.parse::<u64>().ok()?;
            return Some((maj, min, pat));
        }
    }
    None
}

/// Returns true iff an OpenCode version string is strictly `>= 2.1` (§1 / §4.1).
pub fn is_opencode_version_supported(version_raw: &str) -> bool {
    parse_semver_major_minor(version_raw).is_some_and(|(maj, min)| maj > 2 || (maj == 2 && min >= 1))
}

/// Fail-Closed OpenCode >= 2.1 gate combining daemon-detected local binary and plugin heartbeat.
/// A plugin heartbeat can NEVER override or bypass a daemon-detected local binary `< 2.1`.
pub fn is_opencode_heartbeat_supported(
    detected_version: Option<&str>,
    hb_version: Option<&str>,
) -> bool {
    if let Some(det) = detected_version {
        if !is_opencode_version_supported(det) {
            return false;
        }
    }
    if let Some(hbv) = hb_version {
        if !is_opencode_version_supported(hbv) {
            return false;
        }
        return true;
    }
    detected_version.is_some_and(is_opencode_version_supported)
}

#[derive(Debug, Clone)]
pub struct MailboxPluginAdapterConfig {
    pub host: String,
    pub client: ClientKind,
    pub project_aliases: BTreeMap<String, String>,
    pub allow_start_session: bool,
    /// Detected local CLI version string (e.g. `1.19.6` or `v2.5.1` for OpenCode version gate).
    pub detected_version: Option<String>,
    pub binary_found: bool,
    /// Whether host hooks (e.g., Claude `PermissionRequest`/`Notification`/`Stop`) are installed.
    pub hooks_installed: bool,
}

/// Shared local-mailbox adapter for Phase 2 clients: Claude Code, DeepSeek Harness (`dsh`),
/// and OpenCode (`>= 2.1`). Delivers via `InboxEngine` (`§5.3`) and observes live plugin presence.
pub struct MailboxPluginAdapter {
    config: Mutex<MailboxPluginAdapterConfig>,
    presence: PluginPresenceRegistry,
    inbox: InboxEngine,
    store: MeshStore,
    pause_gate: Option<PauseGate>,
}

impl MailboxPluginAdapter {
    pub fn new(
        config: MailboxPluginAdapterConfig,
        presence: PluginPresenceRegistry,
        inbox: InboxEngine,
        store: MeshStore,
    ) -> Self {
        Self {
            config: Mutex::new(config),
            presence,
            inbox,
            store,
            pause_gate: None,
        }
    }

    pub fn with_pause_gate(mut self, pause_gate: PauseGate) -> Self {
        self.pause_gate = Some(pause_gate);
        self
    }

    /// Syncs presence files written by sandboxed Claude Code 2.1+ `hooks/register.ts`.
    pub fn sync_claude_file_channel_presence(&self, now_ms: i64) {
        let records = self.inbox.read_claude_presence_files(now_ms);
        for rec in records {
            if rec.ended {
                self.presence
                    .unregister_instance(ClientKind::Claude, &rec.host_instance_id);
                continue;
            }
            let ts = if rec.updated_at_ms > 0 {
                rec.updated_at_ms
            } else {
                now_ms
            };
            self.presence.record_heartbeat(
                PluginPresenceHeartbeat {
                    client: ClientKind::Claude,
                    host_instance_id: rec.host_instance_id,
                    client_version: rec.client_version,
                    plugin_version: Some("0.1.0".into()),
                    host_kind: Some("claude_file_channel".into()),
                    can_steer: false,
                    can_start_session: false,
                    watch_approval_supported: None,
                    watch_question_supported: None,
                    watch_completion_supported: None,
                    superseded_session_ids: rec.superseded_session_ids,
                    sessions: vec![PluginSessionInfo {
                        session_id: rec.session_id,
                        state: rec.state.unwrap_or(SessionState::Idle),
                        project_key: rec.project_key,
                        title: None,
                        can_steer: false,
                        can_receive: true,
                        updated_at_ms: ts,
                    }],
                },
                ts,
            );
        }
    }

    pub fn update_config(
        &self,
        project_aliases: BTreeMap<String, String>,
        allow_start_session: bool,
    ) {
        let mut g = self.config.lock().unwrap_or_else(|e| e.into_inner());
        g.project_aliases = project_aliases;
        g.allow_start_session = allow_start_session;
    }

    pub fn update_hooks_installed(&self, hooks_installed: bool) {
        self.config
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .hooks_installed = hooks_installed;
    }

    /// P0-1a: Fail-Closed OpenCode >= 2.1 version check.
    /// - If the daemon itself detected a local OpenCode binary `< 2.1`, ALWAYS return `false`
    ///   (a plugin heartbeat can NEVER override or bypass a locally detected `< 2.1` binary!).
    /// - If the session's owning heartbeat reports a version, it MUST also satisfy `>= 2.1`.
    /// - At least one verified version (daemon-detected or heartbeat-reported) MUST satisfy `>= 2.1`.
    fn effective_opencode_version_ok(
        cfg: &MailboxPluginAdapterConfig,
        hb_version: Option<&str>,
    ) -> bool {
        if cfg.client != ClientKind::OpenCode {
            return true;
        }
        is_opencode_heartbeat_supported(cfg.detected_version.as_deref(), hb_version)
    }

    fn build_capabilities(
        cfg: &MailboxPluginAdapterConfig,
        hb: &PluginPresenceHeartbeat,
        sess: &PluginSessionInfo,
        health: InboxHealth,
    ) -> SessionCapabilities {
        if cfg.client == ClientKind::OpenCode
            && !Self::effective_opencode_version_ok(cfg, hb.client_version.as_deref())
        {
            let vm = CapabilityStatus::Unavailable(ReasonCode::VersionMismatch);
            return SessionCapabilities {
                can_send: vm.clone(),
                can_receive: vm.clone(),
                can_wake: vm.clone(),
                can_steer: vm.clone(),
                can_start_session: vm.clone(),
                can_pickup: CapabilityStatus::Supported,
                watch_approval: vm.clone(),
                watch_question: vm.clone(),
                watch_completion: vm,
            };
        }

        let health_err = match health {
            InboxHealth::Corrupt(r) | InboxHealth::Stalled(r) => Some(r),
            InboxHealth::Healthy | InboxHealth::Active => None,
        };

        let can_receive = if let Some(r) = health_err {
            CapabilityStatus::Unavailable(r)
        } else if sess.can_receive {
            CapabilityStatus::Supported
        } else {
            CapabilityStatus::Unavailable(ReasonCode::UnsupportedByClient)
        };

        let can_steer = if let Some(r) = health_err {
            CapabilityStatus::Unavailable(r)
        } else {
            match cfg.client {
                ClientKind::Claude => {
                    let ver_ok = hb
                        .client_version
                        .as_deref()
                        .or(cfg.detected_version.as_deref())
                        .and_then(parse_semver_triple)
                        .is_some_and(|v| v >= CLAUDE_MIN_STEER_PATCH);
                    if ver_ok && (sess.can_steer || hb.can_steer) {
                        CapabilityStatus::Supported
                    } else {
                        CapabilityStatus::Unavailable(ReasonCode::UnsupportedByClient)
                    }
                }
                ClientKind::Dsh => {
                    if sess.can_steer || hb.can_steer {
                        CapabilityStatus::Supported
                    } else {
                        CapabilityStatus::Unavailable(ReasonCode::UnsupportedByClient)
                    }
                }
                ClientKind::OpenCode => {
                    CapabilityStatus::Unavailable(ReasonCode::UnsupportedByClient)
                }
                _ => CapabilityStatus::Unavailable(ReasonCode::UnsupportedByClient),
            }
        };

        let can_start_session = if !cfg.allow_start_session {
            CapabilityStatus::Unavailable(ReasonCode::DisabledByConfig)
        } else if hb.can_start_session {
            CapabilityStatus::Supported
        } else {
            CapabilityStatus::Unavailable(ReasonCode::UnsupportedByClient)
        };

        let (watch_approval, watch_question, watch_completion) = match cfg.client {
            ClientKind::Claude => (
                if cfg.hooks_installed {
                    CapabilityStatus::Supported
                } else {
                    CapabilityStatus::Unavailable(ReasonCode::PluginNotLoaded)
                },
                if cfg.hooks_installed {
                    CapabilityStatus::Supported
                } else {
                    CapabilityStatus::Unavailable(ReasonCode::PluginNotLoaded)
                },
                if cfg.hooks_installed || hb.watch_completion_supported == Some(true) {
                    CapabilityStatus::Supported
                } else if hb.watch_completion_supported == Some(false) {
                    CapabilityStatus::Unavailable(ReasonCode::PluginNotLoaded)
                } else {
                    CapabilityStatus::Unknown
                },
            ),
            ClientKind::Dsh => (
                match hb.watch_approval_supported {
                    Some(true) => CapabilityStatus::Supported,
                    Some(false) => CapabilityStatus::Unavailable(ReasonCode::PluginNotLoaded),
                    None => CapabilityStatus::Unknown,
                },
                match hb.watch_question_supported {
                    Some(true) => CapabilityStatus::Supported,
                    Some(false) => CapabilityStatus::Unavailable(ReasonCode::PluginNotLoaded),
                    None => CapabilityStatus::Unknown,
                },
                match hb.watch_completion_supported {
                    Some(true) => CapabilityStatus::Supported,
                    Some(false) => CapabilityStatus::Unavailable(ReasonCode::UnsupportedByClient),
                    None => CapabilityStatus::Unknown,
                },
            ),
            ClientKind::OpenCode => (
                match hb.watch_approval_supported {
                    Some(true) => CapabilityStatus::Supported,
                    Some(false) => CapabilityStatus::Unavailable(ReasonCode::UnsupportedByClient),
                    None => CapabilityStatus::Unknown,
                },
                match hb.watch_question_supported {
                    Some(true) => CapabilityStatus::Supported,
                    Some(false) => CapabilityStatus::Unavailable(ReasonCode::UnsupportedByClient),
                    None => CapabilityStatus::Unknown,
                },
                match hb.watch_completion_supported {
                    Some(true) => CapabilityStatus::Supported,
                    Some(false) => CapabilityStatus::Unavailable(ReasonCode::PluginNotLoaded),
                    None => CapabilityStatus::Unknown,
                },
            ),
            _ => (
                CapabilityStatus::Unknown,
                CapabilityStatus::Unknown,
                CapabilityStatus::Unknown,
            ),
        };

        SessionCapabilities {
            can_send: CapabilityStatus::Supported,
            can_receive: can_receive.clone(),
            can_wake: can_receive,
            can_steer,
            can_start_session,
            can_pickup: CapabilityStatus::Supported,
            watch_approval,
            watch_question,
            watch_completion,
        }
    }
}

impl ClientAdapter for MailboxPluginAdapter {
    fn client(&self) -> ClientKind {
        self.config.lock().unwrap_or_else(|e| e.into_inner()).client
    }

    fn uses_local_mailbox(&self) -> bool {
        true
    }

    fn list_sessions(&self) -> Vec<SessionRecord> {
        let cfg = self.config.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let now_ms = now_epoch_ms();
        if cfg.client == ClientKind::Claude {
            self.sync_claude_file_channel_presence(now_ms);
        }
        let live = self.presence.live_instances(cfg.client, now_ms);
        let mut by_id: BTreeMap<String, SessionRecord> = BTreeMap::new();

        for hb in live {
            for sess in &hb.sessions {
                let Ok(address) = Address::new(&cfg.host, cfg.client, &sess.session_id) else {
                    continue;
                };
                let health = self
                    .inbox
                    .inspect_session_health(cfg.client, &sess.session_id, now_ms);
                let caps = Self::build_capabilities(&cfg, &hb, sess, health);
                let alias = sess.project_key.as_deref().and_then(|k| {
                    cfg.project_aliases
                        .get(k)
                        .cloned()
                        .or_else(|| crate::adapters::safe_folder_basename_alias(k))
                });
                let updated = if sess.updated_at_ms > 0 {
                    sess.updated_at_ms
                } else {
                    now_ms
                };
                by_id.insert(
                    sess.session_id.clone(),
                    SessionRecord {
                        address,
                        state: sess.state.clone(),
                        project_alias: alias,
                        title: sess
                            .title
                            .as_deref()
                            .and_then(crate::adapters::sanitize_session_title),
                        capabilities: caps,
                        updated_at_ms: updated,
                    },
                );
            }
        }

        let mut out: Vec<SessionRecord> = by_id.into_values().collect();
        out.sort_by_key(|a| std::cmp::Reverse(a.updated_at_ms));
        out.truncate(MAX_LISTED_PLUGIN_SESSIONS);
        out
    }

    fn deliver<'a>(
        &'a self,
        to_session: &'a str,
        msg_id: &'a str,
        framed_prompt: &'a str,
        delivery: DeliveryMode,
    ) -> Pin<Box<dyn Future<Output = AdapterDeliveryResult> + Send + 'a>> {
        let local_host = self
            .config
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .host
            .clone();
        Box::pin(async move {
            self.deliver_mailbox(&local_host, to_session, msg_id, framed_prompt, delivery)
                .await
        })
    }

    fn deliver_mailbox<'a>(
        &'a self,
        from_host: &'a str,
        to_session: &'a str,
        msg_id: &'a str,
        framed_prompt: &'a str,
        delivery: DeliveryMode,
    ) -> Pin<Box<dyn Future<Output = AdapterDeliveryResult> + Send + 'a>> {
        Box::pin(async move {
            let cfg = self.config.lock().unwrap_or_else(|e| e.into_inner()).clone();
            let now_ms = now_epoch_ms();
            if cfg.client == ClientKind::Claude {
                let inbox_sync = self.inbox.clone();
                let presence_sync = self.presence.clone();
                let _ = tokio::task::spawn_blocking(move || {
                    for rec in inbox_sync.read_claude_presence_files(now_ms) {
                        if rec.ended {
                            presence_sync
                                .unregister_instance(ClientKind::Claude, &rec.host_instance_id);
                            continue;
                        }
                        let ts = if rec.updated_at_ms > 0 {
                            rec.updated_at_ms
                        } else {
                            now_ms
                        };
                        presence_sync.record_heartbeat(
                            PluginPresenceHeartbeat {
                                client: ClientKind::Claude,
                                host_instance_id: rec.host_instance_id,
                                client_version: rec.client_version,
                                plugin_version: Some("0.1.0".into()),
                                host_kind: Some("claude_file_channel".into()),
                                can_steer: false,
                                can_start_session: false,
                                watch_approval_supported: None,
                                watch_question_supported: None,
                                watch_completion_supported: None,
                                superseded_session_ids: rec.superseded_session_ids,
                                sessions: vec![PluginSessionInfo {
                                    session_id: rec.session_id,
                                    state: rec.state.unwrap_or(SessionState::Idle),
                                    project_key: rec.project_key,
                                    title: None,
                                    can_steer: false,
                                    can_receive: true,
                                    updated_at_ms: ts,
                                }],
                            },
                            ts,
                        );
                    }
                })
                .await;
            }

            // 1. Verify a live plugin actually owns `to_session` FIRST so OpenCode version check
            // binds to the EXACT owning instance's heartbeat (not arbitrary HashMap order, P0-1a)!
            let live = self.presence.live_instances(cfg.client, now_ms);
            let owning_sess = live
                .iter()
                .flat_map(|hb| hb.sessions.iter().map(move |s| (hb, s)))
                .find(|(_, s)| s.session_id == to_session);
            let Some((hb, sess)) = owning_sess else {
                // Even when no plugin is live, report VersionMismatch for OpenCode < 2.1.
                if cfg.client == ClientKind::OpenCode
                    && !Self::effective_opencode_version_ok(&cfg, None)
                {
                    return AdapterDeliveryResult::NeedsPickup {
                        reason: "opencode_version_mismatch".into(),
                    };
                }
                return AdapterDeliveryResult::NeedsPickup {
                    reason: if live.is_empty() {
                        "plugin_not_loaded".into()
                    } else {
                        "session_not_present_in_plugin".into()
                    },
                };
            };

            // 2. Enforce OpenCode >= 2.1 version gate using BOTH detected binary & owning instance heartbeat!
            if cfg.client == ClientKind::OpenCode
                && !Self::effective_opencode_version_ok(&cfg, hb.client_version.as_deref())
            {
                return AdapterDeliveryResult::NeedsPickup {
                    reason: "opencode_version_mismatch".into(),
                };
            }

            if delivery == DeliveryMode::Steer {
                let steer_ok = match cfg.client {
                    ClientKind::Claude => {
                        let ver_ok = hb
                            .client_version
                            .as_deref()
                            .or(cfg.detected_version.as_deref())
                            .and_then(parse_semver_triple)
                            .is_some_and(|v| v >= CLAUDE_MIN_STEER_PATCH);
                        ver_ok && (sess.can_steer || hb.can_steer)
                    }
                    ClientKind::Dsh => sess.can_steer || hb.can_steer,
                    _ => false,
                };
                if !steer_ok {
                    return AdapterDeliveryResult::NeedsPickup {
                        reason: "steer_unsupported_by_client".into(),
                    };
                }
            }

            // 3. Check session inbox health (`InboxCorrupt` / `PluginStalled`) before publishing.
            match self.inbox.inspect_session_health(cfg.client, to_session, now_ms) {
                InboxHealth::Corrupt(_) => {
                    return AdapterDeliveryResult::NeedsPickup {
                        reason: "inbox_corrupt".into(),
                    };
                }
                InboxHealth::Stalled(_) => {
                    return AdapterDeliveryResult::NeedsPickup {
                        reason: "plugin_stalled".into(),
                    };
                }
                InboxHealth::Healthy | InboxHealth::Active => {}
            }

            // P1-4: Look up `expires_at_ms` by EXACT composite PK `(from_host, msg_id)`!
            let store_lookup = self.store.clone();
            let fh_lookup = from_host.to_owned();
            let mid_lookup = msg_id.to_owned();
            let Ok(Ok(Some(expires_at_ms))) = tokio::task::spawn_blocking(move || {
                store_lookup.lookup_inbound_mailbox_meta(&fh_lookup, &mid_lookup)
            })
            .await
            else {
                return AdapterDeliveryResult::NeedsPickup {
                    reason: "inbound_ledger_row_missing".into(),
                };
            };

            // 4. Publish `<msg_id>.json` atomically into `~/.agent-mesh/inbox/<client>/<session_id>/`.
            let is_file_channel = hb.host_kind.as_deref() == Some("claude_file_channel");
            let current_pause_epoch = self.pause_gate.as_ref().map(|g| g.snapshot().pause_epoch);
            let msg_file = InboxMessageFile {
                from_host: from_host.to_owned(),
                msg_id: msg_id.to_owned(),
                client: cfg.client,
                session_id: to_session.to_owned(),
                framed_prompt: framed_prompt.to_owned(),
                delivery: match delivery {
                    DeliveryMode::Steer => "steer".to_owned(),
                    DeliveryMode::Queue => "queue".to_owned(),
                },
                created_at_ms: now_ms,
                expires_at_ms,
                pause_epoch: current_pause_epoch,
            };
            let inbox_pub = self.inbox.clone();
            let pub_res = tokio::task::spawn_blocking(move || inbox_pub.publish_message(&msg_file))
                .await;
            if !matches!(pub_res, Ok(Ok(_))) {
                return AdapterDeliveryResult::NeedsPickup {
                    reason: "inbox_publish_failed".into(),
                };
            }

            // 5. Wait bounded (`<= 15s`) for the thin JS plugin to claim, dispatch, and report result.
            let deadline = Instant::now() + PLUGIN_DELIVERY_WAIT_TIMEOUT;
            let notifier = self.presence.dispatch_notifier();
            let mut marked_file_dispatching = false;
            loop {
                if is_file_channel {
                    // Sandboxed Claude Code 2.1+ `hooks/register.ts` reports `.dispatching` & `.result.json`
                    // via `$.fs.write` because Claude forbids `node:child_process` inside hook modules.
                    let inb_poll = self.inbox.clone();
                    let st_poll = self.store.clone();
                    let fh_poll = from_host.to_owned();
                    let mid_poll = msg_id.to_owned();
                    let sess_poll = to_session.to_owned();
                    let client_poll = cfg.client;
                    let expected_to = format!("{}/{}/{}", cfg.host, cfg.client.as_str(), to_session);
                    let need_disp = !marked_file_dispatching;
                    let ts_poll = now_epoch_ms();
                    if let Ok((saw_disp, res_opt)) = tokio::task::spawn_blocking(move || {
                        let mut saw_d = false;
                        if need_disp
                            && inb_poll
                                .read_external_dispatching(client_poll, &sess_poll, &mid_poll)
                                .is_some()
                        {
                            saw_d = true;
                            let _ = st_poll.try_transition_inbound_to_dispatching_owned(
                                &fh_poll,
                                &mid_poll,
                                &expected_to,
                                ts_poll,
                            );
                        }
                        let rf = inb_poll.read_external_result(client_poll, &sess_poll, &mid_poll);
                        if let Some(ref res) = rf {
                            let _ = st_poll.reconcile_inbound_monotonic_owned(
                                &fh_poll,
                                &mid_poll,
                                &expected_to,
                                res.state,
                                res.reason.clone(),
                                res.turn_id.clone(),
                                ts_poll,
                            );
                            let _ = inb_poll
                                .cleanup_file_channel_message(client_poll, &sess_poll, &mid_poll);
                        }
                        (saw_d, rf)
                    })
                    .await
                    {
                        if saw_disp {
                            marked_file_dispatching = true;
                        }
                        if let Some(res) = res_opt {
                            match res.state {
                                MessageState::Refused | MessageState::Expired => {
                                    return AdapterDeliveryResult::NeedsPickup {
                                        reason: res
                                            .reason
                                            .unwrap_or_else(|| res.state.as_str().to_owned()),
                                    };
                                }
                                MessageState::Uncertain => {
                                    return AdapterDeliveryResult::Uncertain {
                                        reason: res
                                            .reason
                                            .unwrap_or_else(|| "plugin_reported_uncertain".into()),
                                    };
                                }
                                s if s.is_confirmed_terminal() => {
                                    return AdapterDeliveryResult::Confirmed {
                                        state: res.state,
                                        turn_id: res.turn_id,
                                        reason: res.reason,
                                    };
                                }
                                _ => {}
                            }
                        }
                    }
                }

                let st_poll = self.store.clone();
                let fh_poll = from_host.to_owned();
                let mid_poll = msg_id.to_owned();
                if let Ok(Ok(Some(receipt))) = tokio::task::spawn_blocking(move || {
                    st_poll.get_inbound_receipt(&fh_poll, &mid_poll)
                })
                .await
                {
                    // P1-6: Check Refused/Expired BEFORE `is_confirmed_terminal()` so refused/expired
                    // replies degrade cleanly to `NeedsPickup` (`StoredForPickup`) instead of being lost!
                    match receipt.state {
                        MessageState::Refused | MessageState::Expired => {
                            return AdapterDeliveryResult::NeedsPickup {
                                reason: receipt
                                    .reason
                                    .unwrap_or_else(|| receipt.state.as_str().to_owned()),
                            };
                        }
                        MessageState::Uncertain => {
                            return AdapterDeliveryResult::Uncertain {
                                reason: receipt
                                    .reason
                                    .unwrap_or_else(|| "plugin_reported_uncertain".into()),
                            };
                        }
                        s if s.is_confirmed_terminal() => {
                            return AdapterDeliveryResult::Confirmed {
                                state: receipt.state,
                                turn_id: receipt.turn_id,
                                reason: receipt.reason,
                            };
                        }
                        _ => {}
                    }
                }

                let now_inst = Instant::now();
                if now_inst >= deadline {
                    break;
                }
                let wait = (deadline - now_inst).min(Duration::from_millis(200));
                let _ = tokio::time::timeout(wait, notifier.notified()).await;
            }

            // 6. Timeout reached: distinguish unclaimed (safe to atomically withdraw via untaken `.claim`!)
            // vs already claimed/dispatching (MUST stay Uncertain and NEVER resend!).
            let inbox_to = self.inbox.clone();
            let fh_to = from_host.to_owned();
            let mid_to = msg_id.to_owned();
            let sess_to = to_session.to_owned();
            let client_to = cfg.client;
            let ts_to = now_epoch_ms();
            let withdrew = tokio::task::spawn_blocking(move || {
                if is_file_channel {
                    inbox_to.try_withdraw_file_channel_dekker(
                        client_to, &sess_to, &fh_to, &mid_to, ts_to,
                    )
                } else {
                    inbox_to.try_claim_untaken(client_to, &sess_to, &fh_to, &mid_to, ts_to)
                }
            })
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or(false);

            if withdrew {
                AdapterDeliveryResult::NeedsPickup {
                    reason: "plugin_claim_timeout".into(),
                }
            } else {
                AdapterDeliveryResult::Uncertain {
                    reason: "plugin_dispatch_timeout".into(),
                }
            }
        })
    }

    fn start_session<'a>(
        &'a self,
        _msg_id: &'a str,
        _folder_path: &'a Path,
        _model: Option<&'a str>,
        _framed_prompt: &'a str,
    ) -> Pin<Box<dyn Future<Output = AdapterStartResult> + Send + 'a>> {
        Box::pin(async move {
            AdapterStartResult::ExplicitFailure {
                reason: "start_session_unsupported_by_mailbox_plugin".into(),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn opencode_version_gate_enforces_2_1_minimum() {
        assert!(!is_opencode_version_supported("1.19.6"));
        assert!(!is_opencode_version_supported("v2.0.9"));
        assert!(is_opencode_version_supported("2.1.0"));
        assert!(is_opencode_version_supported("v2.5.1"));
        assert!(is_opencode_version_supported("opencode v2.5.1"));
    }

    #[test]
    fn dsh_call_note_resolves_unique_and_refuses_concurrent_ambiguous_f05() {
        let reg = PluginPresenceRegistry::new();
        let now = 1_798_200_000_000;
        let host_pid = Some(4242);
        assert_eq!(
            reg.resolve_dsh_caller("mesh_send", Some("hash-1"), host_pid, now),
            DshCallerResolution::NotFound
        );
        // P0-2: Missing host_pid or args_hash MUST be rejected at registration AND resolution!
        assert!(!reg.record_dsh_call_note(
            DshCallNote {
                host_instance_id: "dsh-1".into(),
                host_pid: None,
                call_id: "call-bad".into(),
                agent_id: "agent-a".into(),
                tool_name: "mcp__agent-mesh__mesh_send".into(),
                args_hash: Some("hash-1".into()),
                ts_ms: now,
            },
            now,
        ));
        assert!(reg.record_dsh_call_note(
            DshCallNote {
                host_instance_id: "dsh-1".into(),
                host_pid,
                call_id: "call-a".into(),
                agent_id: "agent-a".into(),
                tool_name: "mcp__agent-mesh__mesh_send".into(),
                args_hash: Some("hash-1".into()),
                ts_ms: now,
            },
            now,
        ));
        assert_eq!(
            reg.resolve_dsh_caller("mesh_send", None, host_pid, now + 100),
            DshCallerResolution::NotFound
        );
        assert_eq!(
            reg.resolve_dsh_caller("mesh_send", Some("wrong-hash"), host_pid, now + 100),
            DshCallerResolution::NotFound
        );
        // Different dsh host PID MUST NOT match!
        assert_eq!(
            reg.resolve_dsh_caller("mesh_send", Some("hash-1"), Some(9999), now + 100),
            DshCallerResolution::NotFound
        );
        // Single-use claim: resolves once, then a second call (e.g. while agent-a is long-polling)
        // MUST get NotFound instead of impersonating agent-a!
        assert_eq!(
            reg.resolve_dsh_caller("mesh_send", Some("hash-1"), host_pid, now + 100),
            DshCallerResolution::Unique {
                agent_id: "agent-a".into(),
                call_id: "call-a".into()
            }
        );
        assert_eq!(
            reg.resolve_dsh_caller("mesh_send", Some("hash-1"), host_pid, now + 150),
            DshCallerResolution::NotFound
        );

        // Concurrent two unconsumed sessions invoking the SAME tool with the SAME args_hash -> Ambiguous!
        assert!(reg.record_dsh_call_note(
            DshCallNote {
                host_instance_id: "dsh-1".into(),
                host_pid,
                call_id: "call-c".into(),
                agent_id: "agent-c".into(),
                tool_name: "mcp__agent-mesh__mesh_send".into(),
                args_hash: Some("hash-2".into()),
                ts_ms: now + 200,
            },
            now + 200,
        ));
        assert!(reg.record_dsh_call_note(
            DshCallNote {
                host_instance_id: "dsh-1".into(),
                host_pid,
                call_id: "call-d".into(),
                agent_id: "agent-d".into(),
                tool_name: "mcp__agent-mesh__mesh_send".into(),
                args_hash: Some("hash-2".into()),
                ts_ms: now + 210,
            },
            now + 210,
        ));
        assert_eq!(
            reg.resolve_dsh_caller("mesh_send", Some("hash-2"), host_pid, now + 220),
            DshCallerResolution::Ambiguous
        );
        reg.clear_dsh_call_note("call-c");
        assert_eq!(
            reg.resolve_dsh_caller("mesh_send", Some("hash-2"), host_pid, now + 230),
            DshCallerResolution::Unique {
                agent_id: "agent-d".into(),
                call_id: "call-d".into()
            }
        );
    }

    #[test]
    fn claude_resume_superseded_session_detected_and_restored_on_roundtrip_f02() {
        let reg = PluginPresenceRegistry::new();
        let now = 1_798_200_000_000;
        reg.record_heartbeat(
            PluginPresenceHeartbeat {
                client: ClientKind::Claude,
                host_instance_id: "claude-1".into(),
                client_version: Some("2.1.347".into()),
                plugin_version: Some("0.1.0".into()),
                host_kind: Some("terminal".into()),
                can_steer: false,
                can_start_session: false,
                watch_approval_supported: None,
                watch_question_supported: None,
                watch_completion_supported: Some(true),
                superseded_session_ids: vec!["old-sess-1".into()],
                sessions: vec![PluginSessionInfo {
                    session_id: "resumed-sess-2".into(),
                    state: SessionState::Idle,
                    project_key: None,
                    title: None,
                    can_steer: false,
                    can_receive: true,
                    updated_at_ms: now,
                }],
            },
            now,
        );
        assert_eq!(
            reg.claude_session_superseded_by("old-sess-1", now + 1000).as_deref(),
            Some("resumed-sess-2")
        );
        assert_eq!(reg.claude_session_superseded_by("resumed-sess-2", now + 1000), None);

        // P1-5: Resuming BACK from `resumed-sess-2` -> `old-sess-1` MUST restore `old-sess-1`
        // and mark `resumed-sess-2` as superseded instead of locking out `old-sess-1`!
        reg.record_heartbeat(
            PluginPresenceHeartbeat {
                client: ClientKind::Claude,
                host_instance_id: "claude-1".into(),
                client_version: Some("2.1.347".into()),
                plugin_version: Some("0.1.0".into()),
                host_kind: Some("terminal".into()),
                can_steer: false,
                can_start_session: false,
                watch_approval_supported: None,
                watch_question_supported: None,
                watch_completion_supported: Some(true),
                superseded_session_ids: vec!["resumed-sess-2".into()],
                sessions: vec![PluginSessionInfo {
                    session_id: "old-sess-1".into(),
                    state: SessionState::Idle,
                    project_key: None,
                    title: None,
                    can_steer: false,
                    can_receive: true,
                    updated_at_ms: now + 2000,
                }],
            },
            now + 2000,
        );
        assert_eq!(reg.claude_session_superseded_by("old-sess-1", now + 2500), None);
        assert_eq!(
            reg.claude_session_superseded_by("resumed-sess-2", now + 2500)
                .as_deref(),
            Some("old-sess-1")
        );
    }
}
