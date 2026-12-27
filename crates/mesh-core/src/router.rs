use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use mesh_platform::{detect_running_client_processes, verify_allowed_folder};
use mesh_protocol::{
    business_fingerprint, frame_inbound_prompt, Address, CallerContext, CapabilityStatus,
    ClientKind, DeliveryMode, Envelope, HealthResponse, MeshConfig, MessageState, OpType,
    PeerSessionsResponse, PickupReply, ProtocolError, Receipt, SessionCapabilities, SessionRecord,
    SessionState, StartRequest, TailscaleLinkKind,
};
use mesh_store::{
    InboundBeginOutcome, InboundDeliverRequest, InboundStartRequest, MeshStore,
    OutboundBeginOutcome, OutboundBeginRequest, StartupRecoveryReport, StoreError,
};
use mesh_watch::{
    append_shadow_comparison_log, ApprovalSource, IngestOutcome, WatchEngine, WatchEvent,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use thiserror::Error;
use tokio::sync::Notify;
use uuid::Uuid;

use crate::adapters::{
    AntigravityConversationSummary, DshCallNote, DshCallerResolution, PluginPresenceHeartbeat,
    PluginPresenceRegistry, SidecarCommandResult, SidecarRegistration, SidecarRegistry,
};
use crate::http_transport::{PeerHttpClient, TransportError};
use crate::inbox::{now_epoch_ms, InboxEngine, InboxError, RecoveryOutcome};
use crate::pause_gate::{GateError, PauseGate};

pub const DEFAULT_MESSAGE_TTL_MS: i64 = 10 * 60 * 1000;
pub const MAX_LONG_POLL_SEC: u64 = 20;
const RECENT_MESSAGES_CAP: usize = 10;

#[derive(Debug, Error)]
pub enum RouterError {
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    #[error("forbidden: {0}")]
    Forbidden(String),
    #[error("tailscale peer link unavailable or identity drift")]
    TailscaleUnavailable,
    #[error("protocol error: {0}")]
    Protocol(#[from] ProtocolError),
    #[error("store error: {0}")]
    Store(#[from] StoreError),
    #[error("pause gate error: {0}")]
    Gate(#[from] GateError),
    #[error("inbox error: {0}")]
    Inbox(#[from] InboxError),
    #[error("transport error: {0}")]
    Transport(#[from] TransportError),
}

async fn run_store<T, F>(f: F) -> Result<T, RouterError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, StoreError> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|_| RouterError::Store(StoreError::ActorClosed))?
        .map_err(RouterError::Store)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdapterDeliveryResult {
    Confirmed {
        state: MessageState,
        turn_id: Option<String>,
        reason: Option<String>,
    },
    NeedsPickup {
        reason: String,
    },
    Uncertain {
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdapterStartResult {
    Created { session_id: String },
    ExplicitFailure { reason: String },
    Uncertain { reason: String },
}

pub trait ClientAdapter: Send + Sync {
    fn client(&self) -> ClientKind;
    /// Returns `true` when delivery uses the two-phase local file mailbox (`InboxEngine`) where
    /// the external host plugin itself acquires `PauseGate` permit and transitions `received -> dispatching`.
    fn uses_local_mailbox(&self) -> bool {
        false
    }
    fn list_sessions(&self) -> Vec<SessionRecord>;
    fn deliver<'a>(
        &'a self,
        to_session: &'a str,
        msg_id: &'a str,
        framed_prompt: &'a str,
        delivery: DeliveryMode,
    ) -> Pin<Box<dyn Future<Output = AdapterDeliveryResult> + Send + 'a>>;

    /// Extended delivery hook passing authenticated `from_host` for exact composite-PK
    /// `(from_host, msg_id)` lookup in local-mailbox adapters (P1-4).
    fn deliver_mailbox<'a>(
        &'a self,
        _from_host: &'a str,
        to_session: &'a str,
        msg_id: &'a str,
        framed_prompt: &'a str,
        delivery: DeliveryMode,
    ) -> Pin<Box<dyn Future<Output = AdapterDeliveryResult> + Send + 'a>> {
        self.deliver(to_session, msg_id, framed_prompt, delivery)
    }
    fn start_session<'a>(
        &'a self,
        msg_id: &'a str,
        folder_path: &'a Path,
        model: Option<&'a str>,
        framed_prompt: &'a str,
    ) -> Pin<Box<dyn Future<Output = AdapterStartResult> + Send + 'a>>;

    /// Optional read-only reconciliation for `uncertain` deliveries (e.g. Codex `thread/queue/list`).
    /// MUST NEVER re-submit or mutate host state!
    fn reconcile_uncertain<'a>(
        &'a self,
        _to_session: &'a str,
        _msg_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<(MessageState, Option<String>)>> + Send + 'a>> {
        Box::pin(async { None })
    }

    /// Optional read-only reconciliation for `frozen` `start_session` requests (e.g. Antigravity
    /// `tags: ["agentmesh:<msg_id>"]`). Returns the uniquely matched new `session_id` if proven.
    fn reconcile_frozen_start<'a>(
        &'a self,
        _msg_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<String>> + Send + 'a>> {
        Box::pin(async { None })
    }
}

/// Phase 1A simulated adapter supporting deterministic testing of normal delivery,
/// pickup fallback, hung dispatch, and start_session outcomes (`bound`/`retired`/`frozen`).
#[derive(Clone)]
pub struct SimulatedAdapter {
    client: ClientKind,
    host: String,
    state: Arc<Mutex<SimulatedAdapterState>>,
}

#[derive(Debug, Clone)]
pub enum SimulatedStartBehavior {
    Create(String),
    ExplicitFail(String),
    HangUncertain(String),
}

struct SimulatedAdapterState {
    sessions: BTreeMap<String, SessionRecord>,
    deliver_delay: Duration,
    force_pickup: bool,
    force_uncertain: bool,
    start_behavior: SimulatedStartBehavior,
    delivered_prompts: Vec<(String, String, String)>,
}

impl SimulatedAdapter {
    pub fn new(host: impl Into<String>, client: ClientKind) -> Self {
        Self {
            client,
            host: host.into(),
            state: Arc::new(Mutex::new(SimulatedAdapterState {
                sessions: BTreeMap::new(),
                deliver_delay: Duration::ZERO,
                force_pickup: false,
                force_uncertain: false,
                start_behavior: SimulatedStartBehavior::Create("sim-new-1".into()),
                delivered_prompts: Vec::new(),
            })),
        }
    }

    pub fn add_session(&self, session_id: &str, state: SessionState, title: Option<String>) {
        let mut g = self.state.lock().unwrap();
        let mut caps = SessionCapabilities::all_unknown();
        caps.can_send = mesh_protocol::CapabilityStatus::Supported;
        caps.can_receive = mesh_protocol::CapabilityStatus::Supported;
        caps.can_pickup = mesh_protocol::CapabilityStatus::Supported;
        g.sessions.insert(
            session_id.to_owned(),
            SessionRecord {
                address: Address::new(&self.host, self.client, session_id).unwrap(),
                state,
                project_alias: None,
                title,
                capabilities: caps,
                updated_at_ms: now_epoch_ms(),
            },
        );
    }

    pub fn add_session_record(&self, record: SessionRecord) {
        self.state
            .lock()
            .unwrap()
            .sessions
            .insert(record.address.session_id.clone(), record);
    }

    pub fn set_deliver_delay(&self, delay: Duration) {
        self.state.lock().unwrap().deliver_delay = delay;
    }

    pub fn set_force_pickup(&self, force: bool) {
        self.state.lock().unwrap().force_pickup = force;
    }

    pub fn set_force_uncertain(&self, force: bool) {
        self.state.lock().unwrap().force_uncertain = force;
    }

    pub fn set_start_behavior(&self, behavior: SimulatedStartBehavior) {
        self.state.lock().unwrap().start_behavior = behavior;
    }

    pub fn delivered_prompts(&self) -> Vec<(String, String, String)> {
        self.state.lock().unwrap().delivered_prompts.clone()
    }
}

impl ClientAdapter for SimulatedAdapter {
    fn client(&self) -> ClientKind {
        self.client
    }

    fn list_sessions(&self) -> Vec<SessionRecord> {
        self.state.lock().unwrap().sessions.values().cloned().collect()
    }

    fn deliver<'a>(
        &'a self,
        to_session: &'a str,
        msg_id: &'a str,
        framed_prompt: &'a str,
        delivery: DeliveryMode,
    ) -> Pin<Box<dyn Future<Output = AdapterDeliveryResult> + Send + 'a>> {
        Box::pin(async move {
            let (delay, force_pickup, force_uncertain, exists) = {
                let g = self.state.lock().unwrap();
                (
                    g.deliver_delay,
                    g.force_pickup,
                    g.force_uncertain,
                    g.sessions.contains_key(to_session),
                )
            };
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            if force_uncertain {
                return AdapterDeliveryResult::Uncertain {
                    reason: "simulated_uncertain".into(),
                };
            }
            if force_pickup || !exists {
                return AdapterDeliveryResult::NeedsPickup {
                    reason: if !exists {
                        "target_session_offline".into()
                    } else {
                        "simulated_pickup_only".into()
                    },
                };
            }
            self.state.lock().unwrap().delivered_prompts.push((
                to_session.to_owned(),
                msg_id.to_owned(),
                framed_prompt.to_owned(),
            ));
            let st = match delivery {
                DeliveryMode::Queue => MessageState::Queued,
                DeliveryMode::Steer => MessageState::Steered,
            };
            AdapterDeliveryResult::Confirmed {
                state: st,
                turn_id: Some(format!("turn-{msg_id}")),
                reason: None,
            }
        })
    }

    fn start_session<'a>(
        &'a self,
        msg_id: &'a str,
        _folder_path: &'a Path,
        _model: Option<&'a str>,
        framed_prompt: &'a str,
    ) -> Pin<Box<dyn Future<Output = AdapterStartResult> + Send + 'a>> {
        Box::pin(async move {
            let behavior = self.state.lock().unwrap().start_behavior.clone();
            match behavior {
                SimulatedStartBehavior::Create(sid) => {
                    self.add_session(&sid, SessionState::Running, None);
                    self.state.lock().unwrap().delivered_prompts.push((
                        sid.clone(),
                        msg_id.to_owned(),
                        framed_prompt.to_owned(),
                    ));
                    AdapterStartResult::Created { session_id: sid }
                }
                SimulatedStartBehavior::ExplicitFail(reason) => {
                    AdapterStartResult::ExplicitFailure { reason }
                }
                SimulatedStartBehavior::HangUncertain(reason) => {
                    AdapterStartResult::Uncertain { reason }
                }
            }
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IpcRole {
    Mcp,
    Hook,
    InboxPlugin,
    Sidecar,
    Admin,
}

#[derive(Debug, Clone)]
pub struct SendParams {
    pub caller: CallerContext,
    pub to: Address,
    pub text: String,
    pub delivery: DeliveryMode,
    pub require_reply: bool,
    pub idempotency_key: Option<String>,
    pub requested_grant: Option<u32>,
    pub proven_human_turn: bool,
}

#[derive(Debug, Clone)]
pub struct ReplyParams {
    pub caller: CallerContext,
    pub reply_to: String,
    pub text: String,
    pub require_reply: bool,
    pub idempotency_key: Option<String>,
    pub requested_grant: Option<u32>,
}

#[derive(Debug, Clone)]
pub struct StartSessionParams {
    pub caller: CallerContext,
    pub host: String,
    pub client: ClientKind,
    pub folder_id: String,
    pub text: String,
    pub model: Option<String>,
    pub require_reply: bool,
    pub idempotency_key: Option<String>,
    pub requested_grant: Option<u32>,
    pub proven_human_turn: bool,
}

#[derive(Debug, Clone)]
pub struct FullStartupRecovery {
    pub inbox_results: Vec<(ClientKind, String, RecoveryOutcome)>,
    pub store_report: StartupRecoveryReport,
}

/// Strictly sanitized communication history entry for the native tray menu (§8).
/// Contains ZERO message text, prompts, or secrets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecentMessageSummary {
    pub msg_id: String,
    pub from: String,
    pub to: String,
    pub state: MessageState,
    pub timestamp_ms: i64,
}

pub struct MeshRouter {
    config: RwLock<MeshConfig>,
    store: MeshStore,
    pause_gate: PauseGate,
    inbox: InboxEngine,
    watch: Arc<Mutex<WatchEngine>>,
    sidecars: SidecarRegistry,
    plugin_presence: PluginPresenceRegistry,
    logs_dir: RwLock<Option<PathBuf>>,
    recent_messages: Mutex<VecDeque<RecentMessageSummary>>,
    pickup_notify: Arc<Notify>,
    adapters: RwLock<BTreeMap<ClientKind, Arc<dyn ClientAdapter>>>,
    peer_client: RwLock<PeerHttpClient>,
    tailscale_healthy: AtomicBool,
    tailscale_link: RwLock<TailscaleLinkKind>,
}

impl MeshRouter {
    pub fn new(
        config: MeshConfig,
        store: MeshStore,
        pause_gate: PauseGate,
        inbox: InboxEngine,
    ) -> Result<Self, RouterError> {
        let peer_client = PeerHttpClient::from_config(&config)?;
        let mut watch_engine =
            WatchEngine::new(config.watch.clone(), config.project_aliases.clone());
        // P1-06: Register default single authoritative approval source for every client at startup!
        let local_host = config.host.clone();
        watch_engine.set_initial_approval_source(
            &local_host,
            ClientKind::Codex,
            ApprovalSource::PrimaryHook,
        );
        watch_engine.set_initial_approval_source(
            &local_host,
            ClientKind::Claude,
            ApprovalSource::PrimaryHook,
        );
        watch_engine.set_initial_approval_source(
            &local_host,
            ClientKind::Antigravity,
            ApprovalSource::NativeReadOnly,
        );
        watch_engine.set_initial_approval_source(
            &local_host,
            ClientKind::Dsh,
            ApprovalSource::NativeReadOnly,
        );
        watch_engine.set_initial_approval_source(
            &local_host,
            ClientKind::OpenCode,
            ApprovalSource::NativeReadOnly,
        );

        let watch = Arc::new(Mutex::new(watch_engine));
        Ok(Self {
            config: RwLock::new(config),
            store,
            pause_gate,
            inbox,
            watch,
            sidecars: SidecarRegistry::new(),
            plugin_presence: PluginPresenceRegistry::new(),
            logs_dir: RwLock::new(None),
            recent_messages: Mutex::new(VecDeque::new()),
            pickup_notify: Arc::new(Notify::new()),
            adapters: RwLock::new(BTreeMap::new()),
            peer_client: RwLock::new(peer_client),
            tailscale_healthy: AtomicBool::new(true),
            tailscale_link: RwLock::new(TailscaleLinkKind::Unknown),
        })
    }

    pub fn config(&self) -> MeshConfig {
        self.config.read().unwrap().clone()
    }

    pub fn store(&self) -> &MeshStore {
        &self.store
    }

    pub fn pause_gate(&self) -> &PauseGate {
        &self.pause_gate
    }

    pub fn inbox(&self) -> &InboxEngine {
        &self.inbox
    }

    pub fn watch(&self) -> &Arc<Mutex<WatchEngine>> {
        &self.watch
    }

    pub fn sidecars(&self) -> &SidecarRegistry {
        &self.sidecars
    }

    pub fn plugin_presence(&self) -> &PluginPresenceRegistry {
        &self.plugin_presence
    }

    pub fn set_logs_dir(&self, dir: PathBuf) {
        *self.logs_dir.write().unwrap() = Some(dir);
    }

    /// Syncs presence & watch-event files written by Claude Code 2.1+ sandboxed `hooks/register.ts`.
    pub fn sync_claude_file_channel(&self, now_ms: i64) {
        let records = self.inbox.read_claude_presence_files(now_ms);
        for rec in records {
            if rec.ended {
                self.plugin_presence
                    .unregister_instance(ClientKind::Claude, &rec.host_instance_id);
                continue;
            }
            let ts = if rec.updated_at_ms > 0 {
                rec.updated_at_ms
            } else {
                now_ms
            };
            self.plugin_presence.record_heartbeat(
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
                    sessions: vec![crate::adapters::PluginSessionInfo {
                        session_id: rec.session_id,
                        state: rec.state.unwrap_or(mesh_protocol::SessionState::Idle),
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

        let events = self.inbox.drain_claude_event_files();
        if events.is_empty() {
            return;
        }
        let cfg = self.config();
        for ev in events {
            if ev.action == "clear_watch_waits" {
                self.watch.lock().unwrap().clear_session_waits(
                    &cfg.host,
                    ClientKind::Claude,
                    &ev.session_id,
                    None,
                );
            } else if ev.action == "report_watch_event" {
                let kind = match ev.kind.as_deref() {
                    Some("task_done") => mesh_watch::WatchEventKind::TaskDone,
                    Some("task_error") => mesh_watch::WatchEventKind::TaskError,
                    _ => continue,
                };
                let turn_id = ev
                    .turn_id
                    .filter(|t| !t.trim().is_empty())
                    .unwrap_or_else(|| ev.event_ts_ms.to_string());
                let watch_ev = WatchEvent {
                    host: cfg.host.clone(),
                    host_label: cfg.host_label.clone(),
                    client: ClientKind::Claude,
                    session_id: ev.session_id,
                    turn_id: turn_id.clone(),
                    interaction_id: format!("turn_end:{turn_id}"),
                    kind,
                    source: mesh_watch::ApprovalSource::PrimaryHook,
                    project_key: None,
                    interactive_surface: ev.interactive_surface,
                    event_ts_ms: if ev.event_ts_ms > 0 {
                        ev.event_ts_ms
                    } else {
                        now_ms
                    },
                };
                let outcome = {
                    let mut watch = self.watch.lock().unwrap();
                    watch.ingest(watch_ev.clone())
                };
                self.record_shadow_if_enabled(&watch_ev, outcome);
            }
        }
    }

    fn record_shadow_if_enabled(&self, ev: &WatchEvent, outcome: IngestOutcome) {
        let should_log = outcome == IngestOutcome::ShadowRecorded
            || (matches!(
                outcome,
                IngestOutcome::FilteredMeshDriven | IngestOutcome::FilteredHeadless
            ) && self.config().watch.shadow_mode);
        if !should_log {
            return;
        }
        // P1-7: Clone PathBuf and drop RwLockReadGuard BEFORE performing any filesystem I/O!
        let dir_opt = self.logs_dir.read().unwrap().clone();
        if let Some(dir) = dir_opt {
            if mesh_platform::ensure_private_dir(&dir).is_ok() {
                let _ = append_shadow_comparison_log(&dir, ev, outcome);
            }
        }
    }

    fn reject_if_claude_superseded(&self, caller: &CallerContext, now_ms: i64) -> Option<Value> {
        if caller.client == ClientKind::Claude
            && self
                .plugin_presence
                .claude_session_superseded_by(&caller.session_id, now_ms)
                .is_some()
        {
            return Some(json!({
                "ok": false,
                "code": "CALLER_AMBIGUOUS",
                "error": "claude_session_superseded_by_resume",
            }));
        }
        None
    }

    pub fn tailscale_link(&self) -> TailscaleLinkKind {
        self.tailscale_link.read().unwrap().clone()
    }

    pub fn recent_messages(&self, limit: usize) -> Vec<RecentMessageSummary> {
        self.recent_messages
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .rev()
            .take(limit)
            .cloned()
            .collect()
    }

    fn record_recent_message(
        &self,
        msg_id: &str,
        from: &str,
        to: &str,
        state: MessageState,
        timestamp_ms: i64,
    ) {
        let mut g = self
            .recent_messages
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if g.len() >= RECENT_MESSAGES_CAP {
            g.pop_front();
        }
        g.push_back(RecentMessageSummary {
            msg_id: msg_id.to_owned(),
            from: from.to_owned(),
            to: to.to_owned(),
            state,
            timestamp_ms,
        });
    }

    pub fn register_adapter(&self, adapter: Arc<dyn ClientAdapter>) {
        self.adapters
            .write()
            .unwrap()
            .insert(adapter.client(), adapter);
    }

    pub fn set_peer_client(&self, client: PeerHttpClient) {
        *self.peer_client.write().unwrap() = client;
    }

    pub fn set_tailscale_status(&self, healthy: bool, link: TailscaleLinkKind) {
        self.tailscale_healthy.store(healthy, Ordering::SeqCst);
        *self.tailscale_link.write().unwrap() = link;
    }

    pub fn is_tailscale_healthy(&self) -> bool {
        self.tailscale_healthy.load(Ordering::SeqCst)
    }

    /// Atomic hot-reload: validates complete new config before swapping; keeps old config on failure.
    pub fn reload_config(&self, new_cfg: MeshConfig) -> Result<(), RouterError> {
        new_cfg.validate()?;
        let new_client = PeerHttpClient::from_config(&new_cfg)?;
        let watch_cfg = new_cfg.watch.clone();
        let aliases = new_cfg.project_aliases.clone();
        *self.config.write().unwrap() = new_cfg;
        *self.peer_client.write().unwrap() = new_client;
        self.watch
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .update_config(watch_cfg, aliases);
        Ok(())
    }

    /// Critical Startup Recovery Ordering (§5.3 & §6.3):
    /// Step 1: Run mailbox Phase A + Phase B across ALL session inboxes FIRST so confirmed
    /// `.result.json` terminal outcomes sync into SQLite before fallback recovery runs.
    /// P1-04: Conservatively passes `any_live_client_plugin = true` on startup so B0 never
    /// assumes plugins are absent without affirmative OS verification.
    /// Step 2: Run `store.recover_on_startup(now_ms)` for any remaining `in_flight`/`received`/`dispatching`.
    pub fn startup_recover(&self, now_ms: i64) -> Result<FullStartupRecovery, RouterError> {
        let inbox_results = self.inbox.recover_all_inboxes(&self.store, true, now_ms)?;
        let store_report = self.store.recover_on_startup(now_ms)?;
        Ok(FullStartupRecovery {
            inbox_results,
            store_report,
        })
    }

    pub fn health_response(&self, now_ms: i64) -> HealthResponse {
        let cfg = self.config();
        let snap = self.pause_gate.snapshot();
        HealthResponse {
            host: cfg.host,
            version: env!("CARGO_PKG_VERSION").to_owned(),
            paused: snap.paused,
            pause_epoch: snap.pause_epoch,
            server_time_ms: now_ms,
            tailscale_link: self.tailscale_link.read().unwrap().clone(),
        }
    }

    /// Returns sanitized session list for cross-host `/v1/sessions` (omits `title` unless `share_session_titles=true`).
    /// Lists local adapter sessions strictly WITHOUT holding `self.adapters` across I/O
    /// and strictly off Tokio worker threads (`spawn_blocking`).
    pub async fn local_sessions_async(
        &self,
        client_filter: Option<ClientKind>,
    ) -> Vec<SessionRecord> {
        let adapters: Vec<Arc<dyn ClientAdapter>> = {
            let guard = self.adapters.read().unwrap();
            guard
                .values()
                .filter(|a| client_filter.is_none_or(|c| c == a.client()))
                .cloned()
                .collect()
        };
        tokio::task::spawn_blocking(move || {
            let mut out = Vec::new();
            for adapter in adapters {
                out.extend(adapter.list_sessions());
            }
            out
        })
        .await
        .unwrap_or_default()
    }

    /// Computes the deduplicated list of clients genuinely connected/running on this host
    /// (zero archived/historical DB rows).
    pub fn compute_connected_clients(
        &self,
        running_hosts: &[ClientKind],
        now_ms: i64,
    ) -> Vec<ClientKind> {
        let cfg = self.config();
        let has_sidecar = self.sidecars.live_sidecar_count(now_ms) > 0;
        let waits_by_client: BTreeMap<ClientKind, usize> = {
            let w = self.watch.lock().unwrap_or_else(|e| e.into_inner());
            [
                ClientKind::Antigravity,
                ClientKind::Codex,
                ClientKind::Claude,
                ClientKind::Dsh,
                ClientKind::OpenCode,
            ]
            .into_iter()
            .map(|c| (c, w.active_wait_count_by_client(c)))
            .collect()
        };

        let mut out = Vec::new();
        for client in [
            ClientKind::Antigravity,
            ClientKind::Codex,
            ClientKind::Claude,
            ClientKind::Dsh,
            ClientKind::OpenCode,
        ] {
            let enabled = cfg.clients.get(&client).map(|t| t.enabled).unwrap_or(true);
            if !enabled {
                continue;
            }
            let has_wait = waits_by_client.get(&client).copied().unwrap_or(0) > 0;
            let host_running = running_hosts.contains(&client);
            let connected = match client {
                ClientKind::Antigravity => has_sidecar || has_wait || host_running,
                ClientKind::Codex => has_wait || host_running,
                ClientKind::Claude => {
                    self.plugin_presence.has_live_plugin(ClientKind::Claude, now_ms)
                        || has_wait
                        || host_running
                }
                ClientKind::Dsh => {
                    self.plugin_presence.has_live_plugin(ClientKind::Dsh, now_ms)
                        || has_wait
                        || host_running
                }
                ClientKind::OpenCode => {
                    self.plugin_presence.has_live_plugin(ClientKind::OpenCode, now_ms) || has_wait
                }
            };
            if connected {
                out.push(client);
            }
        }
        out
    }

    pub async fn local_connected_clients_async(&self) -> Vec<ClientKind> {
        let running = tokio::task::spawn_blocking(detect_running_client_processes)
            .await
            .unwrap_or_default();
        self.compute_connected_clients(&running, now_epoch_ms())
    }

    pub async fn peer_sessions_response_async(&self) -> PeerSessionsResponse {
        let cfg = self.config();
        let (mut sessions, connected_clients) = tokio::join!(
            self.local_sessions_async(None),
            self.local_connected_clients_async()
        );
        if !cfg.share_session_titles {
            for s in &mut sessions {
                s.title = None;
            }
        } else {
            for s in &mut sessions {
                s.title = s
                    .title
                    .as_deref()
                    .and_then(crate::adapters::sanitize_session_title);
            }
        }
        PeerSessionsResponse {
            host: cfg.host,
            sessions,
            connected_clients,
        }
    }

    /// Queries configured peers over Tailscale HTTP and returns `(any_peer_online, connected_clients)`.
    /// Falls back cleanly to non-idle sessions if talking to an older peer omitting `connected_clients`.
    pub async fn fetch_peer_connected_summary_async(&self) -> (bool, Vec<ClientKind>) {
        if !self.is_tailscale_healthy() {
            return (false, Vec::new());
        }
        let cfg = self.config();
        let client = self.peer_client.read().unwrap().clone();
        let mut any_online = false;
        let mut seen = std::collections::BTreeSet::new();
        for peer_host in cfg.peers.keys() {
            if let Ok(resp) = client.get_sessions(peer_host).await {
                any_online = true;
                if !resp.connected_clients.is_empty() {
                    for c in resp.connected_clients {
                        seen.insert(c);
                    }
                } else {
                    for s in resp.sessions {
                        if matches!(
                            s.state,
                            SessionState::Running
                                | SessionState::WaitingApproval(_)
                                | SessionState::WaitingQuestion
                        ) {
                            seen.insert(s.address.client);
                        }
                    }
                }
            }
        }
        let ordered = [
            ClientKind::Antigravity,
            ClientKind::Codex,
            ClientKind::Claude,
            ClientKind::Dsh,
            ClientKind::OpenCode,
        ]
        .into_iter()
        .filter(|c| seen.contains(c))
        .collect();
        (any_online, ordered)
    }

    /// Queries configured peers over Tailscale HTTP (bounded by `PEER_QUERY_TIMEOUT`).
    pub async fn fetch_peer_sessions_async(
        &self,
        host_filter: Option<&str>,
        client_filter: Option<ClientKind>,
    ) -> Vec<SessionRecord> {
        let mut out = Vec::new();
        if !self.is_tailscale_healthy() {
            return out;
        }
        let cfg = self.config();
        let client = self.peer_client.read().unwrap().clone();
        for peer_host in cfg.peers.keys() {
            if host_filter.is_some_and(|h| h != peer_host) {
                continue;
            }
            if let Ok(resp) = client.get_sessions(peer_host).await {
                for s in resp.sessions {
                    if client_filter.is_none_or(|c| c == s.address.client) {
                        out.push(s);
                    }
                }
            }
        }
        out
    }

    pub async fn handle_list_sessions(
        &self,
        host_filter: Option<&str>,
        client_filter: Option<ClientKind>,
    ) -> Vec<SessionRecord> {
        let cfg = self.config();
        let fetch_local = host_filter.is_none_or(|h| h == cfg.host);
        let (local, remote) = tokio::join!(
            async {
                if fetch_local {
                    self.local_sessions_async(client_filter).await
                } else {
                    Vec::new()
                }
            },
            self.fetch_peer_sessions_async(host_filter, client_filter)
        );
        let mut out = local;
        out.extend(remote);
        out
    }

    pub async fn handle_send(
        &self,
        params: SendParams,
        now_ms: i64,
    ) -> Result<Receipt, RouterError> {
        self.send_with_policy(params, now_ms, false).await
    }

    async fn send_with_policy(
        &self,
        params: SendParams,
        now_ms: i64,
        local_codex_fallback: bool,
    ) -> Result<Receipt, RouterError> {
        params.caller.validate()?;
        params.to.validate()?;
        let cfg = self.config();
        if params.caller.host != cfg.host {
            return Err(RouterError::Forbidden("caller host mismatch".into()));
        }
        if params.text.is_empty() || params.text.len() > cfg.max_text_bytes {
            return Err(RouterError::Protocol(ProtocolError::TextTooLarge {
                len: params.text.len(),
                max: cfg.max_text_bytes,
            }));
        }
        let caller_addr = params.caller.address()?;
        let gate_snap = self.pause_gate.snapshot();
        if gate_snap.shutting_down {
            return Err(RouterError::Gate(GateError::DaemonShuttingDown));
        }
        let memory_paused = gate_snap.is_effectively_paused();

        // A model-generated status report must not silently become a new
        // desktop turn. Match the verified local identity, never a title.
        let local_codex = params.caller.client == ClientKind::Codex
            && params.to.client == ClientKind::Codex
            && params.to.host == cfg.host;
        if local_codex_fallback
            && (!local_codex
                || params.delivery != DeliveryMode::Queue
                || params.idempotency_key.as_ref().is_none_or(|key| {
                    key.trim().is_empty() || key.len() > mesh_protocol::types::MAX_IDEMPOTENCY_KEY_LEN
                }))
        {
            return Err(RouterError::InvalidRequest(
                "local_codex_fallback requires local Codex peers, queue and a stable idempotency_key".into(),
            ));
        }
        let allow_new = !local_codex || local_codex_fallback;
        let fp = business_fingerprint(
            OpType::Send,
            &caller_addr,
            Some(&params.to),
            Some(&params.to.host),
            Some(params.to.client),
            None,
            Some(params.delivery),
            params.require_reply,
            None,
            None,
            &params.text,
        );
        let msg_id = Uuid::new_v4().hyphenated().to_string();
        let expires_at_ms = now_ms + DEFAULT_MESSAGE_TTL_MS;

        let store = self.store.clone();
        let begin_req = OutboundBeginRequest {
            msg_id,
            op_type: OpType::Send,
            caller: caller_addr.clone(),
            to: Some(params.to.clone()),
            to_host: params.to.host.clone(),
            reply_to: None,
            idempotency_key: params.idempotency_key.clone(),
            fingerprint: fp,
            max_hops: cfg.max_hops,
            requested_grant: params.requested_grant,
            proven_human_turn: params.proven_human_turn,
            memory_paused,
            now_ms,
            expires_at_ms,
        };
        let started =
            run_store(move || store.begin_outbound_if_allowed(begin_req, allow_new)).await?;

        let (msg_id, thread_chain_id, budget_grant, to_address) = match started {
            OutboundBeginOutcome::IdempotentHit(receipt) => return Ok(receipt),
            OutboundBeginOutcome::Started {
                msg_id,
                thread_chain_id,
                budget_grant,
                to_address,
            } => (msg_id, thread_chain_id, budget_grant, to_address),
        };

        let envelope = Envelope {
            version: 1,
            msg_id,
            thread_chain_id,
            reply_to: None,
            budget_grant,
            from: caller_addr,
            to: to_address,
            delivery: params.delivery,
            require_reply: params.require_reply,
            text: params.text,
            idempotency_key: params.idempotency_key,
            created_at_ms: now_ms,
            expires_at_ms,
        };

        self.dispatch_outbound_envelope(&cfg.host, envelope, now_ms)
            .await
    }

    pub async fn handle_reply(
        &self,
        params: ReplyParams,
        now_ms: i64,
    ) -> Result<Receipt, RouterError> {
        params.caller.validate()?;
        let cfg = self.config();
        if params.caller.host != cfg.host {
            return Err(RouterError::Forbidden("caller host mismatch".into()));
        }
        if params.text.is_empty() || params.text.len() > cfg.max_text_bytes {
            return Err(RouterError::Protocol(ProtocolError::TextTooLarge {
                len: params.text.len(),
                max: cfg.max_text_bytes,
            }));
        }
        let caller_addr = params.caller.address()?;
        let gate_snap = self.pause_gate.snapshot();
        if gate_snap.shutting_down {
            return Err(RouterError::Gate(GateError::DaemonShuttingDown));
        }
        let memory_paused = gate_snap.is_effectively_paused();

        let fp = business_fingerprint(
            OpType::Reply,
            &caller_addr,
            None,
            None,
            None,
            Some(&params.reply_to),
            Some(DeliveryMode::Queue),
            params.require_reply,
            None,
            None,
            &params.text,
        );
        let msg_id = Uuid::new_v4().hyphenated().to_string();
        let expires_at_ms = now_ms + DEFAULT_MESSAGE_TTL_MS;

        let store = self.store.clone();
        let begin_req = OutboundBeginRequest {
            msg_id,
            op_type: OpType::Reply,
            caller: caller_addr.clone(),
            to: None,
            to_host: String::new(),
            reply_to: Some(params.reply_to.clone()),
            idempotency_key: params.idempotency_key.clone(),
            fingerprint: fp,
            max_hops: cfg.max_hops,
            requested_grant: params.requested_grant,
            proven_human_turn: false,
            memory_paused,
            now_ms,
            expires_at_ms,
        };
        let started = run_store(move || store.begin_outbound(begin_req)).await?;

        let (msg_id, thread_chain_id, budget_grant, to_address) = match started {
            OutboundBeginOutcome::IdempotentHit(receipt) => return Ok(receipt),
            OutboundBeginOutcome::Started {
                msg_id,
                thread_chain_id,
                budget_grant,
                to_address,
            } => (msg_id, thread_chain_id, budget_grant, to_address),
        };

        let envelope = Envelope {
            version: 1,
            msg_id,
            thread_chain_id,
            reply_to: Some(params.reply_to),
            budget_grant,
            from: caller_addr,
            to: to_address,
            delivery: DeliveryMode::Queue,
            require_reply: params.require_reply,
            text: params.text,
            idempotency_key: params.idempotency_key,
            created_at_ms: now_ms,
            expires_at_ms,
        };

        self.dispatch_outbound_envelope(&cfg.host, envelope, now_ms)
            .await
    }

    async fn dispatch_outbound_envelope(
        &self,
        self_host: &str,
        envelope: Envelope,
        now_ms: i64,
    ) -> Result<Receipt, RouterError> {
        let msg_id = envelope.msg_id.clone();
        let from_str = envelope.from.to_string();
        let to_str = envelope.to.to_string();
        let target_host = envelope.to.host.clone();

        let delivery_res = if target_host == self_host {
            let local_nonce = Uuid::new_v4().hyphenated().to_string();
            self.handle_inbound_deliver(self_host, &local_nonce, envelope, now_ms)
                .await
        } else {
            if !self.is_tailscale_healthy() {
                let st = self.store.clone();
                let mid = msg_id.clone();
                let rec = run_store(move || {
                    st.update_outbound_state(
                        &mid,
                        MessageState::Refused,
                        Some("tailscale_unavailable".into()),
                        None,
                        None,
                        now_ms,
                    )
                })
                .await?;
                self.record_recent_message(&rec.msg_id, &from_str, &to_str, rec.state, now_ms);
                return Ok(rec);
            }
            let client = self.peer_client.read().unwrap().clone();
            match client.post_deliver(&target_host, &envelope).await {
                Ok(receipt) => Ok(receipt),
                Err(TransportError::RemoteStatus { status: 403, .. }) => Ok(Receipt {
                    msg_id: msg_id.clone(),
                    state: MessageState::Refused,
                    reason: Some("remote_forbidden".into()),
                    turn_id: None,
                    bound_session_address: None,
                    updated_at_ms: now_ms,
                }),
                Err(TransportError::RemoteStatus { status: 503, .. }) => Ok(Receipt {
                    msg_id: msg_id.clone(),
                    state: MessageState::Refused,
                    reason: Some("remote_paused_or_unavailable".into()),
                    turn_id: None,
                    bound_session_address: None,
                    updated_at_ms: now_ms,
                }),
                // Network error, timeout, or unverified response -> ALWAYS Uncertain (NEVER auto-resend!).
                Err(_) => Ok(Receipt {
                    msg_id: msg_id.clone(),
                    state: MessageState::Uncertain,
                    reason: Some("transport_uncertain".into()),
                    turn_id: None,
                    bound_session_address: None,
                    updated_at_ms: now_ms,
                }),
            }
        };

        let receipt = match delivery_res {
            Ok(r) => r,
            Err(RouterError::Gate(_) | RouterError::Store(StoreError::MeshPaused)) => Receipt {
                msg_id: msg_id.clone(),
                state: MessageState::Refused,
                reason: Some("paused".into()),
                turn_id: None,
                bound_session_address: None,
                updated_at_ms: now_ms,
            },
            Err(e) => return Err(e),
        };

        self.record_recent_message(&msg_id, &from_str, &to_str, receipt.state, now_ms);
        let st = self.store.clone();
        run_store(move || {
            st.update_outbound_state(
                &msg_id,
                receipt.state,
                receipt.reason,
                receipt.turn_id,
                receipt.bound_session_address,
                now_ms,
            )
        })
        .await
    }

    pub async fn handle_start_session(
        &self,
        params: StartSessionParams,
        now_ms: i64,
    ) -> Result<Receipt, RouterError> {
        params.caller.validate()?;
        let cfg = self.config();
        if params.caller.host != cfg.host {
            return Err(RouterError::Forbidden("caller host mismatch".into()));
        }
        let caller_addr = params.caller.address()?;
        let gate_snap = self.pause_gate.snapshot();
        if gate_snap.shutting_down {
            return Err(RouterError::Gate(GateError::DaemonShuttingDown));
        }
        let memory_paused = gate_snap.is_effectively_paused();

        // P1-03: Include target host AND target client in business fingerprint!
        let fp = business_fingerprint(
            OpType::StartSession,
            &caller_addr,
            None,
            Some(&params.host),
            Some(params.client),
            None,
            None,
            params.require_reply,
            Some(&params.folder_id),
            params.model.as_deref(),
            &params.text,
        );
        let msg_id = Uuid::new_v4().hyphenated().to_string();
        let expires_at_ms = now_ms + DEFAULT_MESSAGE_TTL_MS;

        let store = self.store.clone();
        let begin_req = OutboundBeginRequest {
            msg_id,
            op_type: OpType::StartSession,
            caller: caller_addr.clone(),
            to: None,
            to_host: params.host.clone(),
            reply_to: None,
            idempotency_key: params.idempotency_key.clone(),
            fingerprint: fp,
            max_hops: cfg.max_hops,
            requested_grant: params.requested_grant,
            proven_human_turn: params.proven_human_turn,
            memory_paused,
            now_ms,
            expires_at_ms,
        };
        let started = run_store(move || store.begin_outbound(begin_req)).await?;

        let (msg_id, thread_chain_id, budget_grant) = match started {
            OutboundBeginOutcome::IdempotentHit(receipt) => return Ok(receipt),
            OutboundBeginOutcome::Started {
                msg_id,
                thread_chain_id,
                budget_grant,
                ..
            } => (msg_id, thread_chain_id, budget_grant),
        };

        let req = StartRequest {
            version: 1,
            msg_id: msg_id.clone(),
            thread_chain_id,
            budget_grant,
            from: caller_addr,
            target_host: params.host.clone(),
            target_client: params.client,
            folder_id: params.folder_id,
            model: params.model,
            require_reply: params.require_reply,
            text: params.text,
            idempotency_key: params.idempotency_key,
            created_at_ms: now_ms,
            expires_at_ms,
        };

        let receipt = if params.host == cfg.host {
            let local_nonce = Uuid::new_v4().hyphenated().to_string();
            self.handle_inbound_start(&cfg.host, &local_nonce, req, now_ms)
                .await?
        } else {
            if !self.is_tailscale_healthy() {
                let st = self.store.clone();
                let mid = msg_id.clone();
                return run_store(move || {
                    st.update_outbound_state(
                        &mid,
                        MessageState::Refused,
                        Some("tailscale_unavailable".into()),
                        None,
                        None,
                        now_ms,
                    )
                })
                .await;
            }
            let client = self.peer_client.read().unwrap().clone();
            match client.post_start(&params.host, &req).await {
                Ok(r) => r,
                Err(TransportError::RemoteStatus {
                    status: 400 | 403 | 503,
                    ..
                }) => Receipt {
                    msg_id: msg_id.clone(),
                    state: MessageState::Refused,
                    reason: Some("remote_refused_start".into()),
                    turn_id: None,
                    bound_session_address: None,
                    updated_at_ms: now_ms,
                },
                Err(_) => Receipt {
                    msg_id: msg_id.clone(),
                    state: MessageState::Uncertain,
                    reason: Some("transport_uncertain".into()),
                    turn_id: None,
                    bound_session_address: None,
                    updated_at_ms: now_ms,
                },
            }
        };

        let st = self.store.clone();
        run_store(move || {
            st.update_outbound_state(
                &msg_id,
                receipt.state,
                receipt.reason,
                receipt.turn_id,
                receipt.bound_session_address,
                now_ms,
            )
        })
        .await
    }

    /// Deterministic 6-step inbound delivery pipeline (§6.3).
    pub async fn handle_inbound_deliver(
        &self,
        authenticated_from_host: &str,
        nonce: &str,
        envelope: Envelope,
        now_ms: i64,
    ) -> Result<Receipt, RouterError> {
        let cfg = self.config();
        envelope.validate(cfg.max_text_bytes)?;
        if envelope.from.host != authenticated_from_host {
            return Err(RouterError::Forbidden("envelope.from.host mismatch".into()));
        }
        if envelope.to.host != cfg.host {
            return Err(RouterError::Forbidden("envelope.to.host mismatch".into()));
        }
        if now_ms >= envelope.expires_at_ms {
            return Err(RouterError::InvalidRequest("envelope already expired".into()));
        }

        let op_type = if envelope.reply_to.is_some() {
            OpType::Reply
        } else {
            OpType::Send
        };
        let fp = business_fingerprint(
            op_type,
            &envelope.from,
            Some(&envelope.to),
            Some(&envelope.to.host),
            Some(envelope.to.client),
            envelope.reply_to.as_deref(),
            Some(envelope.delivery),
            envelope.require_reply,
            None,
            None,
            &envelope.text,
        );

        let memory_paused = self.pause_gate.snapshot().is_effectively_paused();
        let st = self.store.clone();
        let req_in = InboundDeliverRequest {
            authenticated_from_host: authenticated_from_host.to_owned(),
            nonce: nonce.to_owned(),
            msg_id: envelope.msg_id.clone(),
            thread_chain_id: envelope.thread_chain_id.clone(),
            reply_to: envelope.reply_to.clone(),
            from: envelope.from.clone(),
            to: envelope.to.clone(),
            budget_grant: envelope.budget_grant,
            idempotency_key: envelope.idempotency_key.clone(),
            fingerprint: fp,
            memory_paused,
            now_ms,
            expires_at_ms: envelope.expires_at_ms,
        };
        let begin = run_store(move || st.begin_inbound_deliver(req_in)).await?;

        if let InboundBeginOutcome::IdempotentHit(receipt) = begin {
            return Ok(receipt);
        }

        let permit = match self
            .pause_gate
            .acquire_dispatch_permit_async(&envelope.msg_id, None, None)
            .await
        {
            Ok(p) => p,
            Err(e) => {
                let st = self.store.clone();
                let fh = authenticated_from_host.to_owned();
                let mid = envelope.msg_id.clone();
                let reason = format!("pause_gate:{e}");
                return run_store(move || {
                    st.reconcile_inbound_monotonic(
                        &fh,
                        &mid,
                        MessageState::Refused,
                        Some(reason),
                        None,
                        now_ms,
                    )
                })
                .await;
            }
        };

        let adapter = self
            .adapters
            .read()
            .unwrap()
            .get(&envelope.to.client)
            .cloned();

        let Some(adapter) = adapter else {
            self.pause_gate.report_dispatch_result(&permit.permit_id);
            if let Some(ref parent_msg_id) = envelope.reply_to {
                let st = self.store.clone();
                let fh = authenticated_from_host.to_owned();
                let mid = envelope.msg_id.clone();
                let pmid = parent_msg_id.clone();
                let to_a = envelope.to.clone();
                let from_a = envelope.from.clone();
                let txt = envelope.text;
                let rec = run_store(move || {
                    st.store_pickup_reply_and_reconcile_inbound(
                        &fh,
                        &mid,
                        pmid,
                        to_a,
                        from_a,
                        txt,
                        Some("adapter_unavailable_stored_for_pickup".into()),
                        now_ms,
                    )
                })
                .await?;
                self.pickup_notify.notify_waiters();
                return Ok(rec);
            }
            let st = self.store.clone();
            let fh = authenticated_from_host.to_owned();
            let mid = envelope.msg_id.clone();
            return run_store(move || {
                st.reconcile_inbound_monotonic(
                    &fh,
                    &mid,
                    MessageState::Refused,
                    Some("adapter_unavailable".into()),
                    None,
                    now_ms,
                )
            })
            .await;
        };

        let uses_mailbox = adapter.uses_local_mailbox();
        if uses_mailbox {
            // For local-mailbox adapters (Claude/dsh/OpenCode), release the router's pre-check permit
            // and keep SQLite state in `received`: the thin JS host plugin will atomically claim the
            // inbox file, acquire its own `PauseGate` permit over `inbox_plugin` IPC, and transition
            // `received -> dispatching` immediately before calling the host API (§5.3).
            self.pause_gate.report_dispatch_result(&permit.permit_id);
        } else {
            let st = self.store.clone();
            let fh = authenticated_from_host.to_owned();
            let mid = envelope.msg_id.clone();
            run_store(move || st.mark_inbound_dispatching(&fh, &mid, now_ms)).await?;
            self.pause_gate.report_dispatch_entered(&permit.permit_id);
        }

        // Pre-mark this target session as AgentMesh-driven BEFORE adapter delivery (zero lock across await!)
        // so fast agent-to-agent turns do not spam Bark with `TaskDone` while approvals/errors still notify.
        {
            self.watch.lock().unwrap().mark_mesh_driven_delivery(
                &cfg.host,
                envelope.to.client,
                &envelope.to.session_id,
                None,
                now_ms,
            );
        }

        let framed = frame_inbound_prompt(
            &envelope.from,
            &envelope.msg_id,
            envelope.budget_grant,
            envelope.require_reply,
            &envelope.text,
        );
        let outcome = if uses_mailbox {
            adapter
                .deliver_mailbox(
                    authenticated_from_host,
                    &envelope.to.session_id,
                    &envelope.msg_id,
                    &framed,
                    envelope.delivery,
                )
                .await
        } else {
            adapter
                .deliver(
                    &envelope.to.session_id,
                    &envelope.msg_id,
                    &framed,
                    envelope.delivery,
                )
                .await
        };

        // Reconcile the mesh-driven Bark suppression latch with the actual delivery outcome.
        {
            let mut w = self.watch.lock().unwrap();
            match &outcome {
                AdapterDeliveryResult::NeedsPickup { .. } => {
                    w.unmark_mesh_driven_session(
                        &cfg.host,
                        envelope.to.client,
                        &envelope.to.session_id,
                    );
                }
                AdapterDeliveryResult::Confirmed {
                    turn_id: Some(ref tid),
                    ..
                } => {
                    w.upgrade_mesh_driven_to_turn_id(
                        &cfg.host,
                        envelope.to.client,
                        &envelope.to.session_id,
                        tid,
                        now_epoch_ms(),
                    );
                }
                _ => {}
            }
        }

        let fh = authenticated_from_host.to_owned();
        let mid = envelope.msg_id.clone();
        let st = self.store.clone();
        let mut notify_pickup = false;
        let receipt = match outcome {
            AdapterDeliveryResult::Confirmed {
                state,
                turn_id,
                reason,
            } => {
                run_store(move || {
                    st.reconcile_inbound_monotonic(&fh, &mid, state, reason, turn_id, now_ms)
                })
                .await?
            }
            AdapterDeliveryResult::NeedsPickup { reason } => {
                if let Some(ref parent_msg_id) = envelope.reply_to {
                    notify_pickup = true;
                    let pmid = parent_msg_id.clone();
                    let to_a = envelope.to.clone();
                    let from_a = envelope.from.clone();
                    let txt = envelope.text;
                    run_store(move || {
                        st.store_pickup_reply_and_reconcile_inbound(
                            &fh,
                            &mid,
                            pmid,
                            to_a,
                            from_a,
                            txt,
                            Some(reason),
                            now_ms,
                        )
                    })
                    .await?
                } else {
                    run_store(move || {
                        st.reconcile_inbound_monotonic(
                            &fh,
                            &mid,
                            MessageState::Refused,
                            Some(reason),
                            None,
                            now_ms,
                        )
                    })
                    .await?
                }
            }
            AdapterDeliveryResult::Uncertain { reason } => {
                run_store(move || {
                    st.reconcile_inbound_monotonic(
                        &fh,
                        &mid,
                        MessageState::Uncertain,
                        Some(reason),
                        None,
                        now_ms,
                    )
                })
                .await?
            }
        };

        if notify_pickup {
            self.pickup_notify.notify_waiters();
        }
        if !uses_mailbox {
            self.pause_gate.report_dispatch_result(&permit.permit_id);
        }
        Ok(receipt)
    }

    /// Deterministic inbound `start_session` pipeline enforcing `allow_start_session`,
    /// `allowed_folders` canonical verification (no symlink/junction/UNC escape), `allowed_models`,
    /// and exclusive `pending_session_budgets` 3-state (`retired`/`frozen`/`bound`) resolution!
    pub async fn handle_inbound_start(
        &self,
        authenticated_from_host: &str,
        nonce: &str,
        req: StartRequest,
        now_ms: i64,
    ) -> Result<Receipt, RouterError> {
        let cfg = self.config();
        req.validate(cfg.max_text_bytes)?;
        if req.from.host != authenticated_from_host {
            return Err(RouterError::Forbidden("start.from.host mismatch".into()));
        }
        if req.target_host != cfg.host {
            return Err(RouterError::Forbidden("start.target_host mismatch".into()));
        }

        // Strict policy gate BEFORE any escrow or spawn!
        if !cfg.allow_start_session {
            return Err(RouterError::Forbidden("disabled_by_config".into()));
        }
        let raw_folder = cfg
            .allowed_folders
            .get(&req.folder_id)
            .ok_or_else(|| RouterError::Forbidden("unknown_folder_id".into()))?
            .clone();
        // P0-03: Offload filesystem symlink/junction verification off Tokio runtime worker!
        let canonical_folder = tokio::task::spawn_blocking(move || verify_allowed_folder(&raw_folder))
            .await
            .map_err(|_| RouterError::Forbidden("folder_boundary_violation".into()))?
            .map_err(|_| RouterError::Forbidden("folder_boundary_violation".into()))?;

        if let Some(ref model) = req.model {
            let allowed = cfg
                .allowed_models
                .get(&req.target_client)
                .map(|list| list.iter().any(|m| m == model))
                .unwrap_or(false);
            if !allowed {
                return Err(RouterError::Forbidden("model_not_whitelisted".into()));
            }
        }

        // P1-03: Include target_host and target_client in fingerprint!
        let fp = business_fingerprint(
            OpType::StartSession,
            &req.from,
            None,
            Some(&req.target_host),
            Some(req.target_client),
            None,
            None,
            req.require_reply,
            Some(&req.folder_id),
            req.model.as_deref(),
            &req.text,
        );

        let memory_paused = self.pause_gate.snapshot().is_effectively_paused();
        let st = self.store.clone();
        let start_in = InboundStartRequest {
            authenticated_from_host: authenticated_from_host.to_owned(),
            nonce: nonce.to_owned(),
            msg_id: req.msg_id.clone(),
            thread_chain_id: req.thread_chain_id.clone(),
            from: req.from.clone(),
            target_host: cfg.host.clone(),
            budget_grant: req.budget_grant,
            idempotency_key: req.idempotency_key.clone(),
            fingerprint: fp,
            memory_paused,
            now_ms,
            expires_at_ms: req.expires_at_ms,
        };
        let begin = run_store(move || st.begin_inbound_start(start_in)).await?;

        if let InboundBeginOutcome::IdempotentHit(receipt) = begin {
            return Ok(receipt);
        }

        let permit = match self
            .pause_gate
            .acquire_dispatch_permit_async(&req.msg_id, None, None)
            .await
        {
            Ok(p) => p,
            Err(e) => {
                let st = self.store.clone();
                let fh = authenticated_from_host.to_owned();
                let mid = req.msg_id.clone();
                let reason = format!("pause_gate:{e}");
                return run_store(move || {
                    st.resolve_pending_start_retired(&fh, &mid, reason, now_ms)
                })
                .await;
            }
        };

        let adapter = self
            .adapters
            .read()
            .unwrap()
            .get(&req.target_client)
            .cloned();
        let Some(adapter) = adapter else {
            self.pause_gate.report_dispatch_result(&permit.permit_id);
            let st = self.store.clone();
            let fh = authenticated_from_host.to_owned();
            let mid = req.msg_id.clone();
            return run_store(move || {
                st.resolve_pending_start_retired(&fh, &mid, "adapter_unavailable".into(), now_ms)
            })
            .await;
        };

        {
            let st = self.store.clone();
            let fh = authenticated_from_host.to_owned();
            let mid = req.msg_id.clone();
            run_store(move || st.mark_inbound_dispatching(&fh, &mid, now_ms)).await?;
        }
        self.pause_gate.report_dispatch_entered(&permit.permit_id);

        let framed = frame_inbound_prompt(
            &req.from,
            &req.msg_id,
            req.budget_grant,
            req.require_reply,
            &req.text,
        );
        let outcome = adapter
            .start_session(&req.msg_id, &canonical_folder, req.model.as_deref(), &framed)
            .await;

        let fh = authenticated_from_host.to_owned();
        let mid = req.msg_id.clone();
        let st = self.store.clone();
        let receipt = match outcome {
            AdapterStartResult::Created { session_id } => {
                {
                    self.watch.lock().unwrap().mark_mesh_driven_delivery(
                        &cfg.host,
                        req.target_client,
                        &session_id,
                        None,
                        now_epoch_ms(),
                    );
                }
                let new_addr = Address::new(&cfg.host, req.target_client, session_id)?;
                run_store(move || st.resolve_pending_start_bound(&fh, &mid, new_addr, now_ms))
                    .await?
            }
            AdapterStartResult::ExplicitFailure { reason } => {
                run_store(move || st.resolve_pending_start_retired(&fh, &mid, reason, now_ms))
                    .await?
            }
            AdapterStartResult::Uncertain { reason } => {
                run_store(move || st.resolve_pending_start_frozen(&fh, &mid, reason, now_ms)).await?
            }
        };

        self.pause_gate.report_dispatch_result(&permit.permit_id);
        Ok(receipt)
    }

    pub async fn handle_status(
        &self,
        caller: &CallerContext,
        msg_id: &str,
        now_ms: i64,
    ) -> Result<Receipt, RouterError> {
        caller.validate()?;
        let caller_addr = caller.address()?;
        let st = self.store.clone();
        let mid = msg_id.to_owned();
        let receipt = run_store(move || st.get_status_for_caller(&mid, &caller_addr)).await?;
        if receipt.state == MessageState::Uncertain {
            // 1. Read-only local adapter reconciliation (e.g. Codex `thread/queue/list`,
            //    Antigravity `agentmesh:<msg_id>` frozen start_session tags). NEVER auto-resends!
            let st_lookup = self.store.clone();
            let mid_lookup = msg_id.to_owned();
            if let Ok(Some((from_host, op_type, to_addr_raw))) =
                run_store(move || st_lookup.get_inbound_reconcile_target(&mid_lookup)).await
            {
                if op_type == OpType::StartSession.as_str() {
                    let adapters_snap: Vec<Arc<dyn ClientAdapter>> =
                        self.adapters.read().unwrap().values().cloned().collect();
                    let cfg_host = self.config().host;
                    for adapter in adapters_snap {
                        if let Some(new_sid) = adapter.reconcile_frozen_start(msg_id).await {
                            if let Ok(new_addr) =
                                Address::new(&cfg_host, adapter.client(), new_sid)
                            {
                                let st_bind = self.store.clone();
                                let fh = from_host.clone();
                                let mid_b = msg_id.to_owned();
                                if let Ok(bound_rec) = run_store(move || {
                                    st_bind.resolve_pending_start_bound(&fh, &mid_b, new_addr, now_ms)
                                })
                                .await
                                {
                                    return Ok(bound_rec);
                                }
                            }
                        }
                    }
                } else if let Ok(to_addr) = Address::parse(&to_addr_raw) {
                    let adapter_opt = self.adapters.read().unwrap().get(&to_addr.client).cloned();
                    if let Some(adapter) = adapter_opt {
                        if let Some((new_state, turn_id)) = adapter
                            .reconcile_uncertain(&to_addr.session_id, msg_id)
                            .await
                        {
                            if new_state.rank() > receipt.state.rank() {
                                let st_up = self.store.clone();
                                let fh = from_host.clone();
                                let mid_u = msg_id.to_owned();
                                let rec = run_store(move || {
                                    st_up.reconcile_inbound_monotonic(
                                        &fh,
                                        &mid_u,
                                        new_state,
                                        Some("reconciled_read_only".into()),
                                        turn_id,
                                        now_ms,
                                    )
                                })
                                .await?;
                                // Also sync local outbound record if same-host send!
                                if from_host == self.config().host {
                                    let st_out = self.store.clone();
                                    let mid_o = msg_id.to_owned();
                                    let rec_c = rec.clone();
                                    let _ = run_store(move || {
                                        st_out.update_outbound_state(
                                            &mid_o,
                                            rec_c.state,
                                            rec_c.reason,
                                            rec_c.turn_id,
                                            rec_c.bound_session_address,
                                            now_ms,
                                        )
                                    })
                                    .await;
                                }
                                return Ok(rec);
                            }
                        }
                    }
                }
            }

            // 2. Read-only peer reconciliation; NEVER auto-resends on 404 or error!
            if self.is_tailscale_healthy() {
                let cfg = self.config();
                let client = self.peer_client.read().unwrap().clone();
                for peer_host in cfg.peers.keys() {
                    if let Ok(Some(remote)) = client.get_receipt(peer_host, msg_id).await {
                        if remote.state.rank() > receipt.state.rank() {
                            let st = self.store.clone();
                            let mid = msg_id.to_owned();
                            return run_store(move || {
                                st.update_outbound_state(
                                    &mid,
                                    remote.state,
                                    remote.reason,
                                    remote.turn_id,
                                    remote.bound_session_address,
                                    now_ms,
                                )
                            })
                            .await;
                        }
                    }
                }
            }
        }
        Ok(receipt)
    }

    pub fn handle_get_replies(
        &self,
        caller: &CallerContext,
        parent_msg_id: Option<&str>,
        ack_ids: Option<&[String]>,
        now_ms: i64,
    ) -> Result<(Vec<PickupReply>, usize), RouterError> {
        caller.validate()?;
        let owner = caller.address()?;
        let acked = if let Some(ids) = ack_ids {
            self.store.ack_pickup_replies(&owner, ids)?
        } else {
            0
        };
        let replies = self
            .store
            .fetch_pickup_replies(&owner, parent_msg_id, now_ms)?;
        Ok((replies, acked))
    }

    /// Async pickup query honoring bounded `wait_sec` (`0..=20`) long polling (P2-01).
    pub async fn handle_get_replies_wait(
        &self,
        caller: &CallerContext,
        parent_msg_id: Option<&str>,
        ack_ids: Option<&[String]>,
        wait_sec: u64,
        now_ms: i64,
    ) -> Result<(Vec<PickupReply>, usize), RouterError> {
        caller.validate()?;
        let owner = caller.address()?;
        let acked = if let Some(ids) = ack_ids {
            let st = self.store.clone();
            let ow = owner.clone();
            let ids_vec = ids.to_vec();
            run_store(move || st.ack_pickup_replies(&ow, &ids_vec)).await?
        } else {
            0
        };

        let clamped_wait = wait_sec.min(MAX_LONG_POLL_SEC);
        let deadline = Instant::now() + Duration::from_secs(clamped_wait);
        loop {
            // Register waiter BEFORE checking store to eliminate lost-wakeup race!
            let notified = self.pickup_notify.notified();
            let st = self.store.clone();
            let ow = owner.clone();
            let parent = parent_msg_id.map(str::to_owned);
            let ts = now_ms.max(now_epoch_ms());
            let replies = run_store(move || {
                st.fetch_pickup_replies(&ow, parent.as_deref(), ts)
            })
            .await?;

            if !replies.is_empty() || clamped_wait == 0 || Instant::now() >= deadline {
                return Ok((replies, acked));
            }
            let tokio_deadline = tokio::time::Instant::from_std(deadline);
            if tokio::time::timeout_at(tokio_deadline, notified)
                .await
                .is_err()
            {
                let st = self.store.clone();
                let ow = owner.clone();
                let parent = parent_msg_id.map(str::to_owned);
                let ts = now_ms.max(now_epoch_ms());
                let final_replies = run_store(move || {
                    st.fetch_pickup_replies(&ow, parent.as_deref(), ts)
                })
                .await?;
                return Ok((final_replies, acked));
            }
        }
    }

    /// Normalizes the uninitialized `"local"` host fallback from an OS-authenticated local
    /// `mcp` IPC bridge to this daemon's authoritative host alias while still rejecting
    /// callers that explicitly claim a different remote host.
    fn normalize_local_mcp_caller(&self, mut caller: CallerContext) -> CallerContext {
        if caller.host == "local" {
            caller.host = self.config().host;
        }
        caller
    }

    fn compact_title_snippet(title: &str) -> Option<String> {
        let collapsed: String = title.split_whitespace().collect::<Vec<_>>().join(" ");
        if collapsed.is_empty() {
            return None;
        }
        const MAX_CHARS: usize = 100;
        let mut chars = collapsed.chars();
        let head: String = chars.by_ref().take(MAX_CHARS).collect();
        if chars.next().is_some() {
            Some(format!("{head}…"))
        } else {
            Some(head)
        }
    }

    fn session_activity_tier(state: &SessionState) -> u8 {
        match state {
            SessionState::WaitingApproval(_) | SessionState::WaitingQuestion => 0,
            SessionState::Running => 1,
            SessionState::Idle => 2,
            SessionState::Asleep | SessionState::Interrupted => 3,
            SessionState::Offline => 4,
        }
    }

    fn compact_session_json(s: &SessionRecord) -> Value {
        let state_str = match &s.state {
            SessionState::Running => "running",
            SessionState::Idle => "idle",
            SessionState::WaitingApproval(_) => "waiting_approval",
            SessionState::WaitingQuestion => "waiting_question",
            SessionState::Asleep => "asleep",
            SessionState::Interrupted => "interrupted",
            SessionState::Offline => "offline",
        };
        let (delivery, note) = match &s.capabilities.can_receive {
            CapabilityStatus::Supported => ("direct", None),
            CapabilityStatus::Unavailable(reason) => {
                let reason_str = serde_json::to_value(reason)
                    .ok()
                    .and_then(|v| v.as_str().map(str::to_owned))
                    .unwrap_or_else(|| "unavailable".into());
                let mode = if s.capabilities.can_pickup == CapabilityStatus::Supported {
                    "pickup_only"
                } else {
                    "unavailable"
                };
                (mode, Some(reason_str))
            }
            CapabilityStatus::Unknown => {
                let mode = if s.capabilities.can_pickup == CapabilityStatus::Supported {
                    "pickup_only"
                } else {
                    "unavailable"
                };
                (mode, Some("unknown".into()))
            }
        };
        let mut obj = serde_json::Map::new();
        obj.insert("to".into(), Value::String(s.address.to_string()));
        obj.insert("host".into(), Value::String(s.address.host.clone()));
        obj.insert(
            "client".into(),
            Value::String(s.address.client.as_str().to_owned()),
        );
        if let Some(ref proj) = s.project_alias {
            if !proj.trim().is_empty() {
                obj.insert("project".into(), Value::String(proj.clone()));
            }
        }
        if let Some(title) = s.title.as_deref().and_then(Self::compact_title_snippet) {
            obj.insert("title".into(), Value::String(title));
        }
        obj.insert("state".into(), Value::String(state_str.into()));
        obj.insert("delivery".into(), Value::String(delivery.into()));
        obj.insert(
            "can_send".into(),
            Value::Bool(s.capabilities.can_send == CapabilityStatus::Supported),
        );
        if let Some(n) = note {
            obj.insert("note".into(), Value::String(n));
        }
        obj.insert("updated_at_ms".into(), Value::from(s.updated_at_ms));
        Value::Object(obj)
    }

    /// Strict role-isolated local IPC dispatcher (§3.2).
    pub async fn dispatch_ipc_role(&self, role: IpcRole, req: Value) -> Value {
        let Some(action) = req.get("action").and_then(Value::as_str) else {
            return json!({ "ok": false, "code": "MISSING_ACTION" });
        };
        let now_ms = now_epoch_ms();
        match (role, action) {
            // ---------------- ADMIN ----------------
            (IpcRole::Admin, "pause") => {
                let report = self.pause_gate.pause(&self.store, now_ms).await;
                json!({ "ok": true, "report": report })
            }
            (IpcRole::Admin, "resume") => match self.pause_gate.resume(&self.store, now_ms).await {
                Ok(epoch) => json!({ "ok": true, "pause_epoch": epoch }),
                Err(e) => json!({ "ok": false, "code": "RESUME_FAILED", "error": e.to_string() }),
            },
            (IpcRole::Admin, "away") => {
                let enabled = req.get("enabled").and_then(Value::as_bool).unwrap_or(false);
                self.watch.lock().unwrap().set_manual_away(enabled);
                json!({ "ok": true, "away": enabled })
            }
            (IpcRole::Admin, "status") => {
                let inbox_sync = self.inbox.clone();
                let pres_sync = self.plugin_presence.clone();
                let _ = tokio::task::spawn_blocking(move || {
                    for rec in inbox_sync.read_claude_presence_files(now_ms) {
                        if rec.ended {
                            pres_sync.unregister_instance(ClientKind::Claude, &rec.host_instance_id);
                        } else {
                            let ts = if rec.updated_at_ms > 0 { rec.updated_at_ms } else { now_ms };
                            pres_sync.record_heartbeat(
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
                                    sessions: vec![crate::adapters::PluginSessionInfo {
                                        session_id: rec.session_id,
                                        state: rec.state.unwrap_or(mesh_protocol::SessionState::Idle),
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
                })
                .await;
                let snap = self.pause_gate.snapshot();
                let away = self.watch.lock().unwrap().is_manual_away();
                let active_waits = self.watch.lock().unwrap().active_wait_count();
                let sessions = self.handle_list_sessions(None, None).await;
                let connected_clients = self.local_connected_clients_async().await;
                json!({
                    "ok": true,
                    "host": self.config().host,
                    "paused": snap.paused,
                    "pause_epoch": snap.pause_epoch,
                    "persistence_degraded": snap.persistence_degraded,
                    "away": away,
                    "active_waits": active_waits,
                    "tailscale_healthy": self.is_tailscale_healthy(),
                    "tailscale_link": self.tailscale_link(),
                    "live_sidecars": self.sidecars.live_sidecar_count(now_ms),
                    "connected_clients": connected_clients,
                    "live_plugins": {
                        "claude": self.plugin_presence.has_live_plugin(ClientKind::Claude, now_ms),
                        "dsh": self.plugin_presence.has_live_plugin(ClientKind::Dsh, now_ms),
                        "opencode": self.plugin_presence.has_live_plugin(ClientKind::OpenCode, now_ms),
                    },
                    "session_count": sessions.len(),
                    "sessions": sessions,
                })
            }
            (IpcRole::Admin, "inbox_reset") => {
                let Some(c_str) = req.get("client").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let Some(sess) = req.get("session_id").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let Ok(client) = ClientKind::parse(c_str) else {
                    return json!({ "ok": false, "code": "INVALID_CLIENT" });
                };
                let inbox = self.inbox.clone();
                let store = self.store.clone();
                let sess_owned = sess.to_owned();
                match tokio::task::spawn_blocking(move || {
                    inbox.reset_session_inbox(client, &sess_owned, &store, now_ms)
                })
                .await
                {
                    Ok(Ok(out)) => json!({
                        "ok": true,
                        "unblocked": out.unblocked_dead_active,
                        "marked_uncertain": out.marked_uncertain,
                    }),
                    Ok(Err(e)) => {
                        json!({ "ok": false, "code": "RESET_FAILED", "error": e.to_string() })
                    }
                    Err(_) => json!({ "ok": false, "code": "RESET_FAILED" }),
                }
            }

            // ---------------- HOOK ----------------
            (IpcRole::Hook, "report_hook_event") => {
                if let Ok(mut ev) = serde_json::from_value::<WatchEvent>(req["event"].clone()) {
                    let cfg = self.config();
                    ev.host = cfg.host;
                    ev.host_label = cfg.host_label;
                    let (assigned_id, outcome) = {
                        let mut watch = self.watch.lock().unwrap();
                        // P0-05: Allocate strictly monotonic integer `notif_seq` on daemon side if absent!
                        if let Some(prefix) = ev.interaction_id.strip_suffix(":__alloc_seq__") {
                            let seq = watch.next_monotonic_notif_seq(
                                &ev.host,
                                ev.client,
                                &ev.session_id,
                                &ev.turn_id,
                            );
                            ev.interaction_id = format!("{prefix}:{seq}");
                        }
                        let assigned_id = ev.interaction_id.clone();
                        let outcome = watch.ingest(ev.clone());
                        (assigned_id, outcome)
                    };
                    self.record_shadow_if_enabled(&ev, outcome);
                    return json!({
                        "ok": true,
                        "interaction_id": assigned_id,
                        "outcome": format!("{outcome:?}")
                    });
                }
                json!({ "ok": true, "ignored": true })
            }
            (IpcRole::Hook, "clear_hook_waits") => {
                let Some(c_str) = req.get("client").and_then(Value::as_str) else {
                    return json!({ "ok": true, "ignored": true });
                };
                let Ok(client) = ClientKind::parse(c_str) else {
                    return json!({ "ok": true, "ignored": true });
                };
                let Some(session_id) = req.get("session_id").and_then(Value::as_str) else {
                    return json!({ "ok": true, "ignored": true });
                };
                let interaction_id = req.get("interaction_id").and_then(Value::as_str);
                let host = self.config().host;
                self.watch
                    .lock()
                    .unwrap()
                    .clear_session_waits(&host, client, session_id, interaction_id);
                json!({ "ok": true, "cleared": true })
            }

            // ---------------- INBOX PLUGIN (3 whitelisted classes only!) ----------------
            (IpcRole::InboxPlugin, "acquire_dispatch_permit") => {
                let Some(claimed_client) = req.get("plugin_client").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let Ok(plugin_client) = ClientKind::parse(claimed_client) else {
                    return json!({ "ok": false, "code": "INVALID_CLIENT" });
                };
                let Some(msg_id) = req.get("msg_id").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let Some(from_host) = req.get("from_host").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let Some(session_id) = req.get("session_id").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let Ok(expected_addr) =
                    Address::new(self.config().host, plugin_client, session_id)
                else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let conn_id = req
                    .get("connection_id")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let exp_epoch = req.get("pause_epoch").and_then(Value::as_u64);
                match self
                    .pause_gate
                    .acquire_dispatch_permit_async(msg_id, conn_id, exp_epoch)
                    .await
                {
                    Ok(grant) => {
                        // P1-1: Atomically verify `(from_host, msg_id)` belongs to `plugin_client`/`session_id`
                        // AND transition SQLite `received -> dispatching` BEFORE host call!
                        let st = self.store.clone();
                        let fh = from_host.to_owned();
                        let mid = msg_id.to_owned();
                        let to_s = expected_addr.to_string();
                        match run_store(move || {
                            st.try_transition_inbound_to_dispatching_owned(&fh, &mid, &to_s, now_ms)
                        })
                        .await
                        {
                            Ok(true) => json!({ "ok": true, "permit": grant }),
                            Ok(false) => {
                                self.pause_gate.report_dispatch_result(&grant.permit_id);
                                json!({
                                    "ok": false,
                                    "code": "NOT_DISPATCHABLE",
                                    "error": "message is not owned by this client/session or no longer received",
                                })
                            }
                            Err(e) => {
                                self.pause_gate.report_dispatch_result(&grant.permit_id);
                                json!({
                                    "ok": false,
                                    "code": "STORE_ERROR",
                                    "error": e.to_string(),
                                })
                            }
                        }
                    }
                    Err(e) => {
                        json!({ "ok": false, "code": "PERMIT_DENIED", "error": e.to_string() })
                    }
                }
            }
            (IpcRole::InboxPlugin, "report_dispatch_entered") => {
                let Some(pid) = req.get("permit_id").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let ok = self.pause_gate.report_dispatch_entered(pid);
                json!({ "ok": ok })
            }
            (IpcRole::InboxPlugin, "report_dispatch_result") => {
                let Some(claimed_client) = req.get("plugin_client").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let Ok(plugin_client) = ClientKind::parse(claimed_client) else {
                    return json!({ "ok": false, "code": "INVALID_CLIENT" });
                };
                let Some(session_id) = req.get("session_id").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let Ok(expected_addr) =
                    Address::new(self.config().host, plugin_client, session_id)
                else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let Some(pid) = req.get("permit_id").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let Some(from_host) = req.get("from_host").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let Some(msg_id) = req.get("msg_id").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let Some(state_s) = req.get("state").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let Ok(state) = MessageState::parse(state_s) else {
                    return json!({ "ok": false, "code": "INVALID_STATE" });
                };
                // P1-1: Positive delivery outcomes (`queued`/`started`/`steered`/`held`/`accepted`/`uncertain`)
                // MUST carry an active permit_id bound to `msg_id`! Pre-dispatch `refused`/`expired`
                // without a permit is still strictly restricted to `to_address == expected_addr`.
                let permit_valid = self.pause_gate.validate_permit_for_msg(pid, msg_id);
                if !permit_valid && !matches!(state, MessageState::Refused | MessageState::Expired) {
                    return json!({
                        "ok": false,
                        "code": "INVALID_PERMIT",
                        "error": "permit_id is not active or not bound to msg_id",
                    });
                }
                let reason = req.get("reason").and_then(Value::as_str).map(str::to_owned);
                let turn_id = req.get("turn_id").and_then(Value::as_str).map(str::to_owned);
                let st = self.store.clone();
                let fh = from_host.to_owned();
                let mid = msg_id.to_owned();
                let to_s = expected_addr.to_string();
                // P0-01 + P1-05 + P1-1 + Round 2 P2-a: Strict composite-PK `(from_host, msg_id)` + `to_address`
                // ownership check! Without an active permit, `Refused`/`Expired` can ONLY transition
                // non-terminal `received`/`dispatching` rows (never overwrite `queued`/`started`/`uncertain`).
                let reconcile_res = if permit_valid {
                    run_store(move || {
                        st.reconcile_inbound_monotonic_owned(
                            &fh, &mid, &to_s, state, reason, turn_id, now_ms,
                        )
                    })
                    .await
                } else {
                    run_store(move || {
                        st.reconcile_inbound_pre_dispatch_refusal_owned(
                            &fh, &mid, &to_s, state, reason, now_ms,
                        )
                    })
                    .await
                };
                match reconcile_res
                {
                    Ok(_) => {
                        let released = if permit_valid {
                            self.pause_gate.report_dispatch_result(pid)
                        } else {
                            false
                        };
                        self.plugin_presence.notify_dispatch_settled();
                        json!({ "ok": true, "released": released })
                    }
                    Err(e) => json!({
                        "ok": false,
                        "code": "RECONCILE_FAILED",
                        "error": e.to_string(),
                    }),
                }
            }
            (IpcRole::InboxPlugin, "report_presence_heartbeat") => {
                let Some(claimed_client) = req.get("plugin_client").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                if let Some(hb_val) = req.get("heartbeat") {
                    let Ok(hb) = serde_json::from_value::<PluginPresenceHeartbeat>(hb_val.clone())
                    else {
                        return json!({ "ok": false, "code": "INVALID_HEARTBEAT" });
                    };
                    if hb.client.as_str() != claimed_client {
                        return json!({ "ok": false, "code": "CROSS_CLIENT_FORBIDDEN" });
                    }
                    self.plugin_presence.record_heartbeat(hb, now_ms);
                    return json!({ "ok": true });
                }
                let Some(event_client) = req.get("client").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                if claimed_client != event_client {
                    return json!({ "ok": false, "code": "CROSS_CLIENT_FORBIDDEN" });
                }
                if let Ok(client) = ClientKind::parse(event_client) {
                    let host_instance_id = req
                        .get("host_instance_id")
                        .and_then(Value::as_str)
                        .unwrap_or("plugin-default")
                        .to_owned();
                    let sessions = req
                        .get("sessions")
                        .cloned()
                        .and_then(|v| serde_json::from_value(v).ok())
                        .unwrap_or_default();
                    self.plugin_presence.record_heartbeat(
                        PluginPresenceHeartbeat {
                            client,
                            host_instance_id,
                            client_version: req
                                .get("client_version")
                                .and_then(Value::as_str)
                                .map(str::to_owned),
                            plugin_version: req
                                .get("plugin_version")
                                .and_then(Value::as_str)
                                .map(str::to_owned),
                            host_kind: req
                                .get("host_kind")
                                .and_then(Value::as_str)
                                .map(str::to_owned),
                            can_steer: req
                                .get("can_steer")
                                .and_then(Value::as_bool)
                                .unwrap_or(false),
                            can_start_session: req
                                .get("can_start_session")
                                .and_then(Value::as_bool)
                                .unwrap_or(false),
                            watch_approval_supported: req
                                .get("watch_approval_supported")
                                .and_then(Value::as_bool),
                            watch_question_supported: req
                                .get("watch_question_supported")
                                .and_then(Value::as_bool),
                            watch_completion_supported: req
                                .get("watch_completion_supported")
                                .and_then(Value::as_bool),
                            superseded_session_ids: req
                                .get("superseded_session_ids")
                                .cloned()
                                .and_then(|v| serde_json::from_value(v).ok())
                                .unwrap_or_default(),
                            sessions,
                        },
                        now_ms,
                    );
                }
                json!({ "ok": true })
            }
            (IpcRole::InboxPlugin, "unregister_presence") => {
                let Some(claimed_client) = req.get("plugin_client").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let Some(host_instance_id) = req.get("host_instance_id").and_then(Value::as_str)
                else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let Ok(client) = ClientKind::parse(claimed_client) else {
                    return json!({ "ok": false, "code": "INVALID_CLIENT" });
                };
                self.plugin_presence
                    .unregister_instance(client, host_instance_id);
                json!({ "ok": true })
            }
            (IpcRole::InboxPlugin, "report_call_note") => {
                let Some(claimed_client) = req.get("plugin_client").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                if claimed_client != ClientKind::Dsh.as_str() {
                    return json!({ "ok": false, "code": "CROSS_CLIENT_FORBIDDEN" });
                }
                let Ok(note) = serde_json::from_value::<DshCallNote>(req["note"].clone()) else {
                    return json!({ "ok": false, "code": "INVALID_CALL_NOTE" });
                };
                let ok = self.plugin_presence.record_dsh_call_note(note, now_ms);
                json!({ "ok": ok })
            }
            (IpcRole::InboxPlugin, "clear_call_note") => {
                let Some(claimed_client) = req.get("plugin_client").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                if claimed_client != ClientKind::Dsh.as_str() {
                    return json!({ "ok": false, "code": "CROSS_CLIENT_FORBIDDEN" });
                }
                let Some(call_id) = req.get("call_id").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                self.plugin_presence.clear_dsh_call_note(call_id);
                json!({ "ok": true })
            }
            (IpcRole::InboxPlugin, "clear_watch_waits") => {
                let Some(claimed_client) = req.get("plugin_client").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let Ok(client) = ClientKind::parse(claimed_client) else {
                    return json!({ "ok": false, "code": "INVALID_CLIENT" });
                };
                let Some(session_id) = req.get("session_id").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let interaction_id = req.get("interaction_id").and_then(Value::as_str);
                let host = self.config().host;
                self.watch
                    .lock()
                    .unwrap()
                    .clear_session_waits(&host, client, session_id, interaction_id);
                json!({ "ok": true, "cleared": true })
            }
            (IpcRole::InboxPlugin, "report_watch_event") => {
                let Some(claimed_client) = req.get("plugin_client").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let Ok(mut ev) = serde_json::from_value::<WatchEvent>(req["event"].clone()) else {
                    return json!({ "ok": false, "code": "INVALID_WATCH_EVENT" });
                };
                if ev.client.as_str() != claimed_client {
                    return json!({ "ok": false, "code": "CROSS_CLIENT_FORBIDDEN" });
                }
                let cfg = self.config();
                ev.host = cfg.host;
                ev.host_label = cfg.host_label;
                let outcome = {
                    let mut watch = self.watch.lock().unwrap();
                    watch.ingest(ev.clone())
                };
                self.record_shadow_if_enabled(&ev, outcome);
                json!({ "ok": true, "outcome": format!("{outcome:?}") })
            }

            // ---------------- MCP (6 tools + strict dsh call-note resolution!) ----------------
            (IpcRole::Mcp, "resolve_dsh_caller") => {
                let Some(tool_name) = req.get("tool_name").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let args_hash = req.get("args_hash").and_then(Value::as_str);
                let caller_host_pid = req
                    .get("caller_host_pid")
                    .and_then(Value::as_u64)
                    .and_then(|v| u32::try_from(v).ok());
                match self
                    .plugin_presence
                    .resolve_dsh_caller(tool_name, args_hash, caller_host_pid, now_ms)
                {
                    DshCallerResolution::Unique { agent_id, call_id } => json!({
                        "ok": true,
                        "agent_id": agent_id,
                        "call_id": call_id,
                    }),
                    DshCallerResolution::Ambiguous => json!({
                        "ok": false,
                        "code": "CALLER_AMBIGUOUS",
                        "error": "multiple concurrent dsh sessions matched the same MCP tool call",
                    }),
                    DshCallerResolution::NotFound => json!({
                        "ok": false,
                        "code": "CALLER_UNIDENTIFIED",
                        "error": "no active dsh Cordis tools/execute call note found",
                    }),
                }
            }
            (IpcRole::Mcp, "mcp_host_info") => {
                json!({ "ok": true, "host": self.config().host })
            }
            (IpcRole::Mcp, "mesh_list_sessions") => {
                let host = req.get("host").and_then(Value::as_str);
                let client = req
                    .get("client")
                    .and_then(Value::as_str)
                    .and_then(|s| ClientKind::parse(s).ok());
                let project_filter = req
                    .get("project_alias")
                    .and_then(Value::as_str)
                    .map(|s| s.trim().to_ascii_lowercase())
                    .filter(|s| !s.is_empty());
                let query_tokens: Vec<String> = req
                    .get("query")
                    .and_then(Value::as_str)
                    .map(|q| {
                        q.split_whitespace()
                            .map(|t| t.to_lowercase())
                            .filter(|t| !t.is_empty())
                            .collect()
                    })
                    .unwrap_or_default();
                let active_only = req
                    .get("active_only")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let limit = req
                    .get("limit")
                    .and_then(Value::as_u64)
                    .map(|n| (n as usize).clamp(1, 100))
                    .unwrap_or(20);
                let verbose = req
                    .get("verbose")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);

                let mut sessions = self.handle_list_sessions(host, client).await;
                if let Some(ref pf) = project_filter {
                    sessions.retain(|s| {
                        s.project_alias
                            .as_deref()
                            .is_some_and(|a| a.to_ascii_lowercase().contains(pf))
                    });
                }
                if active_only {
                    sessions.retain(|s| {
                        matches!(
                            s.state,
                            SessionState::Running
                                | SessionState::WaitingApproval(_)
                                | SessionState::WaitingQuestion
                        )
                    });
                }
                if !query_tokens.is_empty() {
                    sessions.retain(|s| {
                        let hay = format!(
                            "{} {} {}",
                            s.address,
                            s.project_alias.as_deref().unwrap_or(""),
                            s.title.as_deref().unwrap_or("")
                        )
                        .to_lowercase();
                        query_tokens.iter().all(|tok| hay.contains(tok.as_str()))
                    });
                }
                sessions.sort_by(|a, b| {
                    Self::session_activity_tier(&a.state)
                        .cmp(&Self::session_activity_tier(&b.state))
                        .then_with(|| b.updated_at_ms.cmp(&a.updated_at_ms))
                });
                let total = sessions.len();
                sessions.truncate(limit);
                let returned = sessions.len();
                let truncated = total > returned;
                let self_host = self.config().host;
                if verbose {
                    json!({
                        "ok": true,
                        "self_host": self_host,
                        "total": total,
                        "returned": returned,
                        "truncated": truncated,
                        "sessions": sessions,
                    })
                } else {
                    let compact: Vec<Value> =
                        sessions.iter().map(Self::compact_session_json).collect();
                    json!({
                        "ok": true,
                        "self_host": self_host,
                        "total": total,
                        "returned": returned,
                        "truncated": truncated,
                        "sessions": compact,
                    })
                }
            }
            (IpcRole::Mcp, "mesh_send") => {
                let Ok(caller) = serde_json::from_value::<CallerContext>(req["caller"].clone())
                else {
                    return json!({ "ok": false, "code": "CALLER_UNIDENTIFIED" });
                };
                let caller = self.normalize_local_mcp_caller(caller);
                if let Some(err) = self.reject_if_claude_superseded(&caller, now_ms) {
                    return err;
                }
                let Some(to_raw) = req.get("to").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let Ok(to) = Address::parse(to_raw) else {
                    return json!({ "ok": false, "code": "INVALID_ADDRESS" });
                };
                let Some(text) = req.get("text").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let delivery = match req.get("delivery").and_then(Value::as_str) {
                    Some("steer") => DeliveryMode::Steer,
                    _ => DeliveryMode::Queue,
                };
                let require_reply = req
                    .get("require_reply")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let idempotency_key = req
                    .get("idempotency_key")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let local_codex_fallback = match req.get("local_codex_fallback") {
                    None => false,
                    Some(Value::Bool(v)) => *v,
                    _ => return json!({ "ok": false, "code": "INVALID_PARAMS" }),
                };
                if local_codex_fallback && req.get("delivery").is_some_and(|v| v != "queue") {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                }
                match self
                    .send_with_policy(
                        SendParams {
                            caller,
                            to,
                            text: text.to_owned(),
                            delivery,
                            require_reply,
                            idempotency_key,
                            requested_grant: None,
                            proven_human_turn: false,
                        },
                        now_ms,
                        local_codex_fallback,
                    )
                    .await
                {
                    Ok(receipt) => json!({ "ok": true, "receipt": receipt }),
                    Err(RouterError::Store(StoreError::NewOutboundDisabled)) => json!({
                        "ok": false, "code": "NATIVE_PREFERRED",
                        "submitted": false, "retryable": false,
                        "hint": "No new message was sent. Skip routine updates. Use authorized native Codex collaboration for local peers. Do not switch channels or resend an earlier attempt automatically."
                    }),
                    Err(e) => json!({ "ok": false, "code": "SEND_FAILED", "error": e.to_string() }),
                }
            }
            (IpcRole::Mcp, "mesh_reply") => {
                let Ok(caller) = serde_json::from_value::<CallerContext>(req["caller"].clone())
                else {
                    return json!({ "ok": false, "code": "CALLER_UNIDENTIFIED" });
                };
                let caller = self.normalize_local_mcp_caller(caller);
                if let Some(err) = self.reject_if_claude_superseded(&caller, now_ms) {
                    return err;
                }
                let Some(reply_to) = req.get("reply_to").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let Some(text) = req.get("text").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let require_reply = req
                    .get("require_reply")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let idempotency_key = req
                    .get("idempotency_key")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                match self
                    .handle_reply(
                        ReplyParams {
                            caller,
                            reply_to: reply_to.to_owned(),
                            text: text.to_owned(),
                            require_reply,
                            idempotency_key,
                            requested_grant: None,
                        },
                        now_ms,
                    )
                    .await
                {
                    Ok(receipt) => json!({ "ok": true, "receipt": receipt }),
                    Err(e) => {
                        json!({ "ok": false, "code": "REPLY_FAILED", "error": e.to_string() })
                    }
                }
            }
            (IpcRole::Mcp, "mesh_start_session") => {
                let Ok(caller) = serde_json::from_value::<CallerContext>(req["caller"].clone())
                else {
                    return json!({ "ok": false, "code": "CALLER_UNIDENTIFIED" });
                };
                let caller = self.normalize_local_mcp_caller(caller);
                if let Some(err) = self.reject_if_claude_superseded(&caller, now_ms) {
                    return err;
                }
                let (Some(host), Some(client_s), Some(folder_id), Some(text)) = (
                    req.get("host").and_then(Value::as_str),
                    req.get("client").and_then(Value::as_str),
                    req.get("folder_id").and_then(Value::as_str),
                    req.get("text").and_then(Value::as_str),
                ) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let Ok(client) = ClientKind::parse(client_s) else {
                    return json!({ "ok": false, "code": "INVALID_CLIENT" });
                };
                let model = req.get("model").and_then(Value::as_str).map(str::to_owned);
                let require_reply = req
                    .get("require_reply")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let idempotency_key = req
                    .get("idempotency_key")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                match self
                    .handle_start_session(
                        StartSessionParams {
                            caller,
                            host: host.to_owned(),
                            client,
                            folder_id: folder_id.to_owned(),
                            text: text.to_owned(),
                            model,
                            require_reply,
                            idempotency_key,
                            requested_grant: None,
                            proven_human_turn: false,
                        },
                        now_ms,
                    )
                    .await
                {
                    Ok(receipt) => json!({ "ok": true, "receipt": receipt }),
                    Err(e) => {
                        json!({ "ok": false, "code": "START_FAILED", "error": e.to_string() })
                    }
                }
            }
            (IpcRole::Mcp, "mesh_status") => {
                let Ok(caller) = serde_json::from_value::<CallerContext>(req["caller"].clone())
                else {
                    return json!({ "ok": false, "code": "CALLER_UNIDENTIFIED" });
                };
                let caller = self.normalize_local_mcp_caller(caller);
                if let Some(err) = self.reject_if_claude_superseded(&caller, now_ms) {
                    return err;
                }
                let Some(msg_id) = req.get("msg_id").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                match self.handle_status(&caller, msg_id, now_ms).await {
                    Ok(receipt) => json!({ "ok": true, "receipt": receipt }),
                    Err(e) => {
                        json!({ "ok": false, "code": "STATUS_FAILED", "error": e.to_string() })
                    }
                }
            }
            (IpcRole::Mcp, "mesh_get_replies") => {
                let Ok(caller) = serde_json::from_value::<CallerContext>(req["caller"].clone())
                else {
                    return json!({ "ok": false, "code": "CALLER_UNIDENTIFIED" });
                };
                let caller = self.normalize_local_mcp_caller(caller);
                if let Some(err) = self.reject_if_claude_superseded(&caller, now_ms) {
                    return err;
                }
                let parent_msg_id = req.get("msg_id").and_then(Value::as_str);
                let wait_sec = req
                    .get("wait_sec")
                    .and_then(Value::as_u64)
                    .unwrap_or(0)
                    .min(MAX_LONG_POLL_SEC);
                let ack_ids: Option<Vec<String>> = req
                    .get("ack_ids")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(str::to_owned)
                            .collect()
                    });
                match self
                    .handle_get_replies_wait(
                        &caller,
                        parent_msg_id,
                        ack_ids.as_deref(),
                        wait_sec,
                        now_ms,
                    )
                    .await
                {
                    Ok((replies, acked)) => {
                        json!({ "ok": true, "replies": replies, "acknowledged": acked })
                    }
                    Err(e) => {
                        json!({ "ok": false, "code": "GET_REPLIES_FAILED", "error": e.to_string() })
                    }
                }
            }

            // ---------------- SIDECAR (registration, heartbeat & downlink commands only!) ----------------
            (IpcRole::Sidecar, "register_sidecar") => {
                let Ok(reg) = serde_json::from_value::<SidecarRegistration>(req.clone()) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                if reg.host_instance_id.trim().is_empty() {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                }
                let id = reg.host_instance_id.clone();
                self.sidecars.register(reg, now_ms);
                json!({ "ok": true, "registered": id })
            }
            (IpcRole::Sidecar, "sidecar_heartbeat") => {
                let Some(instance_id) = req.get("host_instance_id").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let convs: Option<Vec<AntigravityConversationSummary>> = req
                    .get("conversations")
                    .and_then(|v| serde_json::from_value(v.clone()).ok());
                let ok = self.sidecars.heartbeat(instance_id, convs, now_ms);
                json!({ "ok": ok })
            }
            (IpcRole::Sidecar, "sidecar_poll_command") => {
                let Some(instance_id) = req.get("host_instance_id").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let wait_ms = req
                    .get("wait_ms")
                    .and_then(Value::as_u64)
                    .unwrap_or(15_000)
                    .min(18_000);
                match self
                    .sidecars
                    .poll_command(instance_id, Duration::from_millis(wait_ms), now_ms)
                    .await
                {
                    Ok(cmd) => json!({ "ok": true, "command": cmd }),
                    Err(code) => json!({ "ok": false, "code": code }),
                }
            }
            (IpcRole::Sidecar, "sidecar_command_result") => {
                let Some(instance_id) = req.get("host_instance_id").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let Some(command_id) = req.get("command_id").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let Ok(result) =
                    serde_json::from_value::<SidecarCommandResult>(req["result"].clone())
                else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let matched =
                    self.sidecars
                        .complete_command(instance_id, command_id, result, now_ms);
                json!({ "ok": true, "matched": matched })
            }
            (IpcRole::Sidecar, "unregister_sidecar") => {
                let Some(instance_id) = req.get("host_instance_id").and_then(Value::as_str) else {
                    return json!({ "ok": false, "code": "INVALID_PARAMS" });
                };
                let removed = self.sidecars.unregister(instance_id);
                json!({ "ok": true, "removed": removed })
            }

            // Everything else is strictly forbidden across role boundaries!
            _ => json!({ "ok": false, "code": "ROLE_FORBIDDEN" }),
        }
    }
}
