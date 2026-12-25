pub mod antigravity_proto;
pub mod codex_log;

pub use antigravity_proto::{
    classify_antigravity_interaction_variant, decode_antigravity_raw_summary,
    AntigravityPollReport, AntigravityRawRow, AntigravitySummaryDecode, AntigravitySummaryTracker,
    AntigravityWaitingInteraction,
};
pub use codex_log::{
    find_latest_codex_desktop_log, parse_codex_desktop_log_line, CodexDesktopLogTailer,
    CodexLogAction, CodexLogLineOutcome, CodexLogPollReport,
};

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use chrono::{Local, Timelike};
use mesh_protocol::{parse_dnd_window, ApprovalKind, ClientKind, WatchConfig};
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const DEFAULT_QUEUE_CAPACITY: usize = 64;
pub const RECENT_NOTIFICATIONS_CAP: usize = 10;
pub const BARK_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Error)]
pub enum WatchError {
    #[error("bark server URL must use https://")]
    InsecureBarkUrl,
    #[error("bark key is not configured")]
    MissingBarkKey,
    #[error("notifier transport error: {kind}")]
    Transport { kind: &'static str },
    #[error("notifier rejected request with HTTP status {status}")]
    HttpStatus { status: u16 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalSource {
    /// Primary hook source (Codex PermissionRequest hook, Claude PermissionRequest hook).
    PrimaryHook,
    /// Fallback log/notification source (Codex Desktop log, Claude Notification permission_prompt).
    FallbackLogOrNotif,
    /// Native read-only single source (Antigravity DB, dsh Cordis plugin, OpenCode plugin).
    NativeReadOnly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", content = "detail", rename_all = "snake_case")]
pub enum WatchEventKind {
    ApprovalRequired(ApprovalKind),
    QuestionRequired,
    TaskDone,
    TaskError,
}

impl WatchEventKind {
    pub fn tag(self) -> &'static str {
        match self {
            Self::ApprovalRequired(_) => "approval_required",
            Self::QuestionRequired => "question_required",
            Self::TaskDone => "task_done",
            Self::TaskError => "task_error",
        }
    }

    pub fn priority(self) -> u8 {
        match self {
            Self::ApprovalRequired(_) | Self::QuestionRequired => 3,
            Self::TaskError => 2,
            Self::TaskDone => 1,
        }
    }

    pub fn is_active_wait(self) -> bool {
        matches!(self, Self::ApprovalRequired(_) | Self::QuestionRequired)
    }

    pub fn label_zh(self) -> String {
        match self {
            Self::ApprovalRequired(ak) => format!("需要审批（{}）", ak.label_zh()),
            Self::QuestionRequired => "需要回复提问".into(),
            Self::TaskDone => "任务已完成".into(),
            Self::TaskError => "任务执行出错".into(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NotifyStatus {
    Pending,
    Sent,
    Failed,
    Overflowed,
    BaselineSuppressed,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct EventIdentity {
    pub host: String,
    pub client: ClientKind,
    pub session_id: String,
    pub turn_id: String,
    pub interaction_id: String,
    pub event_kind_tag: String,
}

impl EventIdentity {
    pub fn canonical_key(&self) -> String {
        format!(
            "{}:{}:{}:{}:{}:{}",
            self.host,
            self.client,
            self.session_id,
            self.turn_id,
            self.interaction_id,
            self.event_kind_tag
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchEvent {
    pub host: String,
    pub host_label: String,
    pub client: ClientKind,
    pub session_id: String,
    pub turn_id: String,
    pub interaction_id: String,
    pub kind: WatchEventKind,
    pub source: ApprovalSource,
    /// Optional lookup key into `project_aliases` (NEVER emitted raw in Bark payload).
    #[serde(default)]
    pub project_key: Option<String>,
    /// Whether this event came from an interactive UI surface (`Some(false)` for headless
    /// `claude -p` / subagents; `None` when unknown).
    #[serde(default)]
    pub interactive_surface: Option<bool>,
    pub event_ts_ms: i64,
}

impl WatchEvent {
    pub fn identity(&self) -> EventIdentity {
        EventIdentity {
            host: self.host.clone(),
            client: self.client,
            session_id: self.session_id.clone(),
            turn_id: self.turn_id.clone(),
            interaction_id: self.interaction_id.clone(),
            event_kind_tag: self.kind.tag().to_owned(),
        }
    }
}

/// Strictly allowlisted Bark notification payload. Contains ZERO raw prompts, paths,
/// command lines, session titles, or client error strings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SanitizedNotification {
    pub identity: EventIdentity,
    pub kind: WatchEventKind,
    pub title: String,
    pub body: String,
    pub group: String,
    pub level: String,
}

/// Exact JSON body sent to Bark HTTPS POST `/push`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BarkPushBody {
    pub device_key: String,
    pub title: String,
    pub body: String,
    pub group: String,
    pub level: String,
}

impl fmt::Debug for BarkPushBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BarkPushBody")
            .field("device_key", &"[REDACTED]")
            .field("title", &self.title)
            .field("body", &"[REDACTED_LEN]")
            .field("group", &self.group)
            .field("level", &self.level)
            .finish()
    }
}

/// Produces a deterministic, non-reversible 4-hex-char session badge (`#e12a`) so multi-window
/// Bark notifications identify which agent session fired without leaking raw session IDs or titles.
pub fn session_short_tag(host: &str, client: ClientKind, session_id: &str) -> String {
    let input = format!(
        "agent-mesh-tag-v1:{}:{}:{}",
        host,
        client.as_str(),
        session_id
    );
    let hex = mesh_protocol::sha256_hex(input.as_bytes());
    format!("#{}", &hex[..4])
}

pub fn format_sanitized_notification(
    event: &WatchEvent,
    project_aliases: &BTreeMap<String, String>,
    group: &str,
    level: &str,
) -> SanitizedNotification {
    let tag = session_short_tag(&event.host, event.client, &event.session_id);
    let title = format!("[{}] {} {}", event.host_label, event.client.display_label(), tag);
    let alias = event
        .project_key
        .as_deref()
        .and_then(|k| project_aliases.get(k))
        .map(|s| s.trim())
        .filter(|s| !s.is_empty());

    let body = match alias {
        Some(a) => format!("{} · {}", a, event.kind.label_zh()),
        None => event.kind.label_zh(),
    };

    SanitizedNotification {
        identity: event.identity(),
        kind: event.kind,
        title,
        body,
        group: group.to_owned(),
        level: level.to_owned(),
    }
}

pub trait Notifier: Send + Sync {
    fn send<'a>(
        &'a self,
        notif: &'a SanitizedNotification,
    ) -> Pin<Box<dyn Future<Output = Result<(), WatchError>> + Send + 'a>>;
}

/// Production Bark HTTPS POST notifier (no_proxy, no redirects, redacted Debug/errors).
pub struct BarkNotifier {
    endpoint: String,
    bark_key: String,
    client: reqwest::Client,
}

impl fmt::Debug for BarkNotifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BarkNotifier")
            .field("endpoint", &"[REDACTED_URL]")
            .field("bark_key", &"[REDACTED]")
            .finish()
    }
}

impl BarkNotifier {
    pub fn new(bark_server: &str, bark_key: &str) -> Result<Self, WatchError> {
        let server = bark_server.trim().trim_end_matches('/');
        if !server.starts_with("https://") {
            return Err(WatchError::InsecureBarkUrl);
        }
        if bark_key.trim().is_empty() {
            return Err(WatchError::MissingBarkKey);
        }
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(BARK_TIMEOUT)
            .build()
            .map_err(|_| WatchError::Transport {
                kind: "client_init_failed",
            })?;
        Ok(Self {
            endpoint: format!("{server}/push"),
            bark_key: bark_key.to_owned(),
            client,
        })
    }

    pub fn build_wire_body(&self, notif: &SanitizedNotification) -> BarkPushBody {
        BarkPushBody {
            device_key: self.bark_key.clone(),
            title: notif.title.clone(),
            body: notif.body.clone(),
            group: notif.group.clone(),
            level: notif.level.clone(),
        }
    }

    /// Builds a strictly sanitized allowlisted test notification (`agent-mesh test-push` / Tray Test Push).
    pub fn build_test_notification(
        host: &str,
        host_label: &str,
        group: &str,
        level: &str,
    ) -> SanitizedNotification {
        SanitizedNotification {
            identity: EventIdentity {
                host: host.to_owned(),
                client: ClientKind::Antigravity,
                session_id: "test-push".into(),
                turn_id: "test".into(),
                interaction_id: "test_push".into(),
                event_kind_tag: "test_push".into(),
            },
            kind: WatchEventKind::TaskDone,
            title: format!("[{host_label}] AgentMesh"),
            body: "测试通知 · 脱敏推送链路正常".into(),
            group: group.to_owned(),
            level: level.to_owned(),
        }
    }

    #[cfg(test)]
    pub(crate) fn new_with_raw_endpoint_for_test(
        endpoint: String,
        bark_key: &str,
    ) -> Result<Self, WatchError> {
        if bark_key.trim().is_empty() {
            return Err(WatchError::MissingBarkKey);
        }
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(BARK_TIMEOUT)
            .build()
            .map_err(|_| WatchError::Transport {
                kind: "client_init_failed",
            })?;
        Ok(Self {
            endpoint,
            bark_key: bark_key.to_owned(),
            client,
        })
    }
}

impl Notifier for BarkNotifier {
    fn send<'a>(
        &'a self,
        notif: &'a SanitizedNotification,
    ) -> Pin<Box<dyn Future<Output = Result<(), WatchError>> + Send + 'a>> {
        Box::pin(async move {
            let payload = self.build_wire_body(notif);
            let resp = self
                .client
                .post(&self.endpoint)
                .json(&payload)
                .send()
                .await
                .map_err(|e| {
                    let kind = if e.is_timeout() {
                        "timeout"
                    } else if e.is_connect() {
                        "connect_error"
                    } else {
                        "request_error"
                    };
                    WatchError::Transport { kind }
                })?;
            let status = resp.status().as_u16();
            if !(200..300).contains(&status) {
                return Err(WatchError::HttpStatus { status });
            }
            Ok(())
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestOutcome {
    Enqueued,
    DuplicateSuppressed,
    FilteredNonAuthoritativeSource,
    FilteredStaleCutover,
    FilteredFrozenActiveWait,
    FilteredAwayOrDisabled,
    FilteredMeshDriven,
    FilteredHeadless,
    ShadowRecorded,
    DroppedLowPriorityFull,
}

const MESH_DRIVEN_SUPPRESS_TTL_MS: i64 = 15 * 60 * 1000;

#[derive(Debug, Clone, PartialEq, Eq)]
struct SourceCutoverState {
    active_source: ApprovalSource,
    switched_at_ms: i64,
}

#[derive(Debug, Clone)]
struct ActiveWaitEntry {
    event: WatchEvent,
    notif: SanitizedNotification,
    status: NotifyStatus,
}

#[derive(Debug, Clone)]
struct QueuedItem {
    notif: SanitizedNotification,
}

/// Strictly sanitized recent notification summary for the native system tray menu (§8).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecentNotificationSummary {
    pub title: String,
    pub body: String,
    pub status: NotifyStatus,
    pub timestamp_ms: i64,
}

/// Core event merger, single-authoritative-source router, active-wait freezer,
/// priority queue, Away/DND filter, and outage-recovery engine.
pub struct WatchEngine {
    config: WatchConfig,
    project_aliases: BTreeMap<String, String>,
    queue_cap: usize,
    manual_away: bool,

    /// Per `(host, client)` authoritative approval source & cutover watermark.
    approval_sources: HashMap<(String, ClientKind), SourceCutoverState>,

    /// Sessions whose ongoing approval wait is frozen to the previous source until an
    /// explicit clear event arrives (covers ALL `Pending`, `Failed`, `Sent`, and baseline waits).
    frozen_sessions: HashSet<(String, ClientKind, String)>,

    /// Active waiting approvals/questions keyed by full `EventIdentity`.
    active_waits: HashMap<EventIdentity, ActiveWaitEntry>,

    /// All seen event identities (bounded history for transient turn_end dedup + active waits).
    seen_statuses: HashMap<EventIdentity, NotifyStatus>,

    /// Bounded priority queue coalesced by `EventIdentity`.
    queue: VecDeque<QueuedItem>,
    queued_ids: HashSet<EventIdentity>,

    /// Monotonic integer fallback sequence per `(host, client, session_id, turn_id)` (P0-05).
    notif_seq_counters: HashMap<(String, ClientKind, String, String), u64>,

    /// Bounded sanitized history of recent notification deliveries for the tray menu.
    recent_notifications: VecDeque<RecentNotificationSummary>,

    /// Exact turns initiated by AgentMesh inter-agent delivery (`mesh_send`/`mesh_reply`),
    /// whose `TaskDone` is suppressed while approvals/questions/errors still notify.
    mesh_driven_turns: HashMap<(String, ClientKind, String, String), i64>,

    /// Per-session pending mesh-driven turn latches (`(count, expires_at_ms)`) for adapters that
    /// do not return an upfront `turn_id` before completion.
    mesh_driven_sessions: HashMap<(String, ClientKind, String), (u32, i64)>,

    pub dropped_task_done: u64,
    pub shadow_recorded_count: u64,
}

impl WatchEngine {
    pub fn new(config: WatchConfig, project_aliases: BTreeMap<String, String>) -> Self {
        Self::with_capacity(config, project_aliases, DEFAULT_QUEUE_CAPACITY)
    }

    pub fn with_capacity(
        config: WatchConfig,
        project_aliases: BTreeMap<String, String>,
        queue_cap: usize,
    ) -> Self {
        Self {
            config,
            project_aliases,
            queue_cap: queue_cap.max(1),
            manual_away: false,
            approval_sources: HashMap::new(),
            frozen_sessions: HashSet::new(),
            active_waits: HashMap::new(),
            seen_statuses: HashMap::new(),
            queue: VecDeque::new(),
            queued_ids: HashSet::new(),
            notif_seq_counters: HashMap::new(),
            recent_notifications: VecDeque::new(),
            mesh_driven_turns: HashMap::new(),
            mesh_driven_sessions: HashMap::new(),
            dropped_task_done: 0,
            shadow_recorded_count: 0,
        }
    }

    /// Marks a local session (and optionally exact `turn_id`) as currently driven by an
    /// AgentMesh inter-agent delivery (`mesh_send`/`mesh_reply`/`mesh_start_session`) so its
    /// routine `TaskDone` does not spam Bark, while approvals/questions/errors still notify.
    pub fn mark_mesh_driven_delivery(
        &mut self,
        host: &str,
        client: ClientKind,
        session_id: &str,
        turn_id: Option<&str>,
        now_ms: i64,
    ) {
        let expires = now_ms.saturating_add(MESH_DRIVEN_SUPPRESS_TTL_MS);
        if self.mesh_driven_turns.len() > 1024 {
            self.mesh_driven_turns.retain(|_, exp| *exp > now_ms);
        }
        if self.mesh_driven_sessions.len() > 1024 {
            self.mesh_driven_sessions
                .retain(|_, (cnt, exp)| *cnt > 0 && *exp > now_ms);
        }
        if let Some(tid) = turn_id.filter(|t| !t.trim().is_empty()) {
            self.mesh_driven_turns.insert(
                (host.to_owned(), client, session_id.to_owned(), tid.to_owned()),
                expires,
            );
        } else {
            let entry = self
                .mesh_driven_sessions
                .entry((host.to_owned(), client, session_id.to_owned()))
                .or_insert((0, expires));
            if entry.1 <= now_ms {
                entry.0 = 0;
            }
            entry.0 = entry.0.saturating_add(1).min(16);
            entry.1 = expires;
        }
    }

    /// Reverts a pre-reserved session latch when an inbound delivery failed pre-dispatch (`NeedsPickup`)
    /// so a refused AgentMesh message never suppresses the human's next manual turn.
    pub fn unmark_mesh_driven_session(
        &mut self,
        host: &str,
        client: ClientKind,
        session_id: &str,
    ) {
        let key = (host.to_owned(), client, session_id.to_owned());
        if let Some(entry) = self.mesh_driven_sessions.get_mut(&key) {
            entry.0 = entry.0.saturating_sub(1);
            if entry.0 == 0 {
                self.mesh_driven_sessions.remove(&key);
            }
        }
    }

    /// Upgrades a pre-reserved session latch to an exact `turn_id` once the adapter confirms it.
    pub fn upgrade_mesh_driven_to_turn_id(
        &mut self,
        host: &str,
        client: ClientKind,
        session_id: &str,
        turn_id: &str,
        now_ms: i64,
    ) {
        if turn_id.trim().is_empty() {
            return;
        }
        self.unmark_mesh_driven_session(host, client, session_id);
        self.mark_mesh_driven_delivery(host, client, session_id, Some(turn_id), now_ms);
    }

    fn consume_mesh_driven_match(
        &mut self,
        host: &str,
        client: ClientKind,
        session_id: &str,
        turn_id: &str,
        now_ms: i64,
    ) -> bool {
        let turn_key = (
            host.to_owned(),
            client,
            session_id.to_owned(),
            turn_id.to_owned(),
        );
        if let Some(exp) = self.mesh_driven_turns.remove(&turn_key) {
            if exp > now_ms {
                return true;
            }
        }
        let sess_key = (host.to_owned(), client, session_id.to_owned());
        if let Some((cnt, exp)) = self.mesh_driven_sessions.get_mut(&sess_key) {
            if *exp > now_ms && *cnt > 0 {
                *cnt -= 1;
                if *cnt == 0 {
                    self.mesh_driven_sessions.remove(&sess_key);
                }
                return true;
            }
            self.mesh_driven_sessions.remove(&sess_key);
        }
        false
    }

    /// Atomically updates watch config and project alias map on hot-reload without losing active waits.
    pub fn update_config(
        &mut self,
        config: WatchConfig,
        project_aliases: BTreeMap<String, String>,
    ) {
        self.config = config;
        self.project_aliases = project_aliases;
    }

    pub fn recent_notifications(&self, limit: usize) -> Vec<RecentNotificationSummary> {
        self.recent_notifications
            .iter()
            .rev()
            .take(limit)
            .cloned()
            .collect()
    }

    pub fn record_recent_notification(
        &mut self,
        notif: &SanitizedNotification,
        status: NotifyStatus,
        timestamp_ms: i64,
    ) {
        if self.recent_notifications.len() >= RECENT_NOTIFICATIONS_CAP {
            self.recent_notifications.pop_front();
        }
        self.recent_notifications.push_back(RecentNotificationSummary {
            title: notif.title.clone(),
            body: notif.body.clone(),
            status,
            timestamp_ms,
        });
    }

    pub fn active_wait_count_by_client(&self, client: ClientKind) -> usize {
        self.active_waits
            .keys()
            .filter(|id| id.client == client)
            .count()
    }

    pub fn pop_batch(&mut self, max: usize) -> Vec<SanitizedNotification> {
        let mut out = Vec::new();
        for _ in 0..max {
            let Some(item) = self.pop_next() else {
                break;
            };
            out.push(item);
        }
        out
    }

    /// Advances the per-turn monotonic sequence counter when an explicit integer `notif_seq`
    /// is observed so a subsequent omitted `notif_seq` NEVER collides with it (P0-05).
    pub fn observe_explicit_notif_seq(
        &mut self,
        host: &str,
        client: ClientKind,
        session_id: &str,
        turn_id: &str,
        seq: u64,
    ) {
        let entry = self
            .notif_seq_counters
            .entry((
                host.to_owned(),
                client,
                session_id.to_owned(),
                turn_id.to_owned(),
            ))
            .or_insert(0);
        if seq > *entry {
            *entry = seq;
        }
    }

    /// Allocates a strictly monotonic integer sequence (`1, 2, 3, ...`) for fallback
    /// notification events within a `(host, client, session_id, turn_id)` scope (P0-05).
    pub fn next_monotonic_notif_seq(
        &mut self,
        host: &str,
        client: ClientKind,
        session_id: &str,
        turn_id: &str,
    ) -> u64 {
        let entry = self
            .notif_seq_counters
            .entry((
                host.to_owned(),
                client,
                session_id.to_owned(),
                turn_id.to_owned(),
            ))
            .or_insert(0);
        *entry = entry.saturating_add(1);
        *entry
    }

    pub fn set_manual_away(&mut self, away: bool) {
        self.manual_away = away;
    }

    pub fn is_manual_away(&self) -> bool {
        self.manual_away
    }

    pub fn is_away_at_minute(&self, minute_of_day: u16) -> bool {
        if self.manual_away {
            return true;
        }
        if !self.config.away_schedule.enabled {
            return false;
        }
        for spec in &self.config.away_schedule.windows {
            if let Some((start, end)) = parse_dnd_window(spec) {
                if is_minute_in_window(minute_of_day, start, end) {
                    return true;
                }
            }
        }
        false
    }

    pub fn is_away_now(&self) -> bool {
        let now = Local::now();
        let minute = (now.hour() * 60 + now.minute()) as u16;
        self.is_away_at_minute(minute)
    }

    /// Configures the initial authoritative approval source for `(host, client)`.
    pub fn set_initial_approval_source(
        &mut self,
        host: impl Into<String>,
        client: ClientKind,
        source: ApprovalSource,
    ) {
        self.approval_sources.insert(
            (host.into(), client),
            SourceCutoverState {
                active_source: source,
                switched_at_ms: i64::MIN,
            },
        );
    }

    /// Switches the authoritative approval source at runtime:
    /// 1. Records `switched_at_ms` cutover watermark (all new-source events with `ts <= switched_at_ms` dropped).
    /// 2. Freezes EVERY session with an active approval wait (`Pending`, `Failed`, `Sent`, or `BaselineSuppressed`)
    ///    so the new source cannot double-push until an explicit clear event is observed for that session.
    pub fn switch_approval_source(
        &mut self,
        host: &str,
        client: ClientKind,
        new_source: ApprovalSource,
        switched_at_ms: i64,
    ) {
        let key = (host.to_owned(), client);
        let changed = match self.approval_sources.get(&key) {
            Some(st) => st.active_source != new_source,
            None => true,
        };
        if !changed {
            return;
        }
        self.approval_sources.insert(
            key,
            SourceCutoverState {
                active_source: new_source,
                switched_at_ms,
            },
        );
        // Freeze every session with an active waiting approval regardless of NotifyStatus!
        for entry in self.active_waits.values() {
            if entry.event.host == host
                && entry.event.client == client
                && matches!(entry.event.kind, WatchEventKind::ApprovalRequired(_))
            {
                self.frozen_sessions.insert((
                    entry.event.host.clone(),
                    entry.event.client,
                    entry.event.session_id.clone(),
                ));
            }
        }
    }

    /// Seeds pre-existing waiting states detected on startup so we never replay old approvals.
    pub fn seed_baseline_waiting(&mut self, event: WatchEvent) {
        if !event.kind.is_active_wait() {
            return;
        }
        let id = event.identity();
        let notif = format_sanitized_notification(
            &event,
            &self.project_aliases,
            &self.config.notifier.group,
            &self.config.notifier.level,
        );
        self.seen_statuses
            .insert(id.clone(), NotifyStatus::BaselineSuppressed);
        self.active_waits.insert(
            id,
            ActiveWaitEntry {
                event,
                notif,
                status: NotifyStatus::BaselineSuppressed,
            },
        );
    }

    /// Ingests an event using the current local clock minute for Away/DND evaluation.
    pub fn ingest(&mut self, event: WatchEvent) -> IngestOutcome {
        let now = Local::now();
        let minute = (now.hour() * 60 + now.minute()) as u16;
        self.ingest_at_minute(event, minute)
    }

    /// Deterministic ingest entry point (takes `minute_of_day` for unit testing DND windows).
    pub fn ingest_at_minute(&mut self, event: WatchEvent, minute_of_day: u16) -> IngestOutcome {
        if !self.config.enabled {
            return IngestOutcome::FilteredAwayOrDisabled;
        }

        let id = event.identity();
        // Sync monotonic fallback counter when an explicit numeric `notif_seq` is present (P0-05).
        if let Some(rest) = event
            .interaction_id
            .strip_prefix("claude_notif_perm:")
            .or_else(|| event.interaction_id.strip_prefix("claude_q:"))
        {
            if let Some((_, seq_s)) = rest.rsplit_once(':') {
                if let Ok(seq_num) = seq_s.parse::<u64>() {
                    self.observe_explicit_notif_seq(
                        &event.host,
                        event.client,
                        &event.session_id,
                        &event.turn_id,
                        seq_num,
                    );
                }
            }
        }
        // Check duplicates FIRST so a replayed/duplicate turn_end NEVER clears newer approvals (P1-08)!
        if self.seen_statuses.contains_key(&id) {
            return IngestOutcome::DuplicateSuppressed;
        }

        // Terminal turn events clear active waits strictly scoped to the same `turn_id`,
        // NEVER clearing active approvals from a different, newer turn even on late timestamps (P1-08)!
        if matches!(
            event.kind,
            WatchEventKind::TaskDone | WatchEventKind::TaskError
        ) {
            self.clear_session_waits_for_turn_end(
                &event.host,
                event.client,
                &event.session_id,
                &event.turn_id,
            );
        }

        // Single-authoritative-source routing + cutover watermark + Active-Wait Freeze for approvals.
        if matches!(event.kind, WatchEventKind::ApprovalRequired(_)) {
            if let Some(src_state) = self
                .approval_sources
                .get(&(event.host.clone(), event.client))
            {
                if event.source != src_state.active_source {
                    return IngestOutcome::FilteredNonAuthoritativeSource;
                }
                if event.event_ts_ms <= src_state.switched_at_ms {
                    return IngestOutcome::FilteredStaleCutover;
                }
            }
            if self.frozen_sessions.contains(&(
                event.host.clone(),
                event.client,
                event.session_id.clone(),
            )) {
                return IngestOutcome::FilteredFrozenActiveWait;
            }
        }

        // Config / Away / Anti-Spam filtering.
        match event.kind {
            WatchEventKind::TaskDone => {
                if self.config.suppress_mesh_driven_task_done
                    && self.consume_mesh_driven_match(
                        &event.host,
                        event.client,
                        &event.session_id,
                        &event.turn_id,
                        event.event_ts_ms,
                    )
                {
                    // Record dedup marker so secondary hooks (e.g. Claude Stop + turn.complete)
                    // for the same mesh-driven turn stay suppressed too!
                    self.seen_statuses
                        .insert(id, NotifyStatus::BaselineSuppressed);
                    return IngestOutcome::FilteredMeshDriven;
                }
                if self.config.suppress_headless_task_done
                    && event.interactive_surface == Some(false)
                {
                    self.seen_statuses
                        .insert(id, NotifyStatus::BaselineSuppressed);
                    return IngestOutcome::FilteredHeadless;
                }
                if !self.config.notify_on_task_done || self.is_away_at_minute(minute_of_day) {
                    return IngestOutcome::FilteredAwayOrDisabled;
                }
            }
            WatchEventKind::ApprovalRequired(_) | WatchEventKind::QuestionRequired => {
                if !self.config.notify_on_interactive_attention {
                    return IngestOutcome::FilteredAwayOrDisabled;
                }
            }
            WatchEventKind::TaskError => {
                // Consume any mesh-driven latch so a failed mesh turn never leaks onto a later
                // human turn, while ALWAYS notifying the human about errors!
                let _ = self.consume_mesh_driven_match(
                    &event.host,
                    event.client,
                    &event.session_id,
                    &event.turn_id,
                    event.event_ts_ms,
                );
            }
        }

        let notif = format_sanitized_notification(
            &event,
            &self.project_aliases,
            &self.config.notifier.group,
            &self.config.notifier.level,
        );

        if self.config.shadow_mode {
            self.seen_statuses.insert(id.clone(), NotifyStatus::Sent);
            if event.kind.is_active_wait() {
                self.active_waits.insert(
                    id,
                    ActiveWaitEntry {
                        event,
                        notif,
                        status: NotifyStatus::Sent,
                    },
                );
            }
            self.shadow_recorded_count += 1;
            return IngestOutcome::ShadowRecorded;
        }

        let is_wait = event.kind.is_active_wait();
        self.seen_statuses.insert(id.clone(), NotifyStatus::Pending);
        if is_wait {
            self.active_waits.insert(
                id.clone(),
                ActiveWaitEntry {
                    event,
                    notif: notif.clone(),
                    status: NotifyStatus::Pending,
                },
            );
        }

        if self.enqueue_with_priority(notif) {
            IngestOutcome::Enqueued
        } else if is_wait {
            // Queue is saturated with equal-or-higher priority active waits: preserve in
            // `active_waits` as retryable `Overflowed` so recovery drains it once capacity frees (P1-07)!
            self.seen_statuses
                .insert(id.clone(), NotifyStatus::Overflowed);
            if let Some(entry) = self.active_waits.get_mut(&id) {
                entry.status = NotifyStatus::Overflowed;
            }
            IngestOutcome::DroppedLowPriorityFull
        } else {
            // Dropped because low priority and queue full; clear pending marker for dropped TaskDone.
            self.seen_statuses.remove(&id);
            IngestOutcome::DroppedLowPriorityFull
        }
    }

    /// Scoped clear triggered by a terminal `TaskDone`/`TaskError` event:
    /// clears ONLY active waits matching `id.turn_id == turn_id` so a delayed completion from
    /// an older turn NEVER wipes a different, newer turn's approval regardless of wall-clock skew (P1-08).
    pub fn clear_session_waits_for_turn_end(
        &mut self,
        host: &str,
        client: ClientKind,
        session_id: &str,
        turn_id: &str,
    ) {
        let mut removed_ids = Vec::new();
        self.active_waits.retain(|id, _| {
            let same_turn = id.host == host
                && id.client == client
                && id.session_id == session_id
                && id.turn_id == turn_id;
            if same_turn {
                removed_ids.push(id.clone());
                false
            } else {
                true
            }
        });
        if !removed_ids.is_empty() {
            let rm_set: HashSet<EventIdentity> = removed_ids.into_iter().collect();
            self.queue.retain(|q| !rm_set.contains(&q.notif.identity));
            for id in &rm_set {
                self.queued_ids.remove(id);
            }
        }
        let still_has_approval = self.active_waits.values().any(|e| {
            e.event.host == host
                && e.event.client == client
                && e.event.session_id == session_id
                && matches!(e.event.kind, WatchEventKind::ApprovalRequired(_))
        });
        if !still_has_approval {
            self.frozen_sessions
                .remove(&(host.to_owned(), client, session_id.to_owned()));
        }
        // Bound `notif_seq_counters` growth WITHOUT resetting the just-ended turn's counter immediately
        // (avoids late-arriving events from the same turn colliding back to `:1`, P2).
        if self.notif_seq_counters.len() > 2048 {
            let active_keys: HashSet<(String, ClientKind, String, String)> = self
                .active_waits
                .keys()
                .map(|id| {
                    (
                        id.host.clone(),
                        id.client,
                        id.session_id.clone(),
                        id.turn_id.clone(),
                    )
                })
                .collect();
            self.notif_seq_counters.retain(|k, _| {
                active_keys.contains(k)
                    || (k.0 == host && k.1 == client && k.2 == session_id && k.3 == turn_id)
            });
        }
    }

    /// Explicitly clears active waiting states for a session (and lifts Active-Wait Freeze).
    /// Pass `interaction_id = None` when the turn ends or approval settles at session level.
    pub fn clear_session_waits(
        &mut self,
        host: &str,
        client: ClientKind,
        session_id: &str,
        interaction_id: Option<&str>,
    ) {
        let mut removed_ids = Vec::new();
        self.active_waits.retain(|id, _| {
            let matches_sess = id.host == host
                && id.client == client
                && id.session_id == session_id
                && interaction_id.is_none_or(|iid| id.interaction_id == iid);
            if matches_sess {
                removed_ids.push(id.clone());
                false
            } else {
                true
            }
        });

        // Remove any still-queued notifications for cleared waits so stale approvals aren't pushed.
        if !removed_ids.is_empty() {
            let rm_set: HashSet<EventIdentity> = removed_ids.into_iter().collect();
            self.queue.retain(|q| !rm_set.contains(&q.notif.identity));
            for id in &rm_set {
                self.queued_ids.remove(id);
            }
        }

        // Lift Active-Wait Freeze whenever an explicit clear is observed for the session
        // and no older frozen approval remains.
        let still_has_approval = self.active_waits.values().any(|e| {
            e.event.host == host
                && e.event.client == client
                && e.event.session_id == session_id
                && matches!(e.event.kind, WatchEventKind::ApprovalRequired(_))
        });
        if !still_has_approval {
            self.frozen_sessions
                .remove(&(host.to_owned(), client, session_id.to_owned()));
        }
        if interaction_id.is_none() && self.notif_seq_counters.len() > 2048 {
            let active_sessions: HashSet<(String, ClientKind, String)> = self
                .active_waits
                .keys()
                .map(|id| (id.host.clone(), id.client, id.session_id.clone()))
                .collect();
            self.notif_seq_counters
                .retain(|k, _| active_sessions.contains(&(k.0.clone(), k.1, k.2.clone())));
        }
    }

    /// Re-queues unsent active waiting events (`Failed` or `Overflowed`; strictly SKIPS `Sent`, `Pending`, `BaselineSuppressed`).
    pub fn requeue_unsent_active_waits(&mut self) -> usize {
        if !self.config.enabled || self.config.shadow_mode {
            return 0;
        }
        let mut to_requeue = Vec::new();
        for (id, entry) in &mut self.active_waits {
            if matches!(entry.status, NotifyStatus::Failed | NotifyStatus::Overflowed)
                && !self.queued_ids.contains(id)
            {
                to_requeue.push((id.clone(), entry.notif.clone()));
            }
        }
        let mut count = 0;
        for (id, notif) in to_requeue {
            if self.enqueue_with_priority(notif) {
                self.seen_statuses.insert(id.clone(), NotifyStatus::Pending);
                if let Some(entry) = self.active_waits.get_mut(&id) {
                    entry.status = NotifyStatus::Pending;
                }
                count += 1;
            }
        }
        count
    }

    pub fn queued_len(&self) -> usize {
        self.queue.len()
    }

    pub fn active_wait_count(&self) -> usize {
        self.active_waits.len()
    }

    pub fn notify_status(&self, id: &EventIdentity) -> Option<NotifyStatus> {
        self.seen_statuses.get(id).copied()
    }

    /// Pops the highest-priority pending notification from the queue.
    pub fn pop_next(&mut self) -> Option<SanitizedNotification> {
        let best_idx = self
            .queue
            .iter()
            .enumerate()
            .max_by_key(|(idx, item)| (item.notif.kind.priority(), std::cmp::Reverse(*idx)))
            .map(|(idx, _)| idx)?;
        let item = self.queue.remove(best_idx)?;
        self.queued_ids.remove(&item.notif.identity);
        Some(item.notif)
    }

    pub fn mark_delivery_result(&mut self, id: &EventIdentity, ok: bool) {
        let new_status = if ok {
            NotifyStatus::Sent
        } else {
            NotifyStatus::Failed
        };
        if self.seen_statuses.contains_key(id) {
            self.seen_statuses.insert(id.clone(), new_status);
        }
        if let Some(entry) = self.active_waits.get_mut(id) {
            entry.status = new_status;
        }
    }

    /// Flushes all currently queued notifications through `notifier` and records `Sent`/`Failed`.
    pub async fn flush_with<N: Notifier>(&mut self, notifier: &N) -> (usize, usize) {
        let mut sent = 0;
        let mut failed = 0;
        while let Some(notif) = self.pop_next() {
            match notifier.send(&notif).await {
                Ok(()) => {
                    self.mark_delivery_result(&notif.identity, true);
                    sent += 1;
                }
                Err(_) => {
                    self.mark_delivery_result(&notif.identity, false);
                    failed += 1;
                }
            }
        }
        (sent, failed)
    }

    fn enqueue_with_priority(&mut self, notif: SanitizedNotification) -> bool {
        if self.queued_ids.contains(&notif.identity) {
            return true;
        }
        if self.queue.len() >= self.queue_cap {
            let incoming_prio = notif.kind.priority();
            if incoming_prio == 1 {
                self.dropped_task_done += 1;
                return false;
            }
            // Evict oldest strictly-lower-priority item (TaskDone first, then TaskError).
            if let Some(evict_idx) = self
                .queue
                .iter()
                .enumerate()
                .filter(|(_, q)| q.notif.kind.priority() < incoming_prio)
                .min_by_key(|(idx, q)| (q.notif.kind.priority(), *idx))
                .map(|(idx, _)| idx)
            {
                if let Some(evicted) = self.queue.remove(evict_idx) {
                    self.queued_ids.remove(&evicted.notif.identity);
                    if evicted.notif.kind == WatchEventKind::TaskDone {
                        self.dropped_task_done += 1;
                        self.seen_statuses.remove(&evicted.notif.identity);
                    }
                }
            } else {
                // Queue is full of equal-or-higher priority items; never evict active approvals.
                return false;
            }
        }
        self.queued_ids.insert(notif.identity.clone());
        self.queue.push_back(QueuedItem { notif });
        true
    }
}

pub fn is_minute_in_window(minute: u16, start: u16, end: u16) -> bool {
    if start == end {
        return false;
    }
    if start < end {
        minute >= start && minute < end
    } else {
        // Midnight wrap, e.g., 23:00-08:00
        minute >= start || minute < end
    }
}

/// Pure classifier for Antigravity Stop hook payloads (§7.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopClassification {
    TaskDone,
    TaskError,
    SilentClear,
    UnknownSchemaDrift,
}

pub fn classify_antigravity_stop(fully_idle: bool, termination_reason: &str) -> StopClassification {
    if !fully_idle {
        return StopClassification::SilentClear;
    }
    match termination_reason {
        "NO_TOOL_CALL" | "TERMINAL_STEP_TYPE" | "model_stop" => StopClassification::TaskDone,
        "ERROR"
        | "MAX_INVOCATIONS"
        | "MAX_FORCED_INVOCATIONS"
        | "MAX_TOKEN_BUDGET_EXCEEDED"
        | "error"
        | "max_steps_exceeded" => StopClassification::TaskError,
        "USER_CANCELED" | "TERMINAL_CUSTOM_HOOK" | "INJECTED_RESPONSE" | "cancelled" => {
            StopClassification::SilentClear
        }
        _ => StopClassification::UnknownSchemaDrift,
    }
}

/// Pure classifier for OpenCode >= 2.1 `session.execution.*` events (§7.1).
/// Priority 1: `reason == Some("shutdown")` ALWAYS yields SilentClear.
pub fn classify_opencode_execution_event(
    event_type: &str,
    reason: Option<&str>,
    reply_finish: Option<&str>,
) -> StopClassification {
    if reason == Some("shutdown") {
        return StopClassification::SilentClear;
    }
    match event_type {
        "session.execution.succeeded" if reply_finish == Some("stop") => {
            StopClassification::TaskDone
        }
        "session.execution.failed" => StopClassification::TaskError,
        "session.execution.interrupted" => StopClassification::SilentClear,
        _ => StopClassification::UnknownSchemaDrift,
    }
}

/// Pure classifier for Claude Code `turn.complete` / `Stop` hook (§7.1).
pub fn classify_claude_turn_end(stop_hook_active: bool, reason: &str) -> StopClassification {
    if stop_hook_active {
        return StopClassification::SilentClear;
    }
    match reason {
        "completed" | "end_turn" => StopClassification::TaskDone,
        "error" | "api_error" => StopClassification::TaskError,
        "interrupted" | "cancelled" | "aborted" => StopClassification::SilentClear,
        _ => StopClassification::UnknownSchemaDrift,
    }
}

/// Pure whitelist classifier for Claude Code `Notification` hook (§7.1).
pub fn classify_claude_notification(notification_type: &str) -> Option<WatchEventKind> {
    match notification_type {
        "permission_prompt" => Some(WatchEventKind::ApprovalRequired(ApprovalKind::Permission)),
        "elicitation_dialog" | "agent_needs_input" => Some(WatchEventKind::QuestionRequired),
        _ => None,
    }
}

/// Pure gate for Codex `PermissionRequest` hook: ONLY triggers when `approvals_reviewer == "user"`.
pub fn should_notify_codex_permission_request(approvals_reviewer: Option<&str>) -> bool {
    approvals_reviewer == Some("user")
}

/// Pure classifier for Codex `Stop` hook (§7.1).
/// Official Codex `0.180` `Stop` hook schema omits a `reason` field on normal turn completion
/// (interruptions arrive via the separate `Interrupt` hook), so `""` classifies as `TaskDone`
/// while unrecognized non-empty reasons still fail closed as `UnknownSchemaDrift`.
pub fn classify_codex_stop(stop_hook_active: bool, reason: &str) -> StopClassification {
    if stop_hook_active {
        return StopClassification::SilentClear;
    }
    match reason {
        "" | "completed" | "end_turn" | "normal" | "stop" | "task_complete" => {
            StopClassification::TaskDone
        }
        "error" | "failed" | "api_error" | "max_steps" => StopClassification::TaskError,
        "interrupted" | "cancelled" | "canceled" | "aborted" | "user_interrupted" => {
            StopClassification::SilentClear
        }
        _ => StopClassification::UnknownSchemaDrift,
    }
}

/// Pure classifier for DeepSeek Harness (`dsh`) Cordis root-session `runningTurn -> idle` transitions (§7.1).
pub fn classify_dsh_turn_end(reason: &str) -> StopClassification {
    match reason {
        "completed" | "end_turn" | "stop" | "idle" => StopClassification::TaskDone,
        "error" | "failed" | "api_error" => StopClassification::TaskError,
        "interrupted" | "cancelled" | "canceled" | "aborted" => StopClassification::SilentClear,
        _ => StopClassification::UnknownSchemaDrift,
    }
}

/// Strictly allowlisted shadow-mode comparison record for verifying side-by-side parity with
/// legacy AgentWatch before cutover (§7.2). Contains ZERO secrets, URLs, paths, titles, or bodies.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShadowComparisonEntry {
    pub ts_ms: i64,
    pub host: String,
    pub client: String,
    pub session_hash12: String,
    pub turn_id: String,
    pub interaction_id: String,
    pub event_kind: String,
    pub source: String,
    pub outcome: String,
}

impl ShadowComparisonEntry {
    pub fn from_event(event: &WatchEvent, outcome: IngestOutcome) -> Self {
        let domain_input = format!(
            "agent-mesh-shadow-v1:{}:{}:{}",
            event.host,
            event.client.as_str(),
            event.session_id
        );
        let digest = mesh_protocol::sha256_hex(domain_input.as_bytes());
        Self {
            ts_ms: event.event_ts_ms,
            host: event.host.clone(),
            client: event.client.as_str().to_owned(),
            session_hash12: digest.chars().take(12).collect(),
            turn_id: event.turn_id.clone(),
            interaction_id: event.interaction_id.clone(),
            event_kind: event.kind.tag().to_owned(),
            source: format!("{:?}", event.source),
            outcome: format!("{outcome:?}"),
        }
    }
}

/// Appends one sanitized shadow-mode JSONL entry into `<logs_dir>/watch-shadow.jsonl` (capped at 2 MiB).
pub fn append_shadow_comparison_log(
    logs_dir: &std::path::Path,
    event: &WatchEvent,
    outcome: IngestOutcome,
) -> std::io::Result<()> {
    use std::io::Write;
    const MAX_SHADOW_LOG_BYTES: u64 = 2 * 1024 * 1024;
    let path = logs_dir.join("watch-shadow.jsonl");
    if let Ok(meta) = std::fs::metadata(&path) {
        if meta.len() >= MAX_SHADOW_LOG_BYTES {
            let rotated = logs_dir.join("watch-shadow.prev.jsonl");
            let _ = std::fs::rename(&path, &rotated);
        }
    }
    let entry = ShadowComparisonEntry::from_event(event, outcome);
    let line = serde_json::to_string(&entry).unwrap_or_else(|_| "{}".into());
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)?;
    writeln!(f, "{line}")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    struct MockNotifier {
        fail: AtomicBool,
        sent: Mutex<Vec<SanitizedNotification>>,
    }

    impl MockNotifier {
        fn new(fail: bool) -> Arc<Self> {
            Arc::new(Self {
                fail: AtomicBool::new(fail),
                sent: Mutex::new(Vec::new()),
            })
        }

        fn set_fail(&self, fail: bool) {
            self.fail.store(fail, Ordering::SeqCst);
        }

        fn sent_count(&self) -> usize {
            self.sent.lock().unwrap().len()
        }
    }

    impl Notifier for Arc<MockNotifier> {
        fn send<'a>(
            &'a self,
            notif: &'a SanitizedNotification,
        ) -> Pin<Box<dyn Future<Output = Result<(), WatchError>> + Send + 'a>> {
            Box::pin(async move {
                if self.fail.load(Ordering::SeqCst) {
                    return Err(WatchError::Transport { kind: "mock_down" });
                }
                self.sent.lock().unwrap().push(notif.clone());
                Ok(())
            })
        }
    }

    fn make_event(
        client: ClientKind,
        session_id: &str,
        turn_id: &str,
        interaction_id: &str,
        kind: WatchEventKind,
        source: ApprovalSource,
        ts: i64,
    ) -> WatchEvent {
        WatchEvent {
            host: "mac".into(),
            host_label: "Mac".into(),
            client,
            session_id: session_id.into(),
            turn_id: turn_id.into(),
            interaction_id: interaction_id.into(),
            kind,
            source,
            project_key: None,
            interactive_surface: None,
            event_ts_ms: ts,
        }
    }

    /// Exact P1-01 4-step race test:
    /// 1) Old source emits approval while Bark is down -> notify_status = Failed.
    /// 2) Source switches at t=2000 -> Active-Wait Freeze covers Pending/Failed/Sent.
    /// 3) New source emits event for same ongoing wait at t=2500 -> suppressed!
    /// 4) Bark recovers -> requeue_unsent_active_waits pushes old event once -> total pushes == 1.
    /// 5) Explicit clear arrives -> freeze lifted -> subsequent approval on new source pushes normally.
    #[tokio::test]
    async fn p1_01_active_wait_freeze_prevents_double_push_across_failed_source_switch_and_recovery() {
        let mut engine = WatchEngine::new(WatchConfig::default(), BTreeMap::new());
        engine.set_initial_approval_source("mac", ClientKind::Codex, ApprovalSource::PrimaryHook);

        let notifier = MockNotifier::new(true); // Bark initially down.

        // Step 1: Old source approval arrives and fails to push.
        let ev_old = make_event(
            ClientKind::Codex,
            "sess-1",
            "t1",
            "codex_perm:tool-1",
            WatchEventKind::ApprovalRequired(ApprovalKind::CommandExecution),
            ApprovalSource::PrimaryHook,
            1_000,
        );
        assert_eq!(engine.ingest_at_minute(ev_old.clone(), 600), IngestOutcome::Enqueued);
        let (sent, failed) = engine.flush_with(&notifier).await;
        assert_eq!((sent, failed), (0, 1));
        assert_eq!(engine.notify_status(&ev_old.identity()), Some(NotifyStatus::Failed));

        // Step 2: Authoritative source switches from PrimaryHook -> FallbackLogOrNotif at t=2000.
        engine.switch_approval_source("mac", ClientKind::Codex, ApprovalSource::FallbackLogOrNotif, 2_000);

        // Stale event with ts <= switched_at_ms is dropped by watermark.
        let ev_stale = make_event(
            ClientKind::Codex,
            "sess-other",
            "t1",
            "codex_log:old-req",
            WatchEventKind::ApprovalRequired(ApprovalKind::CommandExecution),
            ApprovalSource::FallbackLogOrNotif,
            2_000,
        );
        assert_eq!(
            engine.ingest_at_minute(ev_stale, 600),
            IngestOutcome::FilteredStaleCutover
        );

        // Step 3: New source reports same ongoing approval on sess-1 with ts > switched_at_ms -> FROZEN!
        let ev_new_dup = make_event(
            ClientKind::Codex,
            "sess-1",
            "t1",
            "codex_log:req-1",
            WatchEventKind::ApprovalRequired(ApprovalKind::CommandExecution),
            ApprovalSource::FallbackLogOrNotif,
            2_500,
        );
        assert_eq!(
            engine.ingest_at_minute(ev_new_dup, 600),
            IngestOutcome::FilteredFrozenActiveWait
        );

        // Step 4: Bark recovers -> requeue pushes ONLY ev_old once -> total pushes == 1.
        notifier.set_fail(false);
        assert_eq!(engine.requeue_unsent_active_waits(), 1);
        let (sent2, failed2) = engine.flush_with(&notifier).await;
        assert_eq!((sent2, failed2), (1, 0));
        assert_eq!(notifier.sent_count(), 1);

        // Second recovery scan MUST skip Sent -> 0 requeued!
        assert_eq!(engine.requeue_unsent_active_waits(), 0);

        // Step 5: Explicit clear arrives -> lifts freeze; next new-source approval pushes normally.
        engine.clear_session_waits("mac", ClientKind::Codex, "sess-1", None);
        let ev_next = make_event(
            ClientKind::Codex,
            "sess-1",
            "t2",
            "codex_log:req-2",
            WatchEventKind::ApprovalRequired(ApprovalKind::FileChange),
            ApprovalSource::FallbackLogOrNotif,
            3_000,
        );
        assert_eq!(engine.ingest_at_minute(ev_next, 600), IngestOutcome::Enqueued);
        let (sent3, _) = engine.flush_with(&notifier).await;
        assert_eq!(sent3, 1);
        assert_eq!(notifier.sent_count(), 2);
    }

    #[tokio::test]
    async fn same_turn_two_independent_approvals_never_merge_primary_and_fallback() {
        let mut engine = WatchEngine::new(WatchConfig::default(), BTreeMap::new());
        let notifier = MockNotifier::new(false);

        // Primary hook: distinct tool_use_id in same turn.
        engine.set_initial_approval_source("mac", ClientKind::Claude, ApprovalSource::PrimaryHook);
        let p1 = make_event(
            ClientKind::Claude,
            "s1",
            "turn-7",
            "claude_perm:toolu_1",
            WatchEventKind::ApprovalRequired(ApprovalKind::Permission),
            ApprovalSource::PrimaryHook,
            1_000,
        );
        let p2 = make_event(
            ClientKind::Claude,
            "s1",
            "turn-7",
            "claude_perm:toolu_2",
            WatchEventKind::ApprovalRequired(ApprovalKind::Permission),
            ApprovalSource::PrimaryHook,
            1_100,
        );
        assert_eq!(engine.ingest_at_minute(p1, 600), IngestOutcome::Enqueued);
        assert_eq!(engine.ingest_at_minute(p2, 600), IngestOutcome::Enqueued);
        let (sent, _) = engine.flush_with(&notifier).await;
        assert_eq!(sent, 2);

        // Fallback notification source: distinct notif_seq in same turn.
        engine.clear_session_waits("mac", ClientKind::Claude, "s1", None);
        engine.switch_approval_source("mac", ClientKind::Claude, ApprovalSource::FallbackLogOrNotif, 1_500);
        let f1 = make_event(
            ClientKind::Claude,
            "s1",
            "turn-8",
            "claude_notif_perm:turn-8:1",
            WatchEventKind::ApprovalRequired(ApprovalKind::Permission),
            ApprovalSource::FallbackLogOrNotif,
            2_000,
        );
        let f2 = make_event(
            ClientKind::Claude,
            "s1",
            "turn-8",
            "claude_notif_perm:turn-8:2",
            WatchEventKind::ApprovalRequired(ApprovalKind::Permission),
            ApprovalSource::FallbackLogOrNotif,
            2_100,
        );
        assert_eq!(engine.ingest_at_minute(f1, 600), IngestOutcome::Enqueued);
        assert_eq!(engine.ingest_at_minute(f2, 600), IngestOutcome::Enqueued);
        let (sent2, _) = engine.flush_with(&notifier).await;
        assert_eq!(sent2, 2);
    }

    #[tokio::test]
    async fn claude_stop_hook_and_plugin_turn_complete_merge_to_one() {
        let mut engine = WatchEngine::new(WatchConfig::default(), BTreeMap::new());
        let notifier = MockNotifier::new(false);

        let from_hook = make_event(
            ClientKind::Claude,
            "s1",
            "turn-9",
            "turn_end:turn-9",
            WatchEventKind::TaskDone,
            ApprovalSource::PrimaryHook,
            1_000,
        );
        let from_plugin = make_event(
            ClientKind::Claude,
            "s1",
            "turn-9",
            "turn_end:turn-9",
            WatchEventKind::TaskDone,
            ApprovalSource::NativeReadOnly,
            1_050,
        );
        assert_eq!(engine.ingest_at_minute(from_hook, 600), IngestOutcome::Enqueued);
        assert_eq!(
            engine.ingest_at_minute(from_plugin, 600),
            IngestOutcome::DuplicateSuppressed
        );
        let (sent, _) = engine.flush_with(&notifier).await;
        assert_eq!(sent, 1);
    }

    #[test]
    fn bark_wire_payload_zero_leakage_and_redacted_debug() {
        let mut aliases = BTreeMap::new();
        aliases.insert("/Users/secret/PrivateClientRepo".into(), "CoreApp".into());

        let mut ev = make_event(
            ClientKind::Antigravity,
            "s1",
            "t1",
            "agy:1:2",
            WatchEventKind::ApprovalRequired(ApprovalKind::CommandExecution),
            ApprovalSource::NativeReadOnly,
            1_000,
        );
        // Unmapped project key -> MUST be omitted!
        ev.project_key = Some("/Users/secret/UnmappedSecretRepo".into());
        let n_unmapped = format_sanitized_notification(&ev, &aliases, "AgentMesh", "timeSensitive");
        assert!(!n_unmapped.body.contains("UnmappedSecretRepo"));
        assert!(!n_unmapped.title.contains("UnmappedSecretRepo"));

        // Mapped project key -> emits ONLY configured safe alias.
        ev.project_key = Some("/Users/secret/PrivateClientRepo".into());
        let n_mapped = format_sanitized_notification(&ev, &aliases, "AgentMesh", "timeSensitive");
        assert!(n_mapped.body.contains("CoreApp"));
        assert!(!n_mapped.body.contains("PrivateClientRepo"));

        let bark = BarkNotifier::new("https://api.day.app", "SUPER_SECRET_BARK_KEY").unwrap();
        let dbg_notifier = format!("{bark:?}");
        assert!(!dbg_notifier.contains("SUPER_SECRET_BARK_KEY"));
        assert!(!dbg_notifier.contains("api.day.app"));

        let wire = bark.build_wire_body(&n_mapped);
        let dbg_wire = format!("{wire:?}");
        assert!(!dbg_wire.contains("SUPER_SECRET_BARK_KEY"));
        let json = serde_json::to_string(&wire).unwrap();
        assert!(json.contains("\"device_key\":\"SUPER_SECRET_BARK_KEY\""));
        assert!(!json.contains("PrivateClientRepo"));
        assert!(!json.contains("shared_key"));
    }

    #[test]
    fn away_dnd_midnight_wrap_and_priority_queue_drops_only_low_priority() {
        let mut cfg = WatchConfig::default();
        cfg.away_schedule.enabled = true;
        cfg.away_schedule.windows = vec!["23:00-08:00".into()];

        let mut engine = WatchEngine::with_capacity(cfg, BTreeMap::new(), 2);
        assert!(engine.is_away_at_minute(23 * 60 + 30));
        assert!(engine.is_away_at_minute(2 * 60 + 15));
        assert!(!engine.is_away_at_minute(12 * 60));

        // During DND (02:15), TaskDone is suppressed, ApprovalRequired still passes.
        let done_dnd = make_event(
            ClientKind::Codex,
            "s1",
            "t1",
            "turn_end:t1",
            WatchEventKind::TaskDone,
            ApprovalSource::PrimaryHook,
            1_000,
        );
        assert_eq!(
            engine.ingest_at_minute(done_dnd, 2 * 60 + 15),
            IngestOutcome::FilteredAwayOrDisabled
        );

        // During daytime (12:00), fill cap=2 with TaskDone, then verify ApprovalRequired evicts TaskDone.
        for i in 0..2 {
            let d = make_event(
                ClientKind::Codex,
                "s1",
                &format!("td-{i}"),
                &format!("turn_end:td-{i}"),
                WatchEventKind::TaskDone,
                ApprovalSource::PrimaryHook,
                1_000 + i,
            );
            assert_eq!(engine.ingest_at_minute(d, 12 * 60), IngestOutcome::Enqueued);
        }
        let urgent = make_event(
            ClientKind::Codex,
            "s1",
            "tu",
            "codex_perm:u1",
            WatchEventKind::ApprovalRequired(ApprovalKind::CommandExecution),
            ApprovalSource::PrimaryHook,
            2_000,
        );
        assert_eq!(engine.ingest_at_minute(urgent, 12 * 60), IngestOutcome::Enqueued);
        assert_eq!(engine.dropped_task_done, 1);
        // Next popped item MUST be the urgent approval.
        let first = engine.pop_next().unwrap();
        assert!(matches!(first.kind, WatchEventKind::ApprovalRequired(_)));
    }

    #[test]
    fn classifiers_enforce_opencode_shutdown_priority_and_codex_user_reviewer_gate() {
        assert_eq!(
            classify_opencode_execution_event(
                "session.execution.succeeded",
                Some("shutdown"),
                Some("stop")
            ),
            StopClassification::SilentClear
        );
        assert_eq!(
            classify_opencode_execution_event("session.execution.succeeded", None, Some("stop")),
            StopClassification::TaskDone
        );
        assert_eq!(
            classify_antigravity_stop(true, "USER_CANCELED"),
            StopClassification::SilentClear
        );
        assert_eq!(
            classify_antigravity_stop(true, "UNKNOWN_FUTURE_REASON"),
            StopClassification::UnknownSchemaDrift
        );
        assert!(should_notify_codex_permission_request(Some("user")));
        assert!(!should_notify_codex_permission_request(Some("auto_review")));
        assert!(!should_notify_codex_permission_request(None));
    }

    #[tokio::test]
    async fn p1_07_and_p1_08_saturated_approval_overflow_retried_and_stale_turn_end_preserves_newer_wait() {
        let mut engine = WatchEngine::with_capacity(WatchConfig::default(), BTreeMap::new(), 1);
        let notifier = MockNotifier::new(false);

        // P1-07: Fill cap=1 with approval a1, then ingest approval a2 -> Overflowed (NOT lost!).
        let a1 = make_event(
            ClientKind::Codex,
            "s1",
            "turn-1",
            "codex_perm:t1",
            WatchEventKind::ApprovalRequired(ApprovalKind::CommandExecution),
            ApprovalSource::PrimaryHook,
            1_000,
        );
        let a2 = make_event(
            ClientKind::Codex,
            "s2",
            "turn-2",
            "codex_perm:t2",
            WatchEventKind::ApprovalRequired(ApprovalKind::FileChange),
            ApprovalSource::PrimaryHook,
            2_000,
        );
        assert_eq!(engine.ingest_at_minute(a1.clone(), 600), IngestOutcome::Enqueued);
        assert_eq!(
            engine.ingest_at_minute(a2.clone(), 600),
            IngestOutcome::DroppedLowPriorityFull
        );
        assert_eq!(engine.notify_status(&a2.identity()), Some(NotifyStatus::Overflowed));

        // Flush a1, then requeue_unsent_active_waits MUST recover and deliver a2!
        let (sent1, _) = engine.flush_with(&notifier).await;
        assert_eq!(sent1, 1);
        assert_eq!(engine.requeue_unsent_active_waits(), 1);
        let (sent2, _) = engine.flush_with(&notifier).await;
        assert_eq!(sent2, 1);
        assert_eq!(notifier.sent_count(), 2);

        // P1-08: Delayed `TaskDone` from older turn-1 EVEN WITH A LATER TIMESTAMP (ts=5000)
        // arriving for s2 MUST NOT clear newer turn-2 approval (ts=2000)!
        let old_done = make_event(
            ClientKind::Codex,
            "s2",
            "turn-1",
            "turn_end:turn-1",
            WatchEventKind::TaskDone,
            ApprovalSource::PrimaryHook,
            5_000,
        );
        let _ = engine.ingest_at_minute(old_done, 600);
        assert_eq!(engine.active_wait_count(), 2); // s2's turn-2 approval STILL active!
    }

    /// S07 wire-capture sanitization test (Gate 8):
    /// Captures the exact raw HTTP request emitted by `BarkNotifier::send` over a real TCP socket,
    /// proving POST `/push`, strictly 5 JSON keys (`device_key`, `title`, `body`, `group`, `level`),
    /// `bark_key` absent from URL/headers/logs, and zero unmapped paths/prompts/commands/other secrets.
    #[tokio::test]
    async fn s07_bark_real_wire_capture_zero_secret_or_content_leakage() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let capture_task = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            loop {
                let n = sock.read(&mut tmp).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
                if let Some(hdr_end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    let hdr_str = String::from_utf8_lossy(&buf[..hdr_end]);
                    let content_len: usize = hdr_str
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            if k.eq_ignore_ascii_case("content-length") {
                                v.trim().parse().ok()
                            } else {
                                None
                            }
                        })
                        .unwrap_or(0);
                    if buf.len() >= hdr_end + 4 + content_len {
                        break;
                    }
                }
            }
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
                .await;
            buf
        });

        let mut aliases = BTreeMap::new();
        aliases.insert("/Users/alice/top-secret-client".into(), "ProdCore".into());

        let mut ev = make_event(
            ClientKind::Codex,
            "thr-secret-99",
            "turn-secret-7",
            "codex_perm:rm_rf_slash",
            WatchEventKind::ApprovalRequired(ApprovalKind::CommandExecution),
            ApprovalSource::PrimaryHook,
            10_000,
        );
        ev.project_key = Some("/Users/alice/unmapped-private-dir".into());

        let notif = format_sanitized_notification(&ev, &aliases, "AgentMesh", "timeSensitive");
        let bark_key = "BARK_WIRE_ONLY_KEY_987654";
        let endpoint = format!("http://{addr}/push");
        let notifier = BarkNotifier::new_with_raw_endpoint_for_test(endpoint, bark_key).unwrap();
        notifier.send(&notif).await.unwrap();

        let raw_wire = capture_task.await.unwrap();
        let wire_text = String::from_utf8_lossy(&raw_wire);
        let (head, body) = wire_text.split_once("\r\n\r\n").unwrap();

        // 1. Request line MUST be POST /push (bark_key MUST NOT appear in URL or headers!).
        let req_line = head.lines().next().unwrap();
        assert!(req_line.starts_with("POST /push HTTP/1.1"), "unexpected request line: {req_line}");
        assert!(!head.contains(bark_key), "bark_key leaked into HTTP headers/URL!");

        // 2. JSON body MUST contain strictly the 5 allowlisted Bark fields and ZERO raw paths/IDs/commands.
        let parsed: serde_json::Value = serde_json::from_str(body).unwrap();
        let obj = parsed.as_object().unwrap();
        assert_eq!(obj.len(), 5);
        assert_eq!(obj["device_key"], bark_key);
        let expected_tag = session_short_tag("mac", ClientKind::Codex, "thr-secret-99");
        assert_eq!(obj["title"], format!("[Mac] Codex {expected_tag}"));
        assert_eq!(obj["group"], "AgentMesh");
        assert_eq!(obj["level"], "timeSensitive");
        assert!(!body.contains("unmapped-private-dir"));
        assert!(!body.contains("thr-secret-99"));
        assert!(!body.contains("rm_rf_slash"));
        assert!(!body.contains("shared_key"));

        // 3. Production BarkNotifier rejects plain http:// and redacts Debug/Display errors!
        assert!(matches!(
            BarkNotifier::new("http://api.day.app", bark_key),
            Err(WatchError::InsecureBarkUrl)
        ));
        let dbg = format!("{notifier:?}");
        assert!(!dbg.contains(bark_key));
        assert!(!dbg.contains(&addr.to_string()));
    }

    #[test]
    fn bark_antispam_suppresses_mesh_driven_and_headless_done_preserves_approvals_and_tags_agent() {
        let mut engine = WatchEngine::new(WatchConfig::default(), BTreeMap::new());

        // 1. Short tag distinguishes two sessions of the same client without leaking raw IDs!
        let tag_a = session_short_tag("mac", ClientKind::Claude, "sess-alpha");
        let tag_b = session_short_tag("mac", ClientKind::Claude, "sess-beta");
        assert!(tag_a.starts_with('#') && tag_a.len() == 5);
        assert_ne!(tag_a, tag_b);

        // 2. Mesh-driven turn suppresses TaskDone (and deduplicates second hook for same turn!),
        //    while ApprovalRequired & TaskError STILL notify!
        engine.mark_mesh_driven_delivery("mac", ClientKind::Claude, "sess-alpha", None, 1_000);
        engine.upgrade_mesh_driven_to_turn_id(
            "mac",
            ClientKind::Claude,
            "sess-alpha",
            "mesh-t1",
            1_050,
        );
        let approval_in_mesh = make_event(
            ClientKind::Claude,
            "sess-alpha",
            "mesh-t1",
            "claude_perm:tool-1",
            WatchEventKind::ApprovalRequired(ApprovalKind::Permission),
            ApprovalSource::PrimaryHook,
            1_200,
        );
        assert_eq!(
            engine.ingest_at_minute(approval_in_mesh, 600),
            IngestOutcome::Enqueued
        );
        let mesh_done = make_event(
            ClientKind::Claude,
            "sess-alpha",
            "mesh-t1",
            "turn_end:mesh-t1",
            WatchEventKind::TaskDone,
            ApprovalSource::PrimaryHook,
            2_000,
        );
        assert_eq!(
            engine.ingest_at_minute(mesh_done.clone(), 600),
            IngestOutcome::FilteredMeshDriven
        );
        assert_eq!(engine.active_wait_count(), 0); // Still cleared the turn's active wait!
        assert_eq!(
            engine.ingest_at_minute(mesh_done, 600),
            IngestOutcome::DuplicateSuppressed
        );

        // Next HUMAN turn on the SAME session notifies normally!
        let human_done = make_event(
            ClientKind::Claude,
            "sess-alpha",
            "human-t2",
            "turn_end:human-t2",
            WatchEventKind::TaskDone,
            ApprovalSource::PrimaryHook,
            3_000,
        );
        assert_eq!(
            engine.ingest_at_minute(human_done, 600),
            IngestOutcome::Enqueued
        );

        // 3. Refused mesh delivery unmarks latch so next human turn is NOT suppressed!
        engine.mark_mesh_driven_delivery("mac", ClientKind::Dsh, "dsh-1", None, 4_000);
        engine.unmark_mesh_driven_session("mac", ClientKind::Dsh, "dsh-1");
        let dsh_human_done = make_event(
            ClientKind::Dsh,
            "dsh-1",
            "dsh-t1",
            "turn_end:dsh-t1",
            WatchEventKind::TaskDone,
            ApprovalSource::NativeReadOnly,
            4_500,
        );
        assert_eq!(
            engine.ingest_at_minute(dsh_human_done, 600),
            IngestOutcome::Enqueued
        );

        // 4. Headless (`interactive_surface: Some(false)`, e.g. `claude -p`) suppresses TaskDone
        //    but NEVER suppresses TaskError!
        let mut headless_done = make_event(
            ClientKind::Claude,
            "sess-headless",
            "hl-t1",
            "turn_end:hl-t1",
            WatchEventKind::TaskDone,
            ApprovalSource::PrimaryHook,
            5_000,
        );
        headless_done.interactive_surface = Some(false);
        assert_eq!(
            engine.ingest_at_minute(headless_done, 600),
            IngestOutcome::FilteredHeadless
        );

        let mut headless_err = make_event(
            ClientKind::Claude,
            "sess-headless",
            "hl-t2",
            "turn_end:hl-t2",
            WatchEventKind::TaskError,
            ApprovalSource::PrimaryHook,
            5_500,
        );
        headless_err.interactive_surface = Some(false);
        assert_eq!(
            engine.ingest_at_minute(headless_err, 600),
            IngestOutcome::Enqueued
        );
    }
}
