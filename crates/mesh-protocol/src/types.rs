use serde::{Deserialize, Serialize};
use std::fmt;
use uuid::Uuid;

use crate::ProtocolError;

pub const MAX_HOST_LEN: usize = 32;
pub const MAX_SESSION_ID_LEN: usize = 128;
pub const MAX_IDEMPOTENCY_KEY_LEN: usize = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ClientKind {
    Antigravity,
    Codex,
    Claude,
    Dsh,
    OpenCode,
}

impl ClientKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Antigravity => "antigravity",
            Self::Codex => "codex",
            Self::Claude => "claude",
            Self::Dsh => "dsh",
            Self::OpenCode => "opencode",
        }
    }

    pub fn display_label(self) -> &'static str {
        match self {
            Self::Antigravity => "Antigravity",
            Self::Codex => "Codex",
            Self::Claude => "Claude Code",
            Self::Dsh => "DeepSeek Harness",
            Self::OpenCode => "OpenCode",
        }
    }

    pub fn parse(s: &str) -> Result<Self, ProtocolError> {
        match s {
            "antigravity" => Ok(Self::Antigravity),
            "codex" => Ok(Self::Codex),
            "claude" => Ok(Self::Claude),
            "dsh" => Ok(Self::Dsh),
            "opencode" => Ok(Self::OpenCode),
            _ => Err(ProtocolError::InvalidClient(s.to_owned())),
        }
    }
}

impl fmt::Display for ClientKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Validates a host identifier (lowercase ASCII alphanumeric, `-`, `_`, 1..=32 chars).
pub fn validate_host_id(host: &str) -> Result<(), ProtocolError> {
    if host.is_empty()
        || host.len() > MAX_HOST_LEN
        || !host
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
    {
        return Err(ProtocolError::InvalidHost(host.to_owned()));
    }
    Ok(())
}

/// Validates a session identifier (ASCII printable without `/`, `\`, whitespace, control chars, or `..`).
pub fn validate_session_id(id: &str) -> Result<(), ProtocolError> {
    if id.is_empty()
        || id.len() > MAX_SESSION_ID_LEN
        || id == "."
        || id == ".."
        || id.contains("..")
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
    {
        return Err(ProtocolError::InvalidSessionId(id.to_owned()));
    }
    Ok(())
}

/// Parses a strictly canonical lowercase hyphenated RFC 4122/9562 UUID (36 chars).
pub fn parse_canonical_uuid(raw: &str) -> Result<Uuid, ProtocolError> {
    if raw.len() != 36 {
        return Err(ProtocolError::InvalidUuid(raw.to_owned()));
    }
    let parsed = Uuid::parse_str(raw).map_err(|_| ProtocolError::InvalidUuid(raw.to_owned()))?;
    if parsed.hyphenated().to_string() != raw {
        return Err(ProtocolError::InvalidUuid(raw.to_owned()));
    }
    Ok(parsed)
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Address {
    pub host: String,
    pub client: ClientKind,
    pub session_id: String,
}

impl Address {
    pub fn new(
        host: impl Into<String>,
        client: ClientKind,
        session_id: impl Into<String>,
    ) -> Result<Self, ProtocolError> {
        let host = host.into();
        let session_id = session_id.into();
        validate_host_id(&host)?;
        validate_session_id(&session_id)?;
        Ok(Self {
            host,
            client,
            session_id,
        })
    }

    pub fn parse(raw: &str) -> Result<Self, ProtocolError> {
        let mut parts = raw.splitn(3, '/');
        let host = parts
            .next()
            .ok_or_else(|| ProtocolError::InvalidAddress(raw.to_owned()))?;
        let client_str = parts
            .next()
            .ok_or_else(|| ProtocolError::InvalidAddress(raw.to_owned()))?;
        let session_id = parts
            .next()
            .ok_or_else(|| ProtocolError::InvalidAddress(raw.to_owned()))?;
        if session_id.contains('/') {
            return Err(ProtocolError::InvalidAddress(raw.to_owned()));
        }
        Self::new(host, ClientKind::parse(client_str)?, session_id)
    }

    pub fn validate(&self) -> Result<(), ProtocolError> {
        validate_host_id(&self.host)?;
        validate_session_id(&self.session_id)?;
        Ok(())
    }
}

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}/{}", self.host, self.client, self.session_id)
    }
}

/// Unified capability status across the entire workspace (messaging + watch).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", content = "reason", rename_all = "snake_case")]
pub enum CapabilityStatus {
    Supported,
    Unavailable(ReasonCode),
    Unknown,
}

impl CapabilityStatus {
    pub fn is_supported(&self) -> bool {
        matches!(self, Self::Supported)
    }
}

/// Strictly bounded reason codes; never pass arbitrary free-text client errors here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReasonCode {
    UnsupportedByClient,
    UnverifiedInPhase0,
    ConversationUninitialized,
    SidecarOffline,
    PluginNotLoaded,
    PluginStalled,
    InboxCorrupt,
    VersionMismatch,
    SchemaDrift,
    CodexQueueHeld,
    ClaudeAsleep,
    DisabledByConfig,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionCapabilities {
    pub can_send: CapabilityStatus,
    pub can_receive: CapabilityStatus,
    pub can_wake: CapabilityStatus,
    pub can_steer: CapabilityStatus,
    pub can_start_session: CapabilityStatus,
    pub can_pickup: CapabilityStatus,
    pub watch_approval: CapabilityStatus,
    pub watch_question: CapabilityStatus,
    pub watch_completion: CapabilityStatus,
}

impl SessionCapabilities {
    pub fn all_unknown() -> Self {
        Self {
            can_send: CapabilityStatus::Unknown,
            can_receive: CapabilityStatus::Unknown,
            can_wake: CapabilityStatus::Unknown,
            can_steer: CapabilityStatus::Unknown,
            can_start_session: CapabilityStatus::Unavailable(ReasonCode::DisabledByConfig),
            can_pickup: CapabilityStatus::Supported,
            watch_approval: CapabilityStatus::Unknown,
            watch_question: CapabilityStatus::Unknown,
            watch_completion: CapabilityStatus::Unknown,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalKind {
    CommandExecution,
    FileChange,
    Permission,
    Generic,
}

impl ApprovalKind {
    pub fn label_zh(self) -> &'static str {
        match self {
            Self::CommandExecution => "命令执行",
            Self::FileChange => "文件修改",
            Self::Permission => "权限请求",
            Self::Generic => "工具操作",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "detail", rename_all = "snake_case")]
pub enum SessionState {
    Idle,
    Running,
    WaitingApproval(ApprovalKind),
    WaitingQuestion,
    Asleep,
    Interrupted,
    Offline,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRecord {
    pub address: Address,
    pub state: SessionState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_alias: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub capabilities: SessionCapabilities,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvidenceKind {
    AntigravityMeta,
    CodexTurnMeta,
    ClaudeEnvAndPlugin,
    DshCallNote,
    OpenCodeMeta,
    Simulated,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CallerContext {
    pub host: String,
    pub client: ClientKind,
    pub session_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub invocation_id: Option<String>,
    pub host_instance_id: String,
    pub evidence_source: EvidenceKind,
    pub verified_at_ms: i64,
}

impl CallerContext {
    pub fn address(&self) -> Result<Address, ProtocolError> {
        Address::new(&self.host, self.client, &self.session_id)
    }

    pub fn validate(&self) -> Result<(), ProtocolError> {
        validate_host_id(&self.host)?;
        validate_session_id(&self.session_id)?;
        if self.host_instance_id.trim().is_empty() {
            return Err(ProtocolError::InvalidCaller("empty host_instance_id".into()));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryMode {
    Queue,
    Steer,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OpType {
    Send,
    Reply,
    StartSession,
}

impl OpType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Send => "send",
            Self::Reply => "reply",
            Self::StartSession => "start_session",
        }
    }
}

/// Monotonic delivery/receipt state machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageState {
    Prepared,
    InFlight,
    Received,
    Dispatching,
    Accepted,
    Queued,
    Held,
    Started,
    Steered,
    StoredForPickup,
    Refused,
    Expired,
    Uncertain,
}

impl MessageState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Prepared => "prepared",
            Self::InFlight => "in_flight",
            Self::Received => "received",
            Self::Dispatching => "dispatching",
            Self::Accepted => "accepted",
            Self::Queued => "queued",
            Self::Held => "held",
            Self::Started => "started",
            Self::Steered => "steered",
            Self::StoredForPickup => "stored_for_pickup",
            Self::Refused => "refused",
            Self::Expired => "expired",
            Self::Uncertain => "uncertain",
        }
    }

    pub fn parse(s: &str) -> Result<Self, ProtocolError> {
        match s {
            "prepared" => Ok(Self::Prepared),
            "in_flight" => Ok(Self::InFlight),
            "received" => Ok(Self::Received),
            "dispatching" => Ok(Self::Dispatching),
            "accepted" => Ok(Self::Accepted),
            "queued" => Ok(Self::Queued),
            "held" => Ok(Self::Held),
            "started" => Ok(Self::Started),
            "steered" => Ok(Self::Steered),
            "stored_for_pickup" => Ok(Self::StoredForPickup),
            "refused" => Ok(Self::Refused),
            "expired" => Ok(Self::Expired),
            "uncertain" => Ok(Self::Uncertain),
            _ => Err(ProtocolError::InvalidState(s.to_owned())),
        }
    }

    /// Monotonic rank for safe result reconciliation. Confirmed terminal outcomes
    /// outrank `Uncertain` so reliable `.result.json` evidence is never downgraded.
    pub fn rank(self) -> u8 {
        match self {
            Self::Prepared => 1,
            Self::InFlight | Self::Received => 2,
            Self::Dispatching => 3,
            Self::Uncertain => 4,
            Self::Accepted => 5,
            Self::Queued | Self::Held => 6,
            Self::Started | Self::Steered | Self::StoredForPickup | Self::Refused | Self::Expired => {
                7
            }
        }
    }

    pub fn is_confirmed_terminal(self) -> bool {
        matches!(
            self,
            Self::Queued
                | Self::Held
                | Self::Started
                | Self::Steered
                | Self::StoredForPickup
                | Self::Refused
                | Self::Expired
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Envelope {
    pub version: u32,
    pub msg_id: String,
    pub thread_chain_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<String>,
    pub budget_grant: u32,
    pub from: Address,
    pub to: Address,
    pub delivery: DeliveryMode,
    pub require_reply: bool,
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    pub created_at_ms: i64,
    pub expires_at_ms: i64,
}

impl Envelope {
    pub fn validate(&self, max_text_bytes: usize) -> Result<(), ProtocolError> {
        if self.version != 1 {
            return Err(ProtocolError::UnsupportedVersion(self.version));
        }
        parse_canonical_uuid(&self.msg_id)?;
        parse_canonical_uuid(&self.thread_chain_id)?;
        if let Some(ref rt) = self.reply_to {
            parse_canonical_uuid(rt)?;
        }
        self.from.validate()?;
        self.to.validate()?;
        if self.text.is_empty() || self.text.len() > max_text_bytes {
            return Err(ProtocolError::TextTooLarge {
                len: self.text.len(),
                max: max_text_bytes,
            });
        }
        if let Some(ref key) = self.idempotency_key {
            if key.is_empty() || key.len() > MAX_IDEMPOTENCY_KEY_LEN {
                return Err(ProtocolError::InvalidIdempotencyKey);
            }
        }
        if self.expires_at_ms <= self.created_at_ms {
            return Err(ProtocolError::InvalidExpiry);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub msg_id: String,
    pub state: MessageState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bound_session_address: Option<Address>,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StartRequest {
    pub version: u32,
    pub msg_id: String,
    pub thread_chain_id: String,
    pub budget_grant: u32,
    pub from: Address,
    pub target_host: String,
    pub target_client: ClientKind,
    pub folder_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub require_reply: bool,
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    pub created_at_ms: i64,
    pub expires_at_ms: i64,
}

impl StartRequest {
    pub fn validate(&self, max_text_bytes: usize) -> Result<(), ProtocolError> {
        if self.version != 1 {
            return Err(ProtocolError::UnsupportedVersion(self.version));
        }
        parse_canonical_uuid(&self.msg_id)?;
        parse_canonical_uuid(&self.thread_chain_id)?;
        self.from.validate()?;
        validate_host_id(&self.target_host)?;
        validate_session_id(&self.folder_id)?;
        if self.text.is_empty() || self.text.len() > max_text_bytes {
            return Err(ProtocolError::TextTooLarge {
                len: self.text.len(),
                max: max_text_bytes,
            });
        }
        if let Some(ref key) = self.idempotency_key {
            if key.is_empty() || key.len() > MAX_IDEMPOTENCY_KEY_LEN {
                return Err(ProtocolError::InvalidIdempotencyKey);
            }
        }
        if self.expires_at_ms <= self.created_at_ms {
            return Err(ProtocolError::InvalidExpiry);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "relay", rename_all = "snake_case")]
pub enum TailscaleLinkKind {
    Direct,
    Derp(String),
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthResponse {
    pub host: String,
    pub version: String,
    pub paused: bool,
    pub pause_epoch: u64,
    pub server_time_ms: i64,
    pub tailscale_link: TailscaleLinkKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerSessionsResponse {
    pub host: String,
    pub sessions: Vec<SessionRecord>,
    #[serde(default)]
    pub connected_clients: Vec<ClientKind>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PickupState {
    Stored,
    Fetched,
    Acknowledged,
    Expired,
}

impl PickupState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Stored => "stored",
            Self::Fetched => "fetched",
            Self::Acknowledged => "acknowledged",
            Self::Expired => "expired",
        }
    }

    pub fn parse(s: &str) -> Result<Self, ProtocolError> {
        match s {
            "stored" => Ok(Self::Stored),
            "fetched" => Ok(Self::Fetched),
            "acknowledged" => Ok(Self::Acknowledged),
            "expired" => Ok(Self::Expired),
            _ => Err(ProtocolError::InvalidState(s.to_owned())),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PickupReply {
    pub reply_id: String,
    pub parent_msg_id: String,
    pub from: Address,
    pub text: String,
    pub state: PickupState,
    pub created_at_ms: i64,
}
