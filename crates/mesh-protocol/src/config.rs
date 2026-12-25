use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::net::Ipv4Addr;

use crate::{
    crypto::{decode_key_hex, MAX_TEXT_BYTES},
    types::{validate_host_id, validate_session_id, ClientKind},
    ProtocolError,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MeshConfig {
    pub version: u32,
    pub host: String,
    pub host_label: String,
    pub bind_tailscale_ip: String,
    #[serde(default)]
    pub self_node_id: Option<String>,
    pub port: u16,
    #[serde(default = "default_max_hops")]
    pub max_hops: u32,
    #[serde(default = "default_max_text_bytes")]
    pub max_text_bytes: usize,
    #[serde(default)]
    pub share_session_titles: bool,
    #[serde(default)]
    pub allow_start_session: bool,
    #[serde(default)]
    pub allow_codex_exec_resume: bool,
    #[serde(default)]
    pub allowed_folders: BTreeMap<String, String>,
    #[serde(default)]
    pub allowed_models: BTreeMap<ClientKind, Vec<String>>,
    #[serde(default)]
    pub project_aliases: BTreeMap<String, String>,
    #[serde(default)]
    pub peers: BTreeMap<String, PeerConfig>,
    #[serde(default)]
    pub clients: BTreeMap<ClientKind, ClientToggle>,
    #[serde(default)]
    pub watch: WatchConfig,
}

fn default_max_hops() -> u32 {
    10
}

fn default_max_text_bytes() -> usize {
    MAX_TEXT_BYTES
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerConfig {
    pub ip: String,
    pub port: u16,
    #[serde(default)]
    pub node_id: Option<String>,
    pub shared_key_hex: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientToggle {
    #[serde(default = "default_true")]
    pub enabled: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub shadow_mode: bool,
    #[serde(default = "default_notify_owner")]
    pub notify_owner: String,
    #[serde(default = "default_mode")]
    pub mode: String,
    #[serde(default = "default_true")]
    pub notify_on_task_done: bool,
    #[serde(default = "default_true")]
    pub notify_on_interactive_attention: bool,
    /// Suppress Bark `TaskDone` notifications for turns initiated by AgentMesh inter-agent
    /// messaging (`mesh_send` / `mesh_reply` / `mesh_start_session`), while still notifying on
    /// human approvals, questions, and errors (default: true).
    #[serde(default = "default_true")]
    pub suppress_mesh_driven_task_done: bool,
    /// Suppress Bark `TaskDone` notifications for headless / non-interactive sub-invocations
    /// (e.g. `claude -p` without a UI surface or subagents), while still notifying on approvals
    /// and errors (default: true).
    #[serde(default = "default_true")]
    pub suppress_headless_task_done: bool,
    #[serde(default)]
    pub away_schedule: AwayScheduleConfig,
    #[serde(default)]
    pub notifier: NotifierConfig,
}

impl Default for WatchConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            shadow_mode: false,
            notify_owner: default_notify_owner(),
            mode: default_mode(),
            notify_on_task_done: true,
            notify_on_interactive_attention: true,
            suppress_mesh_driven_task_done: true,
            suppress_headless_task_done: true,
            away_schedule: AwayScheduleConfig::default(),
            notifier: NotifierConfig::default(),
        }
    }
}

fn default_notify_owner() -> String {
    "local".into()
}

fn default_mode() -> String {
    "actionable".into()
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AwayScheduleConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub windows: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotifierConfig {
    #[serde(rename = "type", default = "default_bark_type")]
    pub kind: String,
    #[serde(default = "default_bark_server")]
    pub bark_server: String,
    #[serde(default)]
    pub bark_key: String,
    #[serde(default = "default_group")]
    pub group: String,
    #[serde(default = "default_level")]
    pub level: String,
}

impl Default for NotifierConfig {
    fn default() -> Self {
        Self {
            kind: default_bark_type(),
            bark_server: default_bark_server(),
            bark_key: String::new(),
            group: default_group(),
            level: default_level(),
        }
    }
}

fn default_bark_type() -> String {
    "bark".into()
}

fn default_bark_server() -> String {
    "https://api.day.app".into()
}

fn default_group() -> String {
    "AgentMesh".into()
}

fn default_level() -> String {
    "timeSensitive".into()
}

/// Checks whether an IPv4 address lies strictly within Tailscale CGNAT `100.64.0.0/10`.
pub fn is_tailscale_cgnat_ipv4(ip: Ipv4Addr) -> bool {
    let octets = ip.octets();
    octets[0] == 100 && (octets[1] & 0b1100_0000) == 64
}

pub fn parse_tailscale_ipv4(raw: &str) -> Result<Ipv4Addr, ProtocolError> {
    let ip: Ipv4Addr = raw
        .parse()
        .map_err(|_| ProtocolError::InvalidTailscaleIp(raw.to_owned()))?;
    if !is_tailscale_cgnat_ipv4(ip) {
        return Err(ProtocolError::InvalidTailscaleIp(raw.to_owned()));
    }
    Ok(ip)
}

pub fn parse_dnd_window(spec: &str) -> Option<(u16, u16)> {
    let (start_s, end_s) = spec.split_once('-')?;
    let parse_hm = |part: &str| -> Option<u16> {
        let (h_s, m_s) = part.trim().split_once(':')?;
        let h: u16 = h_s.parse().ok()?;
        let m: u16 = m_s.parse().ok()?;
        if h < 24 && m < 60 {
            Some(h * 60 + m)
        } else {
            None
        }
    };
    Some((parse_hm(start_s)?, parse_hm(end_s)?))
}

impl MeshConfig {
    pub fn validate(&self) -> Result<(), ProtocolError> {
        if self.version != 1 {
            return Err(ProtocolError::UnsupportedVersion(self.version));
        }
        validate_host_id(&self.host)?;
        if self.host_label.trim().is_empty() || self.host_label.len() > 32 {
            return Err(ProtocolError::InvalidConfig("invalid host_label".into()));
        }
        parse_tailscale_ipv4(&self.bind_tailscale_ip)?;
        if self.port == 0 {
            return Err(ProtocolError::InvalidConfig("port must be > 0".into()));
        }
        if self.max_hops == 0 || self.max_hops > 100 {
            return Err(ProtocolError::InvalidConfig(
                "max_hops must be in 1..=100".into(),
            ));
        }
        if self.max_text_bytes == 0 || self.max_text_bytes > MAX_TEXT_BYTES {
            return Err(ProtocolError::InvalidConfig(format!(
                "max_text_bytes must be in 1..={MAX_TEXT_BYTES}"
            )));
        }
        for folder_id in self.allowed_folders.keys() {
            validate_session_id(folder_id)?;
        }
        for (peer_host, peer) in &self.peers {
            validate_host_id(peer_host)?;
            if peer_host == &self.host {
                return Err(ProtocolError::InvalidConfig(
                    "peer host cannot equal self host".into(),
                ));
            }
            parse_tailscale_ipv4(&peer.ip)?;
            if peer.port == 0 {
                return Err(ProtocolError::InvalidConfig("peer port must be > 0".into()));
            }
            decode_key_hex(&peer.shared_key_hex)?;
        }
        if self.watch.notify_owner != "local" {
            return Err(ProtocolError::InvalidConfig(
                "watch.notify_owner must be 'local'".into(),
            ));
        }
        if self.watch.mode != "actionable" {
            return Err(ProtocolError::InvalidConfig(
                "watch.mode must be 'actionable'".into(),
            ));
        }
        for w in &self.watch.away_schedule.windows {
            if parse_dnd_window(w).is_none() {
                return Err(ProtocolError::InvalidConfig(format!(
                    "invalid away_schedule window: {w}"
                )));
            }
        }
        if self.watch.enabled
            && !self.watch.notifier.bark_server.starts_with("https://")
        {
            return Err(ProtocolError::InvalidConfig(
                "bark_server must use https://".into(),
            ));
        }
        Ok(())
    }

    pub fn peer_key(&self, peer_host: &str) -> Result<[u8; 32], ProtocolError> {
        let peer = self
            .peers
            .get(peer_host)
            .ok_or_else(|| ProtocolError::UnknownPeer(peer_host.to_owned()))?;
        decode_key_hex(&peer.shared_key_hex)
    }
}
