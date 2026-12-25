use std::collections::BTreeMap;
use std::io::Read;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use mesh_protocol::{MeshConfig, TailscaleLinkKind};
use serde::Deserialize;

use crate::{ChildProcessGuard, PlatformError};

pub const TAILSCALE_QUERY_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_TAILSCALE_JSON_BYTES: u64 = 2 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedPeerNode {
    pub host: String,
    pub ip: String,
    pub node_id: String,
    pub online: bool,
    pub link: TailscaleLinkKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedTailscaleSnapshot {
    pub self_id: String,
    pub self_ip: String,
    pub peers: BTreeMap<String, VerifiedPeerNode>,
}

#[derive(Debug, Deserialize)]
struct RawTailscaleStatus {
    #[serde(rename = "BackendState")]
    backend_state: String,
    #[serde(rename = "Self")]
    self_node: RawPeer,
    #[serde(rename = "Peer", default)]
    peers: BTreeMap<String, RawPeer>,
}

#[derive(Debug, Deserialize)]
struct RawPeer {
    #[serde(rename = "ID", default)]
    id: String,
    #[serde(rename = "TailscaleIPs", default)]
    tailscale_ips: Vec<String>,
    #[serde(rename = "Online", default)]
    online: bool,
    #[serde(rename = "CurAddr", default)]
    cur_addr: String,
    #[serde(rename = "Relay", default)]
    relay: String,
}

/// Parses and verifies `tailscale status --json` against configured bind IP, Self NodeID,
/// and peer IPs/NodeIDs. Explicitly permits both direct and DERP-relayed Tailscale paths.
pub fn verify_tailscale_status_json(
    raw_json: &str,
    config: &MeshConfig,
) -> Result<VerifiedTailscaleSnapshot, PlatformError> {
    let parsed: RawTailscaleStatus = serde_json::from_str(raw_json)
        .map_err(|e| PlatformError::TailscaleUnavailable(format!("invalid status json: {e}")))?;

    if parsed.backend_state != "Running" {
        return Err(PlatformError::TailscaleUnavailable(format!(
            "backend state is {}",
            parsed.backend_state
        )));
    }

    if !parsed
        .self_node
        .tailscale_ips
        .iter()
        .any(|ip| ip == &config.bind_tailscale_ip)
    {
        return Err(PlatformError::TailscaleIdentityMismatch(format!(
            "bind_tailscale_ip {} is not assigned to local Tailscale Self node",
            config.bind_tailscale_ip
        )));
    }

    if let Some(ref pinned_self) = config.self_node_id {
        if !pinned_self.is_empty() && &parsed.self_node.id != pinned_self {
            return Err(PlatformError::TailscaleIdentityMismatch(
                "local Tailscale Self NodeID mismatch".into(),
            ));
        }
    }

    let mut verified_peers = BTreeMap::new();
    for (peer_host, pcfg) in &config.peers {
        let matched = parsed
            .peers
            .values()
            .find(|p| p.tailscale_ips.iter().any(|ip| ip == &pcfg.ip));
        let Some(peer) = matched else {
            return Err(PlatformError::TailscaleIdentityMismatch(format!(
                "configured peer {peer_host} IP {} not found in Tailscale peer map",
                pcfg.ip
            )));
        };
        if let Some(ref pinned_peer) = pcfg.node_id {
            if !pinned_peer.is_empty() && &peer.id != pinned_peer {
                return Err(PlatformError::TailscaleIdentityMismatch(format!(
                    "configured peer {peer_host} NodeID mismatch"
                )));
            }
        }
        let link = if !peer.cur_addr.trim().is_empty() {
            TailscaleLinkKind::Direct
        } else if !peer.relay.trim().is_empty() {
            TailscaleLinkKind::Derp(peer.relay.clone())
        } else {
            TailscaleLinkKind::Unknown
        };
        verified_peers.insert(
            peer_host.clone(),
            VerifiedPeerNode {
                host: peer_host.clone(),
                ip: pcfg.ip.clone(),
                node_id: peer.id.clone(),
                online: peer.online,
                link,
            },
        );
    }

    Ok(VerifiedTailscaleSnapshot {
        self_id: parsed.self_node.id,
        self_ip: config.bind_tailscale_ip.clone(),
        peers: verified_peers,
    })
}

/// Queries local `tailscale status --json` with bounded timeout and managed child cleanup
/// (propagating `ChildProcessGuard` / Windows Job Object errors and bounding stdout reads - P1-10).
pub fn query_and_verify_tailscale(
    config: &MeshConfig,
) -> Result<VerifiedTailscaleSnapshot, PlatformError> {
    let guard = ChildProcessGuard::new().map_err(|e| {
        PlatformError::TailscaleUnavailable(format!("child process guard init failed: {e}"))
    })?;
    let mut child = Command::new("tailscale")
        .args(["status", "--json"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| PlatformError::TailscaleUnavailable(format!("tailscale exec failed: {e}")))?;

    if let Err(e) = guard.attach_pid(child.id()) {
        let _ = child.kill();
        let _ = child.wait();
        return Err(PlatformError::TailscaleUnavailable(format!(
            "child process guard attach failed: {e}"
        )));
    }

    let stdout_handle = child.stdout.take();
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(out) = stdout_handle {
            let _ = out.take(MAX_TAILSCALE_JSON_BYTES).read_to_end(&mut buf);
        }
        let _ = tx.send(buf);
    });

    let deadline = Instant::now() + TAILSCALE_QUERY_TIMEOUT;
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break st,
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(PlatformError::TailscaleUnavailable(
                        "tailscale status timed out".into(),
                    ));
                }
                std::thread::sleep(Duration::from_millis(25));
            }
            Err(e) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(PlatformError::TailscaleUnavailable(format!(
                    "tailscale wait failed: {e}"
                )));
            }
        }
    };

    if !status.success() {
        return Err(PlatformError::TailscaleUnavailable(
            "tailscale status returned non-zero exit code".into(),
        ));
    }
    let rem = deadline
        .saturating_duration_since(Instant::now())
        .max(Duration::from_millis(100));
    let bytes = rx.recv_timeout(rem).map_err(|_| {
        PlatformError::TailscaleUnavailable("tailscale stdout read timed out".into())
    })?;
    let raw = String::from_utf8_lossy(&bytes);
    verify_tailscale_status_json(&raw, config)
}
