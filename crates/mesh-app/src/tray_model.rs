use std::collections::BTreeMap;

use mesh_core::RecentMessageSummary;
use mesh_protocol::{CapabilityStatus, ClientKind, TailscaleLinkKind};
use mesh_watch::RecentNotificationSummary;

pub const MENU_ID_TOGGLE_PAUSE: &str = "act:toggle_pause";
pub const MENU_ID_TOGGLE_AWAY: &str = "act:toggle_away";
pub const MENU_ID_TEST_PUSH: &str = "act:test_push";
pub const MENU_ID_OPEN_LOGS: &str = "act:open_logs";
pub const MENU_ID_RELOAD_CONFIG: &str = "act:reload_config";
pub const MENU_ID_QUIT: &str = "act:quit";
pub const MENU_ID_COPY_PREFIX: &str = "copy:";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientWatchHealth {
    pub approval: CapabilityStatus,
    pub question: CapabilityStatus,
    pub completion: CapabilityStatus,
    pub active_waits: usize,
}

impl Default for ClientWatchHealth {
    fn default() -> Self {
        Self {
            approval: CapabilityStatus::Unknown,
            question: CapabilityStatus::Unknown,
            completion: CapabilityStatus::Unknown,
            active_waits: 0,
        }
    }
}

/// Immutable, timestamp-free visual snapshot passed from background Tokio to the OS tray thread.
/// Contains only connected-agent summaries (never historical/archived session lists) so the tray
/// menu stays ultra-minimal and never churns on idle 2-second poll ticks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraySnapshot {
    pub project: Option<mesh_core::project::Panel>,
    pub project_only: bool,
    pub read_only_mirror: bool,
    pub host: String,
    pub host_label: String,
    pub peer_label: String,
    pub peer_online: bool,
    pub paused: bool,
    pub persistence_degraded: bool,
    pub away: bool,
    pub active_waits: usize,
    pub tailscale_healthy: bool,
    pub tailscale_link: TailscaleLinkKind,
    pub live_sidecars: usize,
    pub local_connected_clients: Vec<ClientKind>,
    pub peer_connected_clients: Vec<ClientKind>,
    pub client_health: BTreeMap<ClientKind, ClientWatchHealth>,
    pub recent_messages: Vec<RecentMessageSummary>,
    pub recent_notifications: Vec<RecentNotificationSummary>,
}

impl TraySnapshot {
    pub fn empty(host: String, host_label: String, peer_label: String) -> Self {
        Self {
            project: None,
            project_only: false,
            read_only_mirror: false,
            host,
            host_label,
            peer_label,
            peer_online: false,
            paused: false,
            persistence_degraded: false,
            away: false,
            active_waits: 0,
            tailscale_healthy: false,
            tailscale_link: TailscaleLinkKind::Unknown,
            live_sidecars: 0,
            local_connected_clients: Vec::new(),
            peer_connected_clients: Vec::new(),
            client_health: BTreeMap::new(),
            recent_messages: Vec::new(),
            recent_notifications: Vec::new(),
        }
    }

    pub fn icon_state_key(&self) -> (bool, bool, bool) {
        (self.active_waits > 0, self.paused, self.tailscale_healthy)
    }

    pub fn format_client_short(client: ClientKind) -> &'static str {
        match client {
            ClientKind::Antigravity => "Antigravity",
            ClientKind::Codex => "Codex",
            ClientKind::Claude => "Claude",
            ClientKind::Dsh => "dsh",
            ClientKind::OpenCode => "OpenCode",
        }
    }

    pub fn host_header_line(host_label: &str, online: bool, count: usize) -> String {
        if !online {
            format!("{host_label}（离线）")
        } else {
            format!("{host_label} ({count})")
        }
    }

    pub fn format_agent_row(client: ClientKind, active_waits: usize) -> String {
        let badge = if active_waits > 0 { "⚠️" } else { "●" };
        format!("  {badge} {}", Self::format_client_short(client))
    }

    /// Menu bar displays only the minimalist triangle icon (no inline status text).
    pub fn status_bar_title(&self) -> String {
        String::new()
    }

    /// Formats the hover tooltip showing peer link mode (Direct vs DERP relay) and pause/away state.
    pub fn tooltip(&self) -> String {
        if self.read_only_mirror {
            return self.project.as_ref().map_or_else(
                || "AgentMesh · 正在核对只读副本".into(),
                |p| format!("AgentMesh · 只读副本 · {}", p.title),
            );
        }
        if self.project_only {
            return self.project.as_ref().map_or_else(
                || "AgentMesh · 正在核对项目".into(),
                |p| format!("AgentMesh · {}", p.title),
            );
        }
        let link_str = if !self.tailscale_healthy {
            "Tailscale: 离线/降级".to_owned()
        } else {
            match &self.tailscale_link {
                TailscaleLinkKind::Direct => "Tailscale: 直连".to_owned(),
                TailscaleLinkKind::Derp(relay) => format!("Tailscale: DERP 中继 ({relay})"),
                TailscaleLinkKind::Unknown => "Tailscale: 在线".to_owned(),
            }
        };
        let pause_str = if self.paused {
            if self.persistence_degraded {
                " · 已暂停(落盘降级)"
            } else {
                " · 已暂停"
            }
        } else {
            ""
        };
        let away_str = if self.away { " · 勿扰" } else { "" };
        let wait_str = if self.active_waits > 0 {
            format!(" · 待处理: {}", self.active_waits)
        } else {
            String::new()
        };
        format!(
            "AgentMesh ({}) · {link_str}{pause_str}{away_str}{wait_str}",
            self.host_label
        )
    }

    pub fn format_cap_short(cap: &CapabilityStatus) -> &'static str {
        match cap {
            CapabilityStatus::Supported => "OK",
            CapabilityStatus::Unknown => "Unknown",
            CapabilityStatus::Unavailable(r) => match r {
                mesh_protocol::ReasonCode::UnsupportedByClient => "Unsupported",
                mesh_protocol::ReasonCode::UnverifiedInPhase0 => "Unverified",
                mesh_protocol::ReasonCode::ConversationUninitialized => "Uninitialized",
                mesh_protocol::ReasonCode::SidecarOffline => "SidecarOffline",
                mesh_protocol::ReasonCode::PluginNotLoaded => "PluginNotLoaded",
                mesh_protocol::ReasonCode::PluginStalled => "PluginStalled",
                mesh_protocol::ReasonCode::InboxCorrupt => "InboxCorrupt",
                mesh_protocol::ReasonCode::VersionMismatch => "VersionMismatch",
                mesh_protocol::ReasonCode::SchemaDrift => "SchemaDrift",
                mesh_protocol::ReasonCode::CodexQueueHeld => "QueueHeld",
                mesh_protocol::ReasonCode::ClaudeAsleep => "Asleep",
                mesh_protocol::ReasonCode::DisabledByConfig => "Disabled",
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TrayAction {
    CopyAddress(String),
    TogglePause,
    ToggleAway,
    TestPush,
    OpenLogsDir,
    ReloadConfig,
    Quit,
}

impl TrayAction {
    pub fn from_menu_id(id: &str) -> Option<Self> {
        if let Some(addr) = id.strip_prefix(MENU_ID_COPY_PREFIX) {
            if !addr.is_empty() {
                return Some(Self::CopyAddress(addr.to_owned()));
            }
            return None;
        }
        match id {
            MENU_ID_TOGGLE_PAUSE => Some(Self::TogglePause),
            MENU_ID_TOGGLE_AWAY => Some(Self::ToggleAway),
            MENU_ID_TEST_PUSH => Some(Self::TestPush),
            MENU_ID_OPEN_LOGS => Some(Self::OpenLogsDir),
            MENU_ID_RELOAD_CONFIG => Some(Self::ReloadConfig),
            MENU_ID_QUIT => Some(Self::Quit),
            _ => None,
        }
    }
}

fn sdf_circle(px: f32, py: f32, cx: f32, cy: f32, r: f32) -> f32 {
    let dx = px - cx;
    let dy = py - cy;
    (dx * dx + dy * dy).sqrt() - r
}

fn sdf_segment(px: f32, py: f32, ax: f32, ay: f32, bx: f32, by: f32, radius: f32) -> f32 {
    let pax = px - ax;
    let pay = py - ay;
    let bax = bx - ax;
    let bay = by - ay;
    let denom = bax * bax + bay * bay;
    let h = if denom > 1e-6 {
        ((pax * bax + pay * bay) / denom).clamp(0.0, 1.0)
    } else {
        0.0
    };
    let dx = pax - bax * h;
    let dy = pay - bay * h;
    (dx * dx + dy * dy).sqrt() - radius
}

/// Generates a minimalist, analytically anti-aliased 3-node connected Mesh Triangle glyph
/// with ZERO external asset files:
/// - `monochrome_template = true` (macOS @2x Retina `44×44` -> 22pt, ~15pt optical core):
///   pure black-with-alpha template image so AppKit auto-adapts cleanly to Light and Dark menu bars.
/// - `monochrome_template = false` (Windows `32×32`):
///   crisp high-contrast glyph with subtle dark outline for both light and dark taskbars.
pub fn generate_tray_icon_rgba(
    has_alert: bool,
    paused: bool,
    healthy: bool,
    monochrome_template: bool,
) -> (Vec<u8>, u32, u32) {
    let size: u32 = if monochrome_template { 44 } else { 32 };
    let mut rgba = vec![0u8; (size * size * 4) as usize];

    // Normalized [0, 1] optical triangle vertices centered cleanly inside the status-bar cell.
    let (ax, ay) = (0.50f32, 0.25f32);
    let (bx, by) = (0.25f32, 0.72f32);
    let (cx, cy) = (0.75f32, 0.72f32);

    let node_r = if monochrome_template { 0.112f32 } else { 0.125f32 };
    let hole_r = node_r * 0.50;
    let edge_r = if monochrome_template { 0.032f32 } else { 0.038f32 };

    // Optional alert indicator dot in top-right corner.
    let (dx_dot, dy_dot, dot_r) = (0.83f32, 0.21f32, 0.105f32);
    let aa = 1.25 / (size as f32);

    let (fg_r, fg_g, fg_b) = if monochrome_template {
        (0u8, 0u8, 0u8)
    } else if has_alert {
        (245u8, 158u8, 11u8) // Amber
    } else if paused {
        (148u8, 163u8, 184u8) // Slate
    } else if healthy {
        (248u8, 250u8, 252u8) // Crisp light mesh
    } else {
        (147u8, 197u8, 253u8) // Soft blue local-only
    };

    for y in 0..size {
        for x in 0..size {
            let px = (x as f32 + 0.5) / (size as f32);
            let py = (y as f32 + 0.5) / (size as f32);

            let d_a = sdf_circle(px, py, ax, ay, node_r);
            let d_b = sdf_circle(px, py, bx, by, node_r);
            let d_c = sdf_circle(px, py, cx, cy, node_r);
            let d_nodes_solid = d_a.min(d_b).min(d_c);

            let d_edges = sdf_segment(px, py, ax, ay, bx, by, edge_r)
                .min(sdf_segment(px, py, bx, by, cx, cy, edge_r))
                .min(sdf_segment(px, py, cx, cy, ax, ay, edge_r));

            // Paused uses clean hollow-ring nodes; active uses crisp solid nodes.
            let mut d_glyph = if paused {
                let h_a = sdf_circle(px, py, ax, ay, hole_r);
                let h_b = sdf_circle(px, py, bx, by, hole_r);
                let h_c = sdf_circle(px, py, cx, cy, hole_r);
                let d_holes = h_a.min(h_b).min(h_c);
                d_nodes_solid.min(d_edges).max(-d_holes)
            } else {
                d_nodes_solid.min(d_edges)
            };

            let mut is_alert_dot = false;
            if has_alert {
                let d_dot = sdf_circle(px, py, dx_dot, dy_dot, dot_r);
                let d_knockout = sdf_circle(px, py, dx_dot, dy_dot, dot_r + 0.045);
                d_glyph = d_glyph.max(-d_knockout);
                if d_dot < d_glyph {
                    is_alert_dot = true;
                    d_glyph = d_dot;
                }
            }

            let cov_fg = (0.5 - d_glyph / aa).clamp(0.0, 1.0);
            let idx = ((y * size + x) * 4) as usize;

            if monochrome_template {
                if cov_fg > 0.001 {
                    let alpha = (cov_fg * 255.0).round() as u8;
                    rgba[idx] = fg_r;
                    rgba[idx + 1] = fg_g;
                    rgba[idx + 2] = fg_b;
                    rgba[idx + 3] = alpha;
                }
            } else {
                // Subtle dark halo behind the foreground glyph so Windows light & dark taskbars
                // both keep crisp contrast.
                let cov_halo = (0.5 - (d_glyph - 0.030) / aa).clamp(0.0, 1.0);
                if cov_halo > 0.001 {
                    let (r, g, b) = if is_alert_dot {
                        (245u8, 158u8, 11u8)
                    } else {
                        (fg_r, fg_g, fg_b)
                    };
                    let out_a = cov_fg + (1.0 - cov_fg) * (cov_halo * 0.72);
                    let blend = if out_a > 1e-5 { cov_fg / out_a } else { 0.0 };
                    rgba[idx] = ((r as f32) * blend + 20.0 * (1.0 - blend)).round() as u8;
                    rgba[idx + 1] = ((g as f32) * blend + 24.0 * (1.0 - blend)).round() as u8;
                    rgba[idx + 2] = ((b as f32) * blend + 32.0 * (1.0 - blend)).round() as u8;
                    rgba[idx + 3] = (out_a * 255.0).round() as u8;
                }
            }
        }
    }
    (rgba, size, size)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tray_snapshot_formats_per_agent_rows_icon_only_title_and_tooltip() {
        let mut snap = TraySnapshot::empty("mac".into(), "Mac".into(), "Windows".into());
        snap.local_connected_clients = vec![ClientKind::Antigravity, ClientKind::Codex];
        snap.peer_online = false;
        snap.tailscale_healthy = true;
        snap.tailscale_link = TailscaleLinkKind::Derp("hkg".into());

        assert_eq!(snap.status_bar_title(), "");
        assert_eq!(TraySnapshot::host_header_line("Mac", true, 2), "Mac (2)");
        assert_eq!(TraySnapshot::host_header_line("Windows", false, 0), "Windows（离线）");
        assert_eq!(
            TraySnapshot::format_agent_row(ClientKind::Antigravity, 0),
            "  ● Antigravity"
        );
        assert_eq!(
            TraySnapshot::format_agent_row(ClientKind::Codex, 1),
            "  ⚠️ Codex"
        );
        assert!(snap.tooltip().contains("DERP 中继 (hkg)"));

        snap.peer_online = true;
        snap.peer_connected_clients = vec![ClientKind::Antigravity, ClientKind::Claude];
        snap.active_waits = 1;
        assert!(snap.tooltip().contains("待处理: 1"));

        snap.paused = true;
        assert!(snap.tooltip().contains("已暂停"));

        snap.tailscale_link = TailscaleLinkKind::Direct;
        assert!(snap.tooltip().contains("Tailscale: 直连"));
        assert_eq!(TraySnapshot::format_cap_short(&CapabilityStatus::Supported), "OK");
        assert_eq!(
            TraySnapshot::format_cap_short(&CapabilityStatus::Unavailable(
                mesh_protocol::ReasonCode::ConversationUninitialized
            )),
            "Uninitialized"
        );
    }

    #[test]
    fn tray_action_menu_id_roundtrip_and_sdf_icon_dimensions() {
        assert_eq!(
            TrayAction::from_menu_id("copy:mac/codex/thr-1"),
            Some(TrayAction::CopyAddress("mac/codex/thr-1".into()))
        );
        assert_eq!(
            TrayAction::from_menu_id(MENU_ID_TOGGLE_PAUSE),
            Some(TrayAction::TogglePause)
        );
        assert_eq!(
            TrayAction::from_menu_id(MENU_ID_QUIT),
            Some(TrayAction::Quit)
        );
        assert_eq!(TrayAction::from_menu_id("unknown"), None);

        let (rgba_mac, w_mac, h_mac) = generate_tray_icon_rgba(false, false, true, true);
        assert_eq!((w_mac, h_mac), (44, 44));
        assert_eq!(rgba_mac.len(), 44 * 44 * 4);
        assert!(rgba_mac.as_chunks::<4>().0.iter().any(|px| px[3] > 200));

        let (rgba_win, w_win, h_win) = generate_tray_icon_rgba(true, true, true, false);
        assert_eq!((w_win, h_win), (32, 32));
        assert_eq!(rgba_win.len(), 32 * 32 * 4);
        assert!(rgba_win.as_chunks::<4>().0.iter().any(|px| px[3] > 200));
    }
}
