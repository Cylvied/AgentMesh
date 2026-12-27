use mesh_protocol::ClientKind;
use muda::{CheckMenuItem, Menu, MenuItem, PredefinedMenuItem, Submenu};
use tray_icon::Icon;

use crate::tray_model::{
    generate_tray_icon_rgba, TraySnapshot, MENU_ID_OPEN_LOGS, MENU_ID_QUIT,
    MENU_ID_RELOAD_CONFIG, MENU_ID_TEST_PUSH, MENU_ID_TOGGLE_AWAY, MENU_ID_TOGGLE_PAUSE,
};

pub fn build_tray_icon_graphic(snap: &TraySnapshot, monochrome_template: bool) -> Option<Icon> {
    let (rgba, w, h) = generate_tray_icon_rgba(
        snap.active_waits > 0,
        snap.paused,
        snap.tailscale_healthy,
        monochrome_template,
    );
    Icon::from_rgba(rgba, w, h).ok()
}

/// Builds the minimalist native `muda::Menu` from an immutable `TraySnapshot`:
/// shows only connected agents per host (never historical/archived session lists).
/// Runs strictly on the OS main thread with ZERO blocking I/O.
pub fn build_muda_menu(snap: &TraySnapshot) -> Menu {
    let menu = Menu::new();

    // Status header (disabled info item).
    let header = MenuItem::new(snap.tooltip(), false, None);
    let _ = menu.append(&header);
    let _ = menu.append(&PredefinedMenuItem::separator());

    if let Some(project) = &snap.project {
        let items = project.rows.iter().map(|row| match &row.token {
            Some(token) => MenuItem::with_id(format!("project:{token}"), &row.text, true, None),
            None => MenuItem::new(&row.text, false, None),
        });
        if snap.project_only {
            for item in items {
                let _ = menu.append(&item);
            }
        } else {
            let sub = Submenu::new(format!("本机项目 · {}", project.title), true);
            for item in items {
                let _ = sub.append(&item);
            }
            let _ = menu.append(&sub);
            let _ = menu.append(&PredefinedMenuItem::separator());
        }
    }
    if snap.project_only {
        let _ = menu.append(&PredefinedMenuItem::separator());
        let _ = menu.append(&MenuItem::with_id(MENU_ID_QUIT, "退出项目托盘", true, None));
        return menu;
    }

    // Local host connected agents (one agent per row, never individual/archived sessions).
    let local_hdr = MenuItem::new(
        TraySnapshot::host_header_line(&snap.host_label, true, snap.local_connected_clients.len()),
        false,
        None,
    );
    let _ = menu.append(&local_hdr);
    if snap.local_connected_clients.is_empty() {
        let _ = menu.append(&MenuItem::new("  (暂无在线 Agent)", false, None));
    } else {
        for &client in &snap.local_connected_clients {
            let waits = snap
                .client_health
                .get(&client)
                .map(|h| h.active_waits)
                .unwrap_or(0);
            let _ = menu.append(&MenuItem::new(
                TraySnapshot::format_agent_row(client, waits),
                false,
                None,
            ));
        }
    }

    // Peer host connected agents (one agent per row).
    let peer_label = snap.peer_label.trim();
    if !peer_label.is_empty() {
        let peer_hdr = MenuItem::new(
            TraySnapshot::host_header_line(
                peer_label,
                snap.peer_online,
                snap.peer_connected_clients.len(),
            ),
            false,
            None,
        );
        let _ = menu.append(&peer_hdr);
        if snap.peer_online {
            if snap.peer_connected_clients.is_empty() {
                let _ = menu.append(&MenuItem::new("  (暂无在线 Agent)", false, None));
            } else {
                for &client in &snap.peer_connected_clients {
                    let _ = menu.append(&MenuItem::new(
                        TraySnapshot::format_agent_row(client, 0),
                        false,
                        None,
                    ));
                }
            }
        }
    }

    let _ = menu.append(&PredefinedMenuItem::separator());

    // Client watch health submenu (all 5 clients + Sidecar status).
    let health_sub = Submenu::new("客户端提醒健康度", true);
    let _ = health_sub.append(&MenuItem::new(
        format!(
            "Antigravity Sidecar: {} 在线 · 待处理提醒: {}",
            snap.live_sidecars, snap.active_waits
        ),
        false,
        None,
    ));
    let _ = health_sub.append(&PredefinedMenuItem::separator());
    for client in [
        ClientKind::Antigravity,
        ClientKind::Codex,
        ClientKind::Claude,
        ClientKind::Dsh,
        ClientKind::OpenCode,
    ] {
        let h = snap.client_health.get(&client).cloned().unwrap_or_default();
        let label = format!(
            "{}: 审批={} 提问={} 完成={} (待处理 {})",
            client.display_label(),
            TraySnapshot::format_cap_short(&h.approval),
            TraySnapshot::format_cap_short(&h.question),
            TraySnapshot::format_cap_short(&h.completion),
            h.active_waits
        );
        let item = MenuItem::new(label, false, None);
        let _ = health_sub.append(&item);
    }
    let _ = menu.append(&health_sub);

    // Recent messages submenu (up to 5 sanitized metadata entries).
    let recent_msg_sub = Submenu::new(
        format!("近期通信 ({})", snap.recent_messages.len().min(5)),
        true,
    );
    if snap.recent_messages.is_empty() {
        let _ = recent_msg_sub.append(&MenuItem::new("(暂无记录)", false, None));
    } else {
        for m in snap.recent_messages.iter().take(5) {
            let line = format!("{} → {} [{}]", m.from, m.to, m.state.as_str());
            let _ = recent_msg_sub.append(&MenuItem::new(line, false, None));
        }
    }
    let _ = menu.append(&recent_msg_sub);

    // Recent notifications submenu (up to 5 sanitized summaries).
    let recent_notif_sub = Submenu::new(
        format!("近期提醒 ({})", snap.recent_notifications.len().min(5)),
        true,
    );
    if snap.recent_notifications.is_empty() {
        let _ = recent_notif_sub.append(&MenuItem::new("(暂无记录)", false, None));
    } else {
        for n in snap.recent_notifications.iter().take(5) {
            let line = format!("{} · {} [{:?}]", n.title, n.body, n.status);
            let _ = recent_notif_sub.append(&MenuItem::new(line, false, None));
        }
    }
    let _ = menu.append(&recent_notif_sub);

    let _ = menu.append(&PredefinedMenuItem::separator());

    // Controls.
    let pause_item = CheckMenuItem::with_id(
        MENU_ID_TOGGLE_PAUSE,
        "全局 Mesh 暂停",
        true,
        snap.paused,
        None,
    );
    let away_item = CheckMenuItem::with_id(
        MENU_ID_TOGGLE_AWAY,
        "Away 勿扰模式（仅推审批/提问/报错）",
        true,
        snap.away,
        None,
    );
    let test_push = MenuItem::with_id(MENU_ID_TEST_PUSH, "发送测试提醒 (Test Push)", true, None);
    let open_logs = MenuItem::with_id(MENU_ID_OPEN_LOGS, "打开日志目录", true, None);
    let reload_cfg = MenuItem::with_id(MENU_ID_RELOAD_CONFIG, "热重载配置", true, None);
    let quit_item = MenuItem::with_id(MENU_ID_QUIT, "退出 AgentMesh", true, None);

    let _ = menu.append(&pause_item);
    let _ = menu.append(&away_item);
    let _ = menu.append(&PredefinedMenuItem::separator());
    let _ = menu.append(&test_push);
    let _ = menu.append(&open_logs);
    let _ = menu.append(&reload_cfg);
    let _ = menu.append(&PredefinedMenuItem::separator());
    let _ = menu.append(&quit_item);

    menu
}
