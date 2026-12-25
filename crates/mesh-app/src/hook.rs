use std::io::{self, Read, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use mesh_core::now_epoch_ms;
use mesh_platform::local_ipc_request_sync;
use mesh_protocol::{ApprovalKind, ClientKind};
use mesh_watch::{
    classify_antigravity_stop, classify_claude_notification, classify_claude_turn_end,
    classify_codex_stop, should_notify_codex_permission_request, ApprovalSource,
    StopClassification, WatchEvent, WatchEventKind,
};
use serde_json::{json, Value};

const MAX_HOOK_STDIN_BYTES: usize = 1024 * 1024;
const HOOK_HARD_WATCHDOG_MS: u64 = 550;
const HOOK_STDIN_READ_TIMEOUT_MS: u64 = 150;
const HOOK_IPC_TIMEOUT_MS: u64 = 250;

/// Pure synchronous hook subcommand (ZERO Tokio, ZERO SQLite, ALWAYS exits 0 within <= 800ms).
/// Spawns an independent watchdog thread immediately so unclosed stdin or a stalled IPC socket
/// can never block the parent coding client.
pub fn run_hook_sync(data_dir: &Path, client_arg: &str, event_arg: &str) -> ! {
    let is_agy_stop = client_arg == "antigravity" && event_arg.eq_ignore_ascii_case("stop");

    // Independent hard wall-clock watchdog (<= 800ms contract).
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(HOOK_HARD_WATCHDOG_MS));
        emit_hook_stdout_and_exit(is_agy_stop);
    });

    let _ = process_hook_inner(data_dir, client_arg, event_arg);
    emit_hook_stdout_and_exit(is_agy_stop);
}

static HOOK_EXITED: AtomicBool = AtomicBool::new(false);

fn emit_hook_stdout_and_exit(is_agy_stop: bool) -> ! {
    // P2-11: Ensure watchdog and main thread can NEVER both print `{"decision":"stop"}`!
    if HOOK_EXITED
        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        .is_err()
    {
        std::thread::sleep(Duration::from_millis(50));
        std::process::exit(0);
    }
    if is_agy_stop {
        let mut out = io::stdout().lock();
        let _ = out.write_all(b"{\"decision\":\"stop\"}\n");
        let _ = out.flush();
    }
    std::process::exit(0);
}

fn read_stdin_bounded_timeout(timeout: Duration) -> Option<Vec<u8>> {
    let (tx, rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        let stdin = io::stdin();
        let mut handle = stdin.lock();
        loop {
            let remaining = MAX_HOOK_STDIN_BYTES.saturating_sub(buf.len());
            if remaining == 0 {
                break;
            }
            let cap = chunk.len().min(remaining);
            match handle.read(&mut chunk[..cap]) {
                Ok(0) => break,
                Ok(n) => {
                    buf.extend_from_slice(&chunk[..n]);
                    if serde_json::from_slice::<Value>(&buf).is_ok() {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
        let _ = tx.send(buf);
    });
    rx.recv_timeout(timeout).ok()
}

fn is_subagent_or_headless_hook(payload: &Value) -> bool {
    if payload
        .get("interactive_surface")
        .or_else(|| payload.get("interactiveSurface"))
        .and_then(Value::as_bool)
        == Some(false)
    {
        return true;
    }
    if payload
        .get("headless")
        .or_else(|| payload.get("is_subagent"))
        .or_else(|| payload.get("isSubagent"))
        .and_then(Value::as_bool)
        == Some(true)
    {
        return true;
    }
    non_empty_str(
        payload,
        &["parent_conversation_id", "parentConversationId"],
    )
    .is_some()
}

fn non_empty_str<'a>(payload: &'a Value, keys: &[&str]) -> Option<&'a str> {
    for k in keys {
        if let Some(s) = payload.get(*k).and_then(Value::as_str) {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                return Some(trimmed);
            }
        }
    }
    None
}

fn send_clear_waits(
    data_dir: &Path,
    client: ClientKind,
    session_id: &str,
    interaction_id: Option<&str>,
) {
    let req = json!({
        "action": "clear_hook_waits",
        "client": client.as_str(),
        "session_id": session_id,
        "interaction_id": interaction_id,
    });
    let _ = local_ipc_request_sync(
        data_dir,
        "hook",
        &req,
        Duration::from_millis(HOOK_IPC_TIMEOUT_MS),
    );
}

fn process_hook_inner(data_dir: &Path, client_arg: &str, event_arg: &str) -> Option<()> {
    let client = ClientKind::parse(client_arg).ok()?;
    let raw = read_stdin_bounded_timeout(Duration::from_millis(HOOK_STDIN_READ_TIMEOUT_MS))?;
    if raw.is_empty() {
        return None;
    }
    let payload: Value = serde_json::from_slice(&raw).ok()?;
    let now_ms = now_epoch_ms();

    // Require a real non-empty session identifier (includes camelCase `conversationId` from Antigravity protojson!).
    let session_id = non_empty_str(
        &payload,
        &[
            "session_id",
            "conversationId",
            "conversation_id",
            "thread_id",
            "threadId",
        ],
    )?
    .to_owned();

    let explicit_turn_id = non_empty_str(&payload, &["turn_id", "turnId"]).map(str::to_owned);

    let (turn_id, kind, interaction_id, source) = match (client, event_arg) {
        (ClientKind::Antigravity, "stop" | "Stop") => {
            let fully_idle = payload
                .get("fullyIdle")
                .or_else(|| payload.get("fully_idle"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let reason = payload
                .get("terminationReason")
                .or_else(|| payload.get("termination_reason"))
                .and_then(Value::as_str)
                .unwrap_or("");
            // Spec §7.1 explicitly specifies `turn_end:{turn_id_or_stop_ms}` for Antigravity Stop.
            let agy_turn = explicit_turn_id
                .or_else(|| {
                    payload
                        .get("stop_ms")
                        .or_else(|| payload.get("timestamp_ms"))
                        .and_then(Value::as_i64)
                        .map(|ms| ms.to_string())
                })
                .unwrap_or_else(|| now_ms.to_string());
            let kind = match classify_antigravity_stop(fully_idle, reason) {
                StopClassification::TaskDone => WatchEventKind::TaskDone,
                StopClassification::TaskError => WatchEventKind::TaskError,
                StopClassification::SilentClear => {
                    send_clear_waits(data_dir, client, &session_id, None);
                    return Some(());
                }
                StopClassification::UnknownSchemaDrift => return None,
            };
            (
                agy_turn.clone(),
                kind,
                format!("turn_end:{agy_turn}"),
                ApprovalSource::PrimaryHook,
            )
        }
        (ClientKind::Codex, "permission_request" | "PermissionRequest") => {
            let reviewer_owned = payload
                .get("approvals_reviewer")
                .or_else(|| payload.get("approvalsReviewer"))
                .and_then(Value::as_str)
                .map(str::to_owned)
                .or_else(read_codex_config_approvals_reviewer);
            if !should_notify_codex_permission_request(reviewer_owned.as_deref()) {
                return None;
            }
            let tid = explicit_turn_id?;
            // P0-1: When official Codex 0.180 `PermissionRequest` omits `tool_use_id`,
            // delegate to daemon-side monotonic sequence (`__alloc_seq__`) so two approvals
            // of the same tool in the same turn (e.g. deny then retry) NEVER merge!
            let iid = match non_empty_str(&payload, &["tool_use_id", "toolUseId"]) {
                Some(id) => format!("codex_perm:{id}"),
                None => {
                    // Require at least `tool_name` to verify valid PermissionRequest schema.
                    let _ = non_empty_str(&payload, &["tool_name", "toolName"])?;
                    format!("codex_perm:{tid}:__alloc_seq__")
                }
            };
            (
                tid,
                WatchEventKind::ApprovalRequired(ApprovalKind::Permission),
                iid,
                ApprovalSource::PrimaryHook,
            )
        }
        (ClientKind::Codex, "post_tool_use" | "PostToolUse") => {
            let iid = non_empty_str(&payload, &["tool_use_id", "toolUseId"])
                .map(|id| format!("codex_perm:{id}"));
            send_clear_waits(data_dir, client, &session_id, iid.as_deref());
            return Some(());
        }
        (ClientKind::Codex, "interrupt" | "Interrupt") => {
            send_clear_waits(data_dir, client, &session_id, None);
            return Some(());
        }
        (ClientKind::Codex, "stop" | "Stop") => {
            let active = payload
                .get("stop_hook_active")
                .or_else(|| payload.get("stopHookActive"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let reason = payload
                .get("stop_reason")
                .or_else(|| payload.get("stopReason"))
                .or_else(|| payload.get("reason"))
                .or_else(|| payload.get("status"))
                .and_then(Value::as_str)
                .unwrap_or("");
            let tid = explicit_turn_id?;
            let kind = match classify_codex_stop(active, reason) {
                StopClassification::TaskDone => WatchEventKind::TaskDone,
                StopClassification::TaskError => WatchEventKind::TaskError,
                StopClassification::SilentClear => {
                    send_clear_waits(data_dir, client, &session_id, None);
                    return Some(());
                }
                StopClassification::UnknownSchemaDrift => return None,
            };
            (
                tid.clone(),
                kind,
                format!("turn_end:{tid}"),
                ApprovalSource::PrimaryHook,
            )
        }
        (ClientKind::Claude, "permission_request" | "PermissionRequest") => {
            // P0-05 & PR #5 P1: NEVER suppress Claude PermissionRequest based on session permission_mode;
            // when Claude fires PermissionRequest it indicates a real pending dialog (even in `auto` fallback).
            let tid = explicit_turn_id?;
            let tool_use_id = non_empty_str(&payload, &["tool_use_id", "toolUseId"])?;
            (
                tid,
                WatchEventKind::ApprovalRequired(ApprovalKind::Permission),
                format!("claude_perm:{tool_use_id}"),
                ApprovalSource::PrimaryHook,
            )
        }
        (
            ClientKind::Claude,
            "post_tool_use" | "PostToolUse" | "permission_denied" | "PermissionDenied",
        ) => {
            let iid = non_empty_str(&payload, &["tool_use_id", "toolUseId"])
                .map(|id| format!("claude_perm:{id}"));
            send_clear_waits(data_dir, client, &session_id, iid.as_deref());
            return Some(());
        }
        (ClientKind::Claude, "notification" | "Notification") => {
            let ntype = payload
                .get("notification_type")
                .and_then(Value::as_str)
                .unwrap_or("");
            let kind = classify_claude_notification(ntype)?;
            // P0-05: Require real non-empty `turn_id`. If `notif_seq` is present it MUST be a strict
            // integer `u64` (reject explicit `null` or arbitrary strings); if absent, daemon assigns monotonic seq.
            let tid = explicit_turn_id?;
            let seq_part = match payload.get("notif_seq") {
                None => "__alloc_seq__".to_owned(),
                Some(v) => v.as_u64()?.to_string(),
            };
            let iid = match kind {
                WatchEventKind::ApprovalRequired(_) => {
                    format!("claude_notif_perm:{tid}:{seq_part}")
                }
                _ => format!("claude_q:{tid}:{seq_part}"),
            };
            (tid, kind, iid, ApprovalSource::FallbackLogOrNotif)
        }
        (ClientKind::Claude, "stop" | "Stop") => {
            let active = payload
                .get("stop_hook_active")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let reason = payload
                .get("stop_reason")
                .or_else(|| payload.get("reason"))
                .and_then(Value::as_str)
                .unwrap_or("");
            let tid = explicit_turn_id?;
            let kind = match classify_claude_turn_end(active, reason) {
                StopClassification::TaskDone => WatchEventKind::TaskDone,
                StopClassification::TaskError => WatchEventKind::TaskError,
                StopClassification::SilentClear => {
                    send_clear_waits(data_dir, client, &session_id, None);
                    return Some(());
                }
                StopClassification::UnknownSchemaDrift => return None,
            };
            (
                tid.clone(),
                kind,
                format!("turn_end:{tid}"),
                ApprovalSource::PrimaryHook,
            )
        }
        _ => return None,
    };

    let watch_event = WatchEvent {
        host: "local".into(),
        host_label: "Local".into(),
        client,
        session_id,
        turn_id,
        interaction_id,
        kind,
        source,
        project_key: None,
        interactive_surface: if is_subagent_or_headless_hook(&payload) {
            Some(false)
        } else {
            None
        },
        event_ts_ms: now_ms,
    };

    let req = json!({
        "action": "report_hook_event",
        "event": watch_event,
    });
    let _ = local_ipc_request_sync(
        data_dir,
        "hook",
        &req,
        Duration::from_millis(HOOK_IPC_TIMEOUT_MS),
    );
    Some(())
}

fn codex_home_dir() -> Option<std::path::PathBuf> {
    if let Some(ch) = std::env::var_os("CODEX_HOME").filter(|v| !v.is_empty()) {
        return Some(std::path::PathBuf::from(ch));
    }
    mesh_platform::user_home_dir().map(|h| h.join(".codex"))
}

/// Reads top-level `approvals_reviewer = "..."` from `$CODEX_HOME/config.toml` (bounded <= 128 KiB).
pub fn read_codex_config_approvals_reviewer() -> Option<String> {
    let cfg_path = codex_home_dir()?.join("config.toml");
    let meta = std::fs::metadata(&cfg_path).ok()?;
    if !meta.is_file() || meta.len() > 128 * 1024 {
        return None;
    }
    let text = std::fs::read_to_string(&cfg_path).ok()?;
    for raw_line in text.lines() {
        let line = raw_line.split('#').next().unwrap_or("").trim();
        if line.starts_with('[') {
            // Stop at first TOML table header so nested keys aren't mistaken for top-level reviewer.
            break;
        }
        if let Some((k, v)) = line.split_once('=') {
            if k.trim() == "approvals_reviewer" {
                let val = v.trim().trim_matches('"').trim_matches('\'').trim();
                if !val.is_empty() {
                    return Some(val.to_owned());
                }
            }
        }
    }
    None
}

/// Returns true ONLY when Codex `PermissionRequest` hook invoking `agent-mesh` is installed
/// AND `approvals_reviewer == "user"` (otherwise Desktop log fallback should be authoritative).
pub fn codex_permission_hook_is_authoritative() -> bool {
    if !should_notify_codex_permission_request(read_codex_config_approvals_reviewer().as_deref()) {
        return false;
    }
    let Some(hooks_path) = codex_home_dir().map(|d| d.join("hooks.json")) else {
        return false;
    };
    let Ok(meta) = std::fs::metadata(&hooks_path) else {
        return false;
    };
    if !meta.is_file() || meta.len() > 512 * 1024 {
        return false;
    }
    let Ok(text) = std::fs::read_to_string(&hooks_path) else {
        return false;
    };
    let Ok(val) = serde_json::from_str::<Value>(&text) else {
        return false;
    };
    let hooks_obj = val.get("hooks").unwrap_or(&val);
    let Some(perm_val) = hooks_obj.get("PermissionRequest") else {
        return false;
    };
    let serialized = perm_val.to_string();
    serialized.contains("agent-mesh") && serialized.contains("permission_request")
}

fn json_contains_active_hook_command(val: &Value, needles: &[&str]) -> bool {
    match val {
        Value::String(s) => needles.iter().all(|n| s.contains(n)),
        Value::Array(arr) => arr
            .iter()
            .any(|v| json_contains_active_hook_command(v, needles)),
        Value::Object(map) => {
            if map.get("disabled").and_then(Value::as_bool) == Some(true)
                || map.get("enabled").and_then(Value::as_bool) == Some(false)
            {
                return false;
            }
            map.values()
                .any(|v| json_contains_active_hook_command(v, needles))
        }
        _ => false,
    }
}

fn antigravity_stop_hook_installed_in_json(val: &Value) -> bool {
    let hooks_obj = val.get("hooks").unwrap_or(val);
    // Format A: top-level `Stop` / `stop`
    if let Some(stop_val) = hooks_obj.get("Stop").or_else(|| hooks_obj.get("stop")) {
        if json_contains_active_hook_command(stop_val, &["agent-mesh"]) {
            return true;
        }
    }
    // Format B (official Antigravity `hooks.json`): named top-level hook blocks like
    // `{ "agent-mesh": { "Stop": [{ "type": "command", "command": "... agent-mesh hook antigravity stop" }] } }`
    if let Some(map) = hooks_obj.as_object() {
        for entry in map.values() {
            let Some(obj) = entry.as_object() else {
                continue;
            };
            if obj.get("enabled").and_then(Value::as_bool) == Some(false)
                || obj.get("disabled").and_then(Value::as_bool) == Some(true)
            {
                continue;
            }
            if let Some(stop_val) = obj.get("Stop").or_else(|| obj.get("stop")) {
                if json_contains_active_hook_command(stop_val, &["agent-mesh"]) {
                    return true;
                }
            }
        }
    }
    false
}

/// Checks whether Antigravity's global `~/.gemini/config/hooks.json` configures an active `agent-mesh` `Stop` hook.
pub fn antigravity_stop_hook_installed() -> bool {
    let Some(path) = mesh_platform::user_home_dir()
        .map(|h| h.join(".gemini").join("config").join("hooks.json"))
    else {
        return false;
    };
    let Ok(meta) = std::fs::metadata(&path) else {
        return false;
    };
    if !meta.is_file() || meta.len() > 512 * 1024 {
        return false;
    }
    let Ok(text) = std::fs::read_to_string(&path) else {
        return false;
    };
    let Ok(val) = serde_json::from_str::<Value>(&text) else {
        return false;
    };
    antigravity_stop_hook_installed_in_json(&val)
}

/// Checks whether Codex's `$CODEX_HOME/hooks.json` configures an active `agent-mesh` `Stop` hook.
pub fn codex_stop_hook_installed() -> bool {
    let Some(path) = codex_home_dir().map(|d| d.join("hooks.json")) else {
        return false;
    };
    let Ok(meta) = std::fs::metadata(&path) else {
        return false;
    };
    if !meta.is_file() || meta.len() > 512 * 1024 {
        return false;
    }
    let Ok(text) = std::fs::read_to_string(&path) else {
        return false;
    };
    let Ok(val) = serde_json::from_str::<Value>(&text) else {
        return false;
    };
    let hooks_obj = val.get("hooks").unwrap_or(&val);
    let Some(stop_val) = hooks_obj.get("Stop").or_else(|| hooks_obj.get("stop")) else {
        return false;
    };
    json_contains_active_hook_command(stop_val, &["agent-mesh"])
}

/// Checks whether Claude Code's `~/.claude/settings.json` parses cleanly as JSON and configures
/// active `agent-mesh hook claude` entries under `hooks` (P2: rejects commented/disabled/arbitrary text).
pub fn claude_hooks_installed() -> bool {
    let Some(path) = mesh_platform::user_home_dir()
        .map(|h| h.join(".claude").join("settings.json"))
    else {
        return false;
    };
    let Ok(meta) = std::fs::metadata(&path) else {
        return false;
    };
    if !meta.is_file() || meta.len() > 2 * 1024 * 1024 {
        return false;
    }
    let Ok(text) = std::fs::read_to_string(&path) else {
        return false;
    };
    let Ok(val) = serde_json::from_str::<Value>(&text) else {
        return false;
    };
    let Some(hooks_obj) = val.get("hooks").filter(|v| v.is_object()) else {
        return false;
    };
    json_contains_active_hook_command(hooks_obj, &["agent-mesh", "hook claude"])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hook_detects_explicit_headless_or_subagent_and_never_drops_real_claude_approvals() {
        // Explicit headless / Antigravity subagent payloads mark `interactive_surface = Some(false)`.
        assert!(is_subagent_or_headless_hook(&json!({ "headless": true })));
        assert!(is_subagent_or_headless_hook(&json!({ "is_subagent": true })));
        assert!(is_subagent_or_headless_hook(&json!({ "interactive_surface": false })));
        assert!(is_subagent_or_headless_hook(&json!({ "parentConversationId": "conv-root" })));
        // Generic `agent_id` or normal session payloads MUST NOT be misclassified as headless!
        assert!(!is_subagent_or_headless_hook(&json!({ "session_id": "main-1" })));
        assert!(!is_subagent_or_headless_hook(&json!({ "agent_id": "a-1" })));
        // PR #5 P1 regression: Claude `permission_prompt` notifications in `auto` / `bypassPermissions`
        // mode STILL classify as `ApprovalRequired` (never silently dropped based on session mode!).
        assert_eq!(
            classify_claude_notification("permission_prompt"),
            Some(WatchEventKind::ApprovalRequired(ApprovalKind::Permission))
        );
    }

    #[test]
    fn antigravity_stop_hook_detector_supports_official_namespaced_hooks_json() {
        let namespaced = json!({
            "orca-status": {
                "Stop": [{ "type": "command", "command": "/bin/sh ~/.orca/hook.sh" }]
            },
            "agent-mesh": {
                "Stop": [{ "type": "command", "command": "'/usr/local/bin/agent-mesh' hook antigravity stop", "timeout": 5 }]
            }
        });
        assert!(antigravity_stop_hook_installed_in_json(&namespaced));

        let disabled = json!({
            "agent-mesh": {
                "enabled": false,
                "Stop": [{ "type": "command", "command": "agent-mesh hook antigravity stop" }]
            }
        });
        assert!(!antigravity_stop_hook_installed_in_json(&disabled));

        let unrelated = json!({
            "orca-status": {
                "Stop": [{ "type": "command", "command": "/bin/sh ~/.orca/hook.sh" }]
            }
        });
        assert!(!antigravity_stop_hook_installed_in_json(&unrelated));
    }
}
