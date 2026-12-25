use std::io::{self, Read};
use std::path::Path;
use std::time::Duration;

use mesh_core::{
    is_opencode_version_supported, now_epoch_ms, InboxEngine, ResultFile, RuntimeStateFile,
};
use mesh_platform::{
    discover_opencode_binary, local_ipc_request_sync, process_identity_for_pid,
    query_binary_version_line, user_home_dir, write_client_plugin_file_atomic,
    write_private_atomic, IPC_TIMEOUT_CONTROL,
};
use mesh_protocol::{
    parse_canonical_uuid, validate_host_id, validate_session_id, ClientKind, MessageState,
};
use serde_json::{json, Value};

const MAX_PLUGIN_STDIN_BYTES: usize = 256 * 1024;
/// Bounded per-call IPC timeout for `inbox-claim` / `inbox-finish` so <= 3 sequential IPC calls
/// stay strictly <= 7.5s, safely below the thin JS plugins' 12s spawn timeout (P1-2).
const PLUGIN_CLAIM_IPC_TIMEOUT: Duration = Duration::from_millis(2500);

const CLAUDE_PLUGIN_JSON: &str = include_str!("../../../plugins/claude/.claude-plugin/plugin.json");
const CLAUDE_HOOKS_JSON: &str = include_str!("../../../plugins/claude/hooks/hooks.json");
const CLAUDE_REGISTER_TS: &str = include_str!("../../../plugins/claude/hooks/register.ts");
const DSH_PLUGIN_MJS: &str = include_str!("../../../plugins/dsh/agent-mesh-dsh.mjs");
const OPENCODE_PLUGIN_JS: &str = include_str!("../../../plugins/opencode/agent-mesh-opencode.js");

fn arg_value<'a>(args: &'a [String], key: &str) -> Option<&'a str> {
    let prefix = format!("--{key}=");
    args.iter()
        .find_map(|a| a.strip_prefix(&prefix))
        .or_else(|| {
            let flag = format!("--{key}");
            args.windows(2)
                .find(|w| w[0] == flag)
                .map(|w| w[1].as_str())
        })
}

fn read_stdin_json() -> Result<Value, String> {
    let mut buf = Vec::new();
    io::stdin()
        .take((MAX_PLUGIN_STDIN_BYTES + 1) as u64)
        .read_to_end(&mut buf)
        .map_err(|e| e.to_string())?;
    if buf.len() > MAX_PLUGIN_STDIN_BYTES {
        return Err("stdin payload too large".into());
    }
    serde_json::from_slice(&buf).map_err(|e| e.to_string())
}

fn escape_js_string(raw: &str) -> String {
    raw.replace('\\', "\\\\").replace('"', "\\\"")
}

fn escape_yaml_single_quoted(raw: &str) -> String {
    raw.replace('\'', "''")
}

/// Pure-synchronous (`< 10ms`, ZERO Tokio!) bridge for thin JS plugins to call the daemon's
/// `inbox_plugin` IPC channel with OS-verified `getpeereid` / Named Pipe owner auth.
/// Enforces `plugin_client` from `--client` so a plugin can never spoof another client.
pub fn run_plugin_ipc(data_dir: &Path, args: &[String]) -> i32 {
    let client_raw = arg_value(args, "client").unwrap_or("");
    let Ok(client) = ClientKind::parse(client_raw) else {
        println!(
            "{}",
            json!({ "ok": false, "code": "INVALID_CLIENT", "error": "expected --client=claude|dsh|opencode" })
        );
        return 2;
    };
    if !matches!(
        client,
        ClientKind::Claude | ClientKind::Dsh | ClientKind::OpenCode
    ) {
        println!(
            "{}",
            json!({ "ok": false, "code": "UNSUPPORTED_PLUGIN_CLIENT" })
        );
        return 2;
    }

    let mut req = match read_stdin_json() {
        Ok(v) if v.is_object() => v,
        Ok(_) => {
            println!(
                "{}",
                json!({ "ok": false, "code": "INVALID_JSON", "error": "expected JSON object on stdin" })
            );
            return 2;
        }
        Err(e) => {
            println!(
                "{}",
                json!({ "ok": false, "code": "INVALID_JSON", "error": e })
            );
            return 2;
        }
    };

    if let Some(obj) = req.as_object_mut() {
        obj.insert(
            "plugin_client".into(),
            Value::String(client.as_str().to_owned()),
        );
    }

    match local_ipc_request_sync(data_dir, "inbox_plugin", &req, IPC_TIMEOUT_CONTROL) {
        Ok(resp) => {
            println!("{resp}");
            if resp.get("ok").and_then(Value::as_bool) == Some(true) {
                0
            } else {
                1
            }
        }
        Err(e) => {
            println!(
                "{}",
                json!({ "ok": false, "code": "IPC_ERROR", "error": e.to_string() })
            );
            1
        }
    }
}

/// Pure-synchronous Step 1+2 mailbox claim helper for thin JS plugins (§5.3):
/// 1. Atomically hardlinks `<session>.active` (recording the parent JS plugin's live `ProcessIdentity`)
///    and `<msg_id>.claim`.
/// 2. Checks expiry and `runtime-state.json` pause epoch, then requests `acquire_dispatch_permit`
///    over `inbox_plugin` IPC (which also transitions SQLite `(from_host, msg_id)` `received -> dispatching`).
/// 3. Atomically writes `<msg_id>.dispatching` (`fsync`) and reports `report_dispatch_entered`.
///
/// On ANY denial/offline/pause/expiry, writes durable `.result.json` or cleans up and releases `.active`,
/// returning `ok: false` so the JS plugin NEVER invokes the host API!
pub fn run_inbox_claim(data_dir: &Path, args: &[String]) -> i32 {
    let client_raw = arg_value(args, "client").unwrap_or("");
    let session_id = arg_value(args, "session").unwrap_or("");
    let holder_pid: u32 = arg_value(args, "holder-pid")
        .and_then(|s| s.parse::<u32>().ok())
        .unwrap_or(0);

    let Ok(client) = ClientKind::parse(client_raw) else {
        println!("{}", json!({ "ok": false, "code": "INVALID_CLIENT" }));
        return 2;
    };
    if !matches!(
        client,
        ClientKind::Claude | ClientKind::Dsh | ClientKind::OpenCode
    ) || validate_session_id(session_id).is_err()
    {
        println!("{}", json!({ "ok": false, "code": "INVALID_PARAMS" }));
        return 2;
    }
    let Some(holder) = process_identity_for_pid(holder_pid) else {
        println!(
            "{}",
            json!({ "ok": false, "code": "HOLDER_PID_NOT_ALIVE" })
        );
        return 1;
    };

    let inbox_root = data_dir.join("inbox");
    if !inbox_root.is_dir() {
        // Never create `data_dir` or `inbox/` from a client CLI before daemon init (P2).
        println!("{}", json!({ "ok": false, "code": "EMPTY" }));
        return 0;
    }

    let inbox = match InboxEngine::new(inbox_root) {
        Ok(i) => i,
        Err(e) => {
            println!(
                "{}",
                json!({ "ok": false, "code": "INBOX_INIT_FAILED", "error": e.to_string() })
            );
            return 1;
        }
    };

    let now_ms = now_epoch_ms();
    let claimed = match inbox.claim_next_for_external_plugin(client, session_id, holder, now_ms) {
        Ok(Some(pair)) => pair,
        Ok(None) => {
            println!("{}", json!({ "ok": false, "code": "EMPTY" }));
            return 0;
        }
        Err(e) => {
            println!(
                "{}",
                json!({ "ok": false, "code": "CLAIM_FAILED", "error": e.to_string() })
            );
            return 1;
        }
    };
    let (claim_id, msg) = claimed;

    // Expiry check before requesting permit.
    if now_ms >= msg.expires_at_ms {
        let res = ResultFile {
            from_host: msg.from_host.clone(),
            msg_id: msg.msg_id.clone(),
            permit_id: None,
            claim_id: claim_id.clone(),
            state: MessageState::Expired,
            reason: Some("expired_before_dispatch".into()),
            turn_id: None,
            finished_at_ms: now_ms,
        };
        let _ = inbox.write_external_result_only(client, session_id, &res);
        let ipc_ok = local_ipc_request_sync(
            data_dir,
            "inbox_plugin",
            &json!({
                "action": "report_dispatch_result",
                "plugin_client": client.as_str(),
                "session_id": session_id,
                "permit_id": "none",
                "from_host": msg.from_host,
                "msg_id": msg.msg_id,
                "state": "expired",
                "reason": "expired_before_dispatch",
            }),
            PLUGIN_CLAIM_IPC_TIMEOUT,
        )
        .ok()
        .and_then(|v| v.get("ok").and_then(Value::as_bool))
        == Some(true);
        let _ = inbox.cleanup_external_after_result(client, session_id, &msg.msg_id, &claim_id);
        if ipc_ok {
            let _ = inbox.remove_external_result_after_sync(client, session_id, &msg.msg_id);
        }
        println!("{}", json!({ "ok": false, "code": "EXPIRED" }));
        return 0;
    }

    // Fail-Closed check against `runtime-state.json` pause epoch (§5.3 & §6.3).
    let rt_path = data_dir.join("runtime-state.json");
    let rt_state: Option<RuntimeStateFile> = std::fs::read_to_string(&rt_path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok());
    let Some(rt) = rt_state else {
        let res = ResultFile {
            from_host: msg.from_host.clone(),
            msg_id: msg.msg_id.clone(),
            permit_id: None,
            claim_id: claim_id.clone(),
            state: MessageState::Refused,
            reason: Some("runtime_state_missing".into()),
            turn_id: None,
            finished_at_ms: now_ms,
        };
        let _ = inbox.write_external_result_only(client, session_id, &res);
        let ipc_ok = local_ipc_request_sync(
            data_dir,
            "inbox_plugin",
            &json!({
                "action": "report_dispatch_result",
                "plugin_client": client.as_str(),
                "session_id": session_id,
                "permit_id": "none",
                "from_host": msg.from_host,
                "msg_id": msg.msg_id,
                "state": "refused",
                "reason": "runtime_state_missing",
            }),
            PLUGIN_CLAIM_IPC_TIMEOUT,
        )
        .ok()
        .and_then(|v| v.get("ok").and_then(Value::as_bool))
        == Some(true);
        let _ = inbox.cleanup_external_after_result(client, session_id, &msg.msg_id, &claim_id);
        if ipc_ok {
            let _ = inbox.remove_external_result_after_sync(client, session_id, &msg.msg_id);
        }
        println!("{}", json!({ "ok": false, "code": "RUNTIME_STATE_MISSING" }));
        return 0;
    };
    if rt.paused {
        let res = ResultFile {
            from_host: msg.from_host.clone(),
            msg_id: msg.msg_id.clone(),
            permit_id: None,
            claim_id: claim_id.clone(),
            state: MessageState::Refused,
            reason: Some("paused".into()),
            turn_id: None,
            finished_at_ms: now_ms,
        };
        let _ = inbox.write_external_result_only(client, session_id, &res);
        let ipc_ok = local_ipc_request_sync(
            data_dir,
            "inbox_plugin",
            &json!({
                "action": "report_dispatch_result",
                "plugin_client": client.as_str(),
                "session_id": session_id,
                "permit_id": "none",
                "from_host": msg.from_host,
                "msg_id": msg.msg_id,
                "state": "refused",
                "reason": "paused",
            }),
            PLUGIN_CLAIM_IPC_TIMEOUT,
        )
        .ok()
        .and_then(|v| v.get("ok").and_then(Value::as_bool))
        == Some(true);
        let _ = inbox.cleanup_external_after_result(client, session_id, &msg.msg_id, &claim_id);
        if ipc_ok {
            let _ = inbox.remove_external_result_after_sync(client, session_id, &msg.msg_id);
        }
        println!("{}", json!({ "ok": false, "code": "PAUSED" }));
        return 0;
    }

    // Acquire PauseGate permit AND transition SQLite `(from_host, msg_id)` `received -> dispatching`
    // with strict `to_address` ownership check (P1-1).
    let permit_req = json!({
        "action": "acquire_dispatch_permit",
        "plugin_client": client.as_str(),
        "session_id": session_id,
        "from_host": msg.from_host,
        "msg_id": msg.msg_id,
        "pause_epoch": rt.pause_epoch,
    });
    let permit_resp = match local_ipc_request_sync(
        data_dir,
        "inbox_plugin",
        &permit_req,
        PLUGIN_CLAIM_IPC_TIMEOUT,
    ) {
        Ok(v) => v,
        Err(e) => {
            let res = ResultFile {
                from_host: msg.from_host.clone(),
                msg_id: msg.msg_id.clone(),
                permit_id: None,
                claim_id: claim_id.clone(),
                state: MessageState::Refused,
                reason: Some("daemon_unreachable".into()),
                turn_id: None,
                finished_at_ms: now_ms,
            };
            let _ = inbox.write_external_result_only(client, session_id, &res);
            let _ = inbox.cleanup_external_after_result(client, session_id, &msg.msg_id, &claim_id);
            println!(
                "{}",
                json!({ "ok": false, "code": "DAEMON_UNREACHABLE", "error": e.to_string() })
            );
            return 1;
        }
    };

    if permit_resp.get("ok").and_then(Value::as_bool) != Some(true) {
        let code = permit_resp
            .get("code")
            .and_then(Value::as_str)
            .unwrap_or("PERMIT_DENIED");
        if code == "NOT_DISPATCHABLE" {
            let _ =
                inbox.abort_external_pre_dispatch(client, session_id, &msg.msg_id, &claim_id, true);
        } else {
            let reason = format!("permit_denied:{code}");
            let res = ResultFile {
                from_host: msg.from_host.clone(),
                msg_id: msg.msg_id.clone(),
                permit_id: None,
                claim_id: claim_id.clone(),
                state: MessageState::Refused,
                reason: Some(reason.clone()),
                turn_id: None,
                finished_at_ms: now_ms,
            };
            let _ = inbox.write_external_result_only(client, session_id, &res);
            let ipc_ok = local_ipc_request_sync(
                data_dir,
                "inbox_plugin",
                &json!({
                    "action": "report_dispatch_result",
                    "plugin_client": client.as_str(),
                    "session_id": session_id,
                    "permit_id": "none",
                    "from_host": msg.from_host,
                    "msg_id": msg.msg_id,
                    "state": "refused",
                    "reason": reason,
                }),
                PLUGIN_CLAIM_IPC_TIMEOUT,
            )
            .ok()
            .and_then(|v| v.get("ok").and_then(Value::as_bool))
            == Some(true);
            let _ = inbox.cleanup_external_after_result(client, session_id, &msg.msg_id, &claim_id);
            if ipc_ok {
                let _ = inbox.remove_external_result_after_sync(client, session_id, &msg.msg_id);
            }
        }
        println!("{}", json!({ "ok": false, "code": code }));
        return 0;
    }

    let Some(permit_id) = permit_resp
        .pointer("/permit/permit_id")
        .and_then(Value::as_str)
        .map(str::to_owned)
    else {
        let _ =
            inbox.abort_external_pre_dispatch(client, session_id, &msg.msg_id, &claim_id, false);
        println!("{}", json!({ "ok": false, "code": "INVALID_PERMIT" }));
        return 1;
    };

    // Write durable `<msg_id>.dispatching` BEFORE marking `InHost` and returning payload to JS host!
    if let Err(e) = inbox.write_external_dispatching(
        client,
        session_id,
        &claim_id,
        &msg.from_host,
        &msg.msg_id,
        &permit_id,
        now_ms,
    ) {
        let _ = local_ipc_request_sync(
            data_dir,
            "inbox_plugin",
            &json!({
                "action": "report_dispatch_result",
                "plugin_client": client.as_str(),
                "session_id": session_id,
                "permit_id": permit_id,
                "from_host": msg.from_host,
                "msg_id": msg.msg_id,
                "state": "refused",
                "reason": "dispatching_write_failed",
            }),
            PLUGIN_CLAIM_IPC_TIMEOUT,
        );
        let _ = inbox.abort_external_pre_dispatch(client, session_id, &msg.msg_id, &claim_id, true);
        println!(
            "{}",
            json!({ "ok": false, "code": "DISPATCHING_WRITE_FAILED", "error": e.to_string() })
        );
        return 1;
    }

    let _ = local_ipc_request_sync(
        data_dir,
        "inbox_plugin",
        &json!({
            "action": "report_dispatch_entered",
            "plugin_client": client.as_str(),
            "permit_id": permit_id,
        }),
        PLUGIN_CLAIM_IPC_TIMEOUT,
    );

    println!(
        "{}",
        json!({
            "ok": true,
            "claim_id": claim_id,
            "permit_id": permit_id,
            "from_host": msg.from_host,
            "msg_id": msg.msg_id,
            "framed_prompt": msg.framed_prompt,
            "delivery": msg.delivery,
        })
    );
    0
}

/// Pure-synchronous Step 4 release helper for thin JS plugins (§5.3 exact order):
/// 1. Atomically write durable `<msg_id>.result.json` (`fsync`).
/// 2. Report `report_dispatch_result` over `inbox_plugin` IPC (reconciles SQLite & releases permit).
/// 3. Delete `<msg_id>.json`/`.dispatching` and unlink `<session>.active` ONLY if `claim_id` matches!
pub fn run_inbox_finish(data_dir: &Path, args: &[String]) -> i32 {
    let client_raw = arg_value(args, "client").unwrap_or("");
    let session_id = arg_value(args, "session").unwrap_or("");

    let Ok(client) = ClientKind::parse(client_raw) else {
        println!("{}", json!({ "ok": false, "code": "INVALID_CLIENT" }));
        return 2;
    };
    if !matches!(
        client,
        ClientKind::Claude | ClientKind::Dsh | ClientKind::OpenCode
    ) || validate_session_id(session_id).is_err()
    {
        println!("{}", json!({ "ok": false, "code": "INVALID_PARAMS" }));
        return 2;
    }

    let payload = match read_stdin_json() {
        Ok(v) => v,
        Err(e) => {
            println!("{}", json!({ "ok": false, "code": "INVALID_JSON", "error": e }));
            return 2;
        }
    };

    let (Some(claim_id), Some(permit_id), Some(from_host), Some(msg_id), Some(state_s)) = (
        payload.get("claim_id").and_then(Value::as_str),
        payload.get("permit_id").and_then(Value::as_str),
        payload.get("from_host").and_then(Value::as_str),
        payload.get("msg_id").and_then(Value::as_str),
        payload.get("state").and_then(Value::as_str),
    ) else {
        println!("{}", json!({ "ok": false, "code": "INVALID_PARAMS" }));
        return 2;
    };
    let Ok(state) = MessageState::parse(state_s) else {
        println!("{}", json!({ "ok": false, "code": "INVALID_STATE" }));
        return 2;
    };
    if parse_canonical_uuid(msg_id).is_err() || validate_host_id(from_host).is_err() {
        println!("{}", json!({ "ok": false, "code": "INVALID_PARAMS" }));
        return 2;
    }
    let reason = payload
        .get("reason")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let turn_id = payload
        .get("turn_id")
        .and_then(Value::as_str)
        .map(str::to_owned);

    let inbox_root = data_dir.join("inbox");
    if !inbox_root.is_dir() {
        println!("{}", json!({ "ok": false, "code": "INBOX_NOT_INITIALIZED" }));
        return 1;
    }

    let inbox = match InboxEngine::new(inbox_root) {
        Ok(i) => i,
        Err(e) => {
            println!(
                "{}",
                json!({ "ok": false, "code": "INBOX_INIT_FAILED", "error": e.to_string() })
            );
            return 1;
        }
    };

    let now_ms = now_epoch_ms();
    let res = ResultFile {
        from_host: from_host.to_owned(),
        msg_id: msg_id.to_owned(),
        permit_id: Some(permit_id.to_owned()),
        claim_id: claim_id.to_owned(),
        state,
        reason: reason.clone(),
        turn_id: turn_id.clone(),
        finished_at_ms: now_ms,
    };

    // Step 4a: Durable `.result.json` FIRST!
    if let Err(e) = inbox.write_external_result_only(client, session_id, &res) {
        println!(
            "{}",
            json!({ "ok": false, "code": "RESULT_WRITE_FAILED", "error": e.to_string() })
        );
        return 1;
    }

    // Step 4b: IPC `report_dispatch_result` -> SQLite monotonic reconcile + Permit release + Notify!
    let ipc_resp = local_ipc_request_sync(
        data_dir,
        "inbox_plugin",
        &json!({
            "action": "report_dispatch_result",
            "plugin_client": client.as_str(),
            "session_id": session_id,
            "permit_id": permit_id,
            "from_host": from_host,
            "msg_id": msg_id,
            "state": state.as_str(),
            "reason": reason,
            "turn_id": turn_id,
        }),
        PLUGIN_CLAIM_IPC_TIMEOUT,
    );

    // Step 4c: Remove payload/dispatching/claim & unlink `.active` ONLY when `claim_id` still matches!
    let released_active = inbox
        .cleanup_external_after_result(client, session_id, msg_id, claim_id)
        .unwrap_or(false);

    match ipc_resp {
        Ok(v) => {
            let ok = v.get("ok").and_then(Value::as_bool) == Some(true);
            if ok {
                let _ = inbox.remove_external_result_after_sync(client, session_id, msg_id);
            }
            println!(
                "{}",
                json!({
                    "ok": ok,
                    "released_active": released_active,
                    "daemon": v,
                })
            );
            0
        }
        Err(e) => {
            // `.result.json` stays durable on disk so daemon Phase A recovery will sync it!
            println!(
                "{}",
                json!({
                    "ok": true,
                    "result_durable": true,
                    "released_active": released_active,
                    "daemon_warning": e.to_string(),
                })
            );
            0
        }
    }
}

/// Installs or dry-run previews thin plugins for Antigravity, Claude Code, `dsh`, and OpenCode >= 2.1.
/// Strictly dry-run by default; NEVER modifies existing AgentWatch or Agent HUD configs destructively.
pub fn run_install_plugins(data_dir: &Path, args: &[String]) -> i32 {
    let write_flag = args.iter().any(|a| a == "--write");
    let force_flag = args.iter().any(|a| a == "--force");
    let target_client = arg_value(args, "client").unwrap_or("antigravity");

    let exe = std::env::current_exe()
        .ok()
        .and_then(|p| p.to_str().map(str::to_owned))
        .unwrap_or_else(|| "agent-mesh".into());
    let escaped_exe = escape_js_string(&exe);
    let escaped_data_dir = escape_js_string(&data_dir.display().to_string());

    let Some(home) = user_home_dir() else {
        eprintln!("Cannot determine home directory");
        return 1;
    };

    let want = |name: &str| target_client == "all" || target_client == name;
    if !matches!(
        target_client,
        "antigravity" | "claude" | "dsh" | "opencode" | "all"
    ) {
        eprintln!(
            "Invalid --client={target_client}; expected antigravity|claude|dsh|opencode|all"
        );
        return 2;
    }

    let mut exit_code = 0;

    // 1. Antigravity Sidecar (`~/.gemini/config/sidecars/agent-mesh/sidecar.json`)
    if want("antigravity") {
        let manifest = json!({
            "display_name": "AgentMesh",
            "description": "AgentMesh local Antigravity sidecar bridge (reverse IPC, zero approval takeover)",
            "command": exe,
            "args": ["agy-sidecar"],
            "restart_policy": "always"
        });
        let pretty = serde_json::to_string_pretty(&manifest).unwrap_or_else(|_| "{}".into());
        let target = home
            .join(".gemini")
            .join("config")
            .join("sidecars")
            .join("agent-mesh")
            .join("sidecar.json");
        if !write_flag {
            println!("# [antigravity] Dry-run preview (pass --write to write manifest):");
            println!("# Target: {}", target.display());
            println!("# Note: Antigravity global sidecars start DISABLED; enable 'AgentMesh' in Antigravity App -> Automations.");
            println!("{pretty}");
        } else {
            match write_client_plugin_file_atomic(&target, pretty.as_bytes()) {
                Ok(()) => {
                    println!("Installed Antigravity sidecar manifest: {}", target.display());
                    println!("Next step: open Antigravity App -> Automations and enable 'AgentMesh'.");
                }
                Err(e) => {
                    eprintln!("Failed writing Antigravity sidecar manifest: {e}");
                    exit_code = 1;
                }
            }
        }
    }

    // 2. Claude Code thin plugin (`~/.claude/plugins/agent-mesh/` + non-destructive hooks snippet)
    if want("claude") {
        let base = home.join(".claude").join("plugins").join("agent-mesh");
        let plugin_json_path = base.join(".claude-plugin").join("plugin.json");
        let hooks_json_path = base.join("hooks").join("hooks.json");
        let register_ts_path = base.join("hooks").join("register.ts");
        let register_rendered = CLAUDE_REGISTER_TS
            .replace("__AGENT_MESH_DATA_DIR__", &escaped_data_dir)
            .replace("__AGENT_MESH_BIN__", &escaped_exe);

        if !write_flag {
            println!("\n# [claude] Dry-run preview (pass --client=claude --write to install):");
            println!("# Files:");
            println!("#   {}", plugin_json_path.display());
            println!("#   {}", hooks_json_path.display());
            println!("#   {}", register_ts_path.display());
            println!("# Optional ~/.claude/settings.json non-takeover hook JSON commands:");
            for (label, ev) in [
                ("PermissionRequest", "permission_request"),
                ("PostToolUse      ", "post_tool_use"),
                ("PermissionDenied ", "permission_denied"),
                ("Notification     ", "notification"),
                ("Stop             ", "stop"),
            ] {
                let cmd_json = serde_json::to_string(&format!("\"{exe}\" hook claude {ev}"))
                    .unwrap_or_default();
                println!("#   {label} -> {cmd_json}");
            }
        } else {
            let res =
                write_client_plugin_file_atomic(&plugin_json_path, CLAUDE_PLUGIN_JSON.as_bytes())
                    .and_then(|_| {
                        write_client_plugin_file_atomic(
                            &hooks_json_path,
                            CLAUDE_HOOKS_JSON.as_bytes(),
                        )
                    })
                    .and_then(|_| {
                        write_client_plugin_file_atomic(
                            &register_ts_path,
                            register_rendered.as_bytes(),
                        )
                    });
            match res {
                Ok(()) => {
                    println!("Installed Claude Code plugin files under: {}", base.display());
                    println!("Note: ~/.claude/settings.json was NOT mutated automatically (keep AgentWatch intact while testing in shadow_mode).");
                }
                Err(e) => {
                    eprintln!("Failed writing Claude Code plugin: {e}");
                    exit_code = 1;
                }
            }
        }
    }

    // 3. DeepSeek Harness (`dsh`) Cordis thin plugin (`~/.agent-mesh/plugins/dsh/agent-mesh-dsh.mjs`)
    if want("dsh") {
        let target = data_dir
            .join("plugins")
            .join("dsh")
            .join("agent-mesh-dsh.mjs");
        let rendered = DSH_PLUGIN_MJS.replace("__AGENT_MESH_BIN__", &escaped_exe);
        let target_yaml = escape_yaml_single_quoted(&target.display().to_string());
        let exe_yaml = escape_yaml_single_quoted(&exe);
        let data_yaml = escape_yaml_single_quoted(&data_dir.display().to_string());
        let patch_snippet = [
            "# Add to ~/.dsh/cordis.patch.yml (non-destructive; keeps existing plugins intact):".to_owned(),
            "- insert:".to_owned(),
            "  - id: agent-mesh-plugin".to_owned(),
            format!("    name: '{target_yaml}'"),
            "    config:".to_owned(),
            format!("      binary: '{exe_yaml}'"),
            format!("      dataDir: '{data_yaml}'"),
            "  - id: agent-mesh-mcp".to_owned(),
            "    name: '@deepseek-ai/dsh-mcp-client'".to_owned(),
            "    config:".to_owned(),
            "      serverName: agent-mesh".to_owned(),
            "      transport: stdio".to_owned(),
            format!("      command: '{exe_yaml}'"),
            "      args: ['mcp', '--client=dsh']".to_owned(),
        ]
        .join("\n");
        if !write_flag {
            println!("\n# [dsh] Dry-run preview (pass --client=dsh --write to install):");
            println!("# Target: {}", target.display());
            println!("{patch_snippet}");
        } else {
            match write_private_atomic(&target, rendered.as_bytes()) {
                Ok(()) => {
                    println!("Installed dsh Cordis plugin: {}", target.display());
                    println!("{patch_snippet}");
                }
                Err(e) => {
                    eprintln!("Failed writing dsh plugin: {e}");
                    exit_code = 1;
                }
            }
        }
    }

    // 4. OpenCode >= 2.1 thin plugin (`~/.config/opencode/plugin/agent-mesh.js`)
    if want("opencode") {
        let detected = discover_opencode_binary().and_then(|b| query_binary_version_line(&b));
        let version_ok = detected
            .as_deref()
            .is_some_and(is_opencode_version_supported);
        let target = home
            .join(".config")
            .join("opencode")
            .join("plugin")
            .join("agent-mesh.js");
        let rendered = OPENCODE_PLUGIN_JS.replace("__AGENT_MESH_BIN__", &escaped_exe);

        if !write_flag {
            println!("\n# [opencode] Dry-run preview (pass --client=opencode --write to install):");
            println!("# Target: {}", target.display());
            println!(
                "# Detected OpenCode version: {} ({})",
                detected.as_deref().unwrap_or("not_found"),
                if version_ok {
                    "OK >= 2.1"
                } else {
                    "VersionMismatch: requires OpenCode >= 2.1 (@opencode/cli)"
                }
            );
        } else if !version_ok && !force_flag {
            eprintln!(
                "Refusing to install OpenCode plugin: detected '{}' (< 2.1). Upgrade to OpenCode >= 2.1 (@opencode/cli) or pass --force.",
                detected.as_deref().unwrap_or("not_found")
            );
            exit_code = 1;
        } else {
            match write_client_plugin_file_atomic(&target, rendered.as_bytes()) {
                Ok(()) => {
                    println!("Installed OpenCode >= 2.1 plugin: {}", target.display());
                }
                Err(e) => {
                    eprintln!("Failed writing OpenCode plugin: {e}");
                    exit_code = 1;
                }
            }
        }
    }

    exit_code
}
