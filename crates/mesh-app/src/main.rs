mod hook;
mod mirror;
mod plugin_cli;
mod projects;
mod sidecar;
mod tray_loop;
#[allow(dead_code)]
mod tray_model;

use std::collections::BTreeMap;
use std::io::{self, BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use mesh_core::{
    extract_caller_context, handle_stateless_jsonrpc, is_opencode_heartbeat_supported,
    is_opencode_version_supported, jsonrpc_error, jsonrpc_tool_ok, now_epoch_ms,
    AntigravityAdapter, AntigravityAdapterConfig, CodexAdapter, CodexAdapterConfig, InboxEngine,
    IpcRole, MailboxPluginAdapter, MailboxPluginAdapterConfig, MeshRouter, PauseGate,
    PeerHttpServer,
};
use mesh_platform::{
    copy_text_to_clipboard, current_parent_pid, current_process_identity,
    default_antigravity_db_paths, default_codex_state_db_path, discover_claude_binary,
    discover_codex_binary, discover_codex_desktop_log_dirs, discover_dsh_binary,
    discover_opencode_binary, ensure_private_dir, load_verified_config, local_ipc_request_sync,
    open_path_in_file_manager, query_binary_version_line, tailscale::query_and_verify_tailscale,
    InstanceLock, IpcHandler, LocalIpcServer, IPC_TIMEOUT_CONTROL, IPC_TIMEOUT_DELIVERY,
    IPC_TIMEOUT_LONG_POLL_REPLIES,
};
use mesh_protocol::{
    sha256_hex, CallerContext, CapabilityStatus, ClientKind, EvidenceKind, MeshConfig, ReasonCode,
    TailscaleLinkKind,
};
use mesh_store::{read_antigravity_summaries_ro, MeshStore};
use mesh_watch::{
    AntigravityRawRow, AntigravitySummaryTracker, ApprovalSource, BarkNotifier,
    CodexDesktopLogTailer, Notifier, NotifyStatus,
};
use serde_json::{json, Value};
use tokio::sync::{mpsc, watch};

use crate::tray_model::{ClientWatchHealth, TrayAction, TraySnapshot};

fn default_data_dir() -> PathBuf {
    if let Some(env_dir) = std::env::var_os("AGENT_MESH_DATA_DIR") {
        if !env_dir.is_empty() {
            return PathBuf::from(env_dir);
        }
    }
    let home = std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));
    home.join(".agent-mesh")
}

fn parse_data_dir_and_args() -> (PathBuf, Vec<String>) {
    let raw: Vec<String> = std::env::args().skip(1).collect();
    let mut data_dir = default_data_dir();
    let mut rest = Vec::new();
    let mut i = 0;
    while i < raw.len() {
        if raw[i] == "--data-dir" && i + 1 < raw.len() {
            data_dir = PathBuf::from(&raw[i + 1]);
            i += 2;
        } else if let Some(val) = raw[i].strip_prefix("--data-dir=") {
            data_dir = PathBuf::from(val);
            i += 1;
        } else {
            rest.push(raw[i].clone());
            i += 1;
        }
    }
    (data_dir, rest)
}

fn main() {
    let (data_dir, args) = parse_data_dir_and_args();
    let cmd = args.first().map(String::as_str).unwrap_or("run");

    // FAST PATH: `hook` MUST execute purely synchronously BEFORE creating any Tokio runtime!
    if cmd == "hook" {
        let client = args.get(1).map(String::as_str).unwrap_or("");
        let event = args.get(2).map(String::as_str).unwrap_or("");
        hook::run_hook_sync(&data_dir, client, event);
    }

    // Pure-synchronous thin-plugin CLI bridges (zero Tokio startup latency).
    if cmd == "plugin-ipc" {
        std::process::exit(plugin_cli::run_plugin_ipc(&data_dir, &args[1..]));
    }
    if cmd == "inbox-claim" {
        std::process::exit(plugin_cli::run_inbox_claim(&data_dir, &args[1..]));
    }
    if cmd == "inbox-finish" {
        std::process::exit(plugin_cli::run_inbox_finish(&data_dir, &args[1..]));
    }

    let exit_code = match cmd {
        "run" => projects::start(&data_dir, args.get(1..).unwrap_or_default(), false),
        "projects" => projects::start(&data_dir, &args[1..], true),
        "project-station" => projects::station(&data_dir, &args[1..]),
        "project-handoff" => projects::handoff(&data_dir, &args[1..]),
        "project-status" => projects::status(&data_dir, &args[1..]),
        "project-mirror" => mirror::run(&data_dir, &args[1..]),
        "mirror-status" => mirror::status(&data_dir, &args[1..]),
        "daemon" if args.iter().any(|v| v.starts_with("--project") || v.starts_with("--review-commit")) => 2,
        "daemon" => run_service(&data_dir, false, None),
        "mcp" | "--mcp" => run_mcp_bridge(&data_dir, &args[1..]),
        "agy-sidecar" => sidecar::run_agy_sidecar(&data_dir),
        "pause" => run_admin_ipc(&data_dir, json!({ "action": "pause" })),
        "resume" => run_admin_ipc(&data_dir, json!({ "action": "resume" })),
        "away" => {
            let on = args.get(1).map(String::as_str) == Some("on");
            run_admin_ipc(&data_dir, json!({ "action": "away", "enabled": on }))
        }
        "status" => run_admin_ipc(&data_dir, json!({ "action": "status" })),
        "reload" => run_admin_ipc(&data_dir, json!({ "action": "reload" })),
        "test-push" => run_test_push(&data_dir),
        "doctor" => run_doctor(&data_dir),
        "install-plugins" => plugin_cli::run_install_plugins(&data_dir, &args[1..]),
        "inbox" => {
            if args.get(1).map(String::as_str) == Some("reset") && args.len() >= 4 {
                run_admin_ipc(
                    &data_dir,
                    json!({
                        "action": "inbox_reset",
                        "client": args[2],
                        "session_id": args[3],
                    }),
                )
            } else {
                eprintln!("Usage: agent-mesh inbox reset <client> <session_id>");
                2
            }
        }
        "help" | "--help" | "-h" => {
            print_usage();
            0
        }
        other => {
            eprintln!("Unknown command: {other}");
            print_usage();
            2
        }
    };
    std::process::exit(exit_code);
}

fn print_usage() {
    println!(
        "agent-mesh {}\n\
         Usage:\n  \
           agent-mesh run                           Start tray + background daemon (default)\n  \
           agent-mesh run --project ID              Add one local project to the native tray\n  \
           agent-mesh projects --project ID         Projects-only tray for an isolated profile\n  \
             [--review-commit SHA]                  Offer an index for manual review (both modes)\n  \
           agent-mesh project-station ID [--check-codex] Print a new site pin, optional empty-session check\n  \
           agent-mesh project-station ID --check-codex-worker  V4 partner subscription and empty worker, no turn\n  \
           agent-mesh project-handoff --project ID  Paired management tray [--review-commit SHA]\n  \
           agent-mesh project-status ID             Local metadata [--export | --receipt PROJECT OP]\n  \
           agent-mesh project-status ID --view-template PEER EPOCH  Print a private pairing template\n  \
           agent-mesh project-mirror --init NEW_DIR Create an empty private profile\n  \
           agent-mesh project-mirror [--once]       Read-only project tray or one sync cycle\n  \
           agent-mesh mirror-status                 View cached status [--page DIGEST OFFSET]\n  \
           agent-mesh daemon                        Start headless daemon\n  \
           agent-mesh mcp --client=<name>           Run stdio MCP JSON-RPC 2.0 bridge\n  \
           agent-mesh hook <client> <event>         Sync <=800ms hook forwarder (always exit 0)\n  \
           agent-mesh agy-sidecar                   Run Antigravity App global sidecar worker\n  \
           agent-mesh pause | resume | status       Control local daemon\n  \
           agent-mesh reload                        Atomically hot-reload verified config.json\n  \
           agent-mesh away on | off                 Toggle Away quiet mode\n  \
           agent-mesh test-push                     Send a sanitized Bark test notification\n  \
           agent-mesh inbox reset <client> <sess>   Manual recovery escape hatch for stalled inbox\n  \
           agent-mesh plugin-ipc --client=<name>    Sync IPC bridge for Claude/dsh/OpenCode plugins\n  \
           agent-mesh inbox-claim --client=...      Sync FIFO claim + PauseGate permit for plugins\n  \
           agent-mesh inbox-finish --client=...     Sync durable result + active release for plugins\n  \
           agent-mesh install-plugins [--client=all] [--write]  Preview or install client plugins\n  \
           agent-mesh doctor                        Verify config, adapters, and Tailscale status",
        env!("CARGO_PKG_VERSION")
    );
}

fn run_admin_ipc(data_dir: &Path, req: Value) -> i32 {
    match local_ipc_request_sync(data_dir, "admin", &req, IPC_TIMEOUT_CONTROL) {
        Ok(resp) => {
            println!(
                "{}",
                serde_json::to_string_pretty(&resp).unwrap_or_else(|_| "{}".into())
            );
            if resp.get("ok").and_then(Value::as_bool) == Some(true) {
                0
            } else {
                1
            }
        }
        Err(e) => {
            eprintln!("admin IPC failed: {e}");
            1
        }
    }
}

fn send_bark_test_push_blocking(cfg: &MeshConfig) -> Result<(), String> {
    let notifier = BarkNotifier::new(&cfg.watch.notifier.bark_server, &cfg.watch.notifier.bark_key)
        .map_err(|e| e.to_string())?;
    let notif = BarkNotifier::build_test_notification(
        &cfg.host,
        &cfg.host_label,
        &cfg.watch.notifier.group,
        &cfg.watch.notifier.level,
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| "runtime_init_failed".to_owned())?;
    rt.block_on(async move { notifier.send(&notif).await })
        .map_err(|e| e.to_string())
}

fn run_test_push(data_dir: &Path) -> i32 {
    let cfg = match load_verified_config(&data_dir.join("config.json")) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("config.json verification failed: {e}");
            return 1;
        }
    };
    match send_bark_test_push_blocking(&cfg) {
        Ok(()) => {
            println!("Bark test push: OK (sanitized payload delivered)");
            0
        }
        Err(e) => {
            // WatchError is guaranteed redacted (never prints bark_key or full URL).
            eprintln!("Bark test push: FAILED ({e})");
            1
        }
    }
}

fn run_doctor(data_dir: &Path) -> i32 {
    let config_path = data_dir.join("config.json");
    let cfg = match load_verified_config(&config_path) {
        Ok(c) => {
            println!("config.json: OK (host={}, port={})", c.host, c.port);
            c
        }
        Err(e) => {
            eprintln!("config.json: FAILED ({e})");
            if matches!(e, mesh_platform::PlatformError::InsecurePermissions(_)) {
                eprintln!(
                    "  hint: tighten private permissions (Unix: chmod 700 {} && chmod 600 {}; Windows: owner-only DACL via icacls).",
                    data_dir.display(),
                    config_path.display()
                );
            }
            return 1;
        }
    };

    let inbox_dir = data_dir.join("inbox");
    match mesh_core::validate_local_inbox_root(&inbox_dir) {
        Ok(()) => println!("inbox root: OK"),
        Err(e) => {
            eprintln!("inbox root: FAILED ({e})");
            return 1;
        }
    }

    let (agy_app_db, agy_cli_db) = default_antigravity_db_paths();
    let ls_bin = mesh_core::resolve_language_server_binary(None, None);
    println!(
        "antigravity: language_server={} app_db={} cli_db={}",
        if ls_bin.is_some() { "found" } else { "missing" },
        if agy_app_db.as_deref().is_some_and(Path::is_file) {
            "found"
        } else {
            "missing"
        },
        if agy_cli_db.as_deref().is_some_and(Path::is_file) {
            "found"
        } else {
            "missing"
        }
    );

    let codex_bin = discover_codex_binary();
    let codex_db = default_codex_state_db_path();
    let codex_log_dirs = discover_codex_desktop_log_dirs();
    println!(
        "codex: binary={} state_db={} log_dirs={}",
        if codex_bin.is_some() { "found" } else { "missing" },
        if codex_db.as_deref().is_some_and(Path::is_file) {
            "found"
        } else {
            "missing"
        },
        codex_log_dirs.iter().filter(|d| d.is_dir()).count()
    );

    let claude_bin = discover_claude_binary();
    let claude_ver = claude_bin
        .as_deref()
        .and_then(query_binary_version_line)
        .unwrap_or_else(|| "none".into());
    println!(
        "claude: binary={} version={} hooks={}",
        if claude_bin.is_some() { "found" } else { "missing" },
        claude_ver,
        if hook::claude_hooks_installed() {
            "installed"
        } else {
            "not_installed"
        }
    );

    let dsh_bin = discover_dsh_binary();
    println!(
        "dsh: binary={}",
        if dsh_bin.is_some() { "found" } else { "missing" }
    );

    let oc_bin = discover_opencode_binary();
    let oc_ver = oc_bin.as_deref().and_then(query_binary_version_line);
    let oc_gate = match oc_ver.as_deref() {
        Some(v) if is_opencode_version_supported(v) => "supported(>=2.1)",
        Some(_) => "version_mismatch(<2.1)",
        None => "missing",
    };
    println!(
        "opencode: binary={} version={} status={}",
        if oc_bin.is_some() { "found" } else { "missing" },
        oc_ver.as_deref().unwrap_or("none"),
        oc_gate
    );

    match query_and_verify_tailscale(&cfg) {
        Ok(snap) => {
            println!(
                "tailscale: OK (self_ip={}, verified_peers={})",
                snap.self_ip,
                snap.peers.len()
            );
            for (name, p) in &snap.peers {
                println!("  peer {name}: online={} link={:?}", p.online, p.link);
            }
            0
        }
        Err(e) => {
            eprintln!("tailscale: DEGRADED ({e})");
            1
        }
    }
}

fn resolve_mcp_host(
    data_dir: &Path,
    cached_mtime: &mut Option<std::time::SystemTime>,
    cached_host: &mut Option<String>,
) -> String {
    let config_path = data_dir.join("config.json");
    let mtime = std::fs::metadata(&config_path)
        .ok()
        .and_then(|m| m.modified().ok());
    if cached_host.is_none() || mtime != *cached_mtime {
        if let Ok(cfg) = load_verified_config(&config_path) {
            *cached_mtime = mtime;
            *cached_host = Some(cfg.host.clone());
            return cfg.host;
        }
    }
    if let Some(ref host) = *cached_host {
        return host.clone();
    }
    if let Ok(resp) = local_ipc_request_sync(
        data_dir,
        "mcp",
        &json!({ "action": "mcp_host_info" }),
        IPC_TIMEOUT_CONTROL,
    ) {
        if resp.get("ok").and_then(Value::as_bool) == Some(true) {
            if let Some(host) = resp
                .get("host")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return host.to_owned();
            }
        }
    }
    // Never cache the `"local"` fallback so the next tool call recovers automatically
    // once config permissions or the local daemon become healthy.
    "local".into()
}

/// Pure stdio JSON-RPC 2.0 MCP bridge (§2.2 & §6.1).
/// Serves static 6-tool schema locally even when daemon is restarting.
fn run_mcp_bridge(data_dir: &Path, args: &[String]) -> i32 {
    let client_name = args
        .iter()
        .find_map(|a| a.strip_prefix("--client="))
        .or_else(|| {
            args.windows(2)
                .find(|w| w[0] == "--client")
                .map(|w| w[1].as_str())
        })
        .unwrap_or("");
    let Ok(client) = ClientKind::parse(client_name) else {
        eprintln!("Missing or invalid --client=<antigravity|codex|claude|dsh|opencode>");
        return 2;
    };

    let config_path = data_dir.join("config.json");
    let mut cached_config_mtime = std::fs::metadata(&config_path)
        .ok()
        .and_then(|m| m.modified().ok());
    let mut cached_host = load_verified_config(&config_path).ok().map(|c| c.host);
    if cached_host.is_none() {
        cached_config_mtime = None;
    }
    let proc_id = current_process_identity();
    let host_instance_id = format!("{}:{}", proc_id.pid, proc_id.birth_ts_ns);
    let env_vars: BTreeMap<String, String> = std::env::vars().collect();

    let stdin = io::stdin();
    let mut stdout = io::stdout();
    for line_res in stdin.lock().lines() {
        let Ok(line) = line_res else {
            break;
        };
        if line.trim().is_empty() {
            continue;
        }
        let req: Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(_) => {
                let err = jsonrpc_error(Value::Null, -32700, "Parse error");
                let _ = writeln!(stdout, "{err}");
                let _ = stdout.flush();
                continue;
            }
        };

        if let Some(resp) = handle_stateless_jsonrpc(&req) {
            if !resp.is_null() {
                let _ = writeln!(stdout, "{resp}");
                let _ = stdout.flush();
            }
            continue;
        }

        // JSON-RPC 2.0 notifications omit `id` and MUST NOT receive a response.
        if req.get("id").is_none() {
            continue;
        }

        let id = req.get("id").cloned().unwrap_or(Value::Null);
        let method = req.get("method").and_then(Value::as_str).unwrap_or("");
        if method != "tools/call" {
            let err = jsonrpc_error(id, -32601, format!("Method not found: {method}"));
            let _ = writeln!(stdout, "{err}");
            let _ = stdout.flush();
            continue;
        }

        let params = req.get("params").cloned().unwrap_or(Value::Null);
        let tool_name = params.get("name").and_then(Value::as_str).unwrap_or("");
        let mut tool_args = params
            .get("arguments")
            .cloned()
            .unwrap_or_else(|| json!({}));

        let ipc_timeout = match tool_name {
            "mesh_list_sessions" | "mesh_status" => IPC_TIMEOUT_CONTROL,
            "mesh_get_replies" => IPC_TIMEOUT_LONG_POLL_REPLIES,
            "mesh_send" | "mesh_reply" | "mesh_start_session" => IPC_TIMEOUT_DELIVERY,
            _ => {
                let err = jsonrpc_error(id, -32602, format!("Unknown tool: {tool_name}"));
                let _ = writeln!(stdout, "{err}");
                let _ = stdout.flush();
                continue;
            }
        };

        // Every tool except `mesh_list_sessions` requires strictly verified CallerContext!
        if tool_name != "mesh_list_sessions" {
            let host_name = resolve_mcp_host(data_dir, &mut cached_config_mtime, &mut cached_host);
            let now_ms = now_epoch_ms();
            let caller_res = match extract_caller_context(
                &host_name,
                client,
                &host_instance_id,
                &params,
                &env_vars,
                now_ms,
            ) {
                Ok(c) => Ok(c),
                Err(_) if client == ClientKind::Dsh => {
                    // Phase 2 F05 (P0-2): Strictly correlate active Cordis `tools/execute` call note
                    // bound to canonical `args_hash` + parent dsh host PID; refuses CALLER_AMBIGUOUS/UNIDENTIFIED!
                    let args_bytes = serde_json::to_vec(&tool_args).unwrap_or_default();
                    let args_hash = sha256_hex(&args_bytes);
                    let resolve_req = json!({
                        "action": "resolve_dsh_caller",
                        "tool_name": tool_name,
                        "args_hash": args_hash,
                        "caller_host_pid": current_parent_pid(),
                    });
                    match local_ipc_request_sync(data_dir, "mcp", &resolve_req, IPC_TIMEOUT_CONTROL)
                    {
                        Ok(v) if v.get("ok").and_then(Value::as_bool) == Some(true) => {
                            match (
                                v.get("agent_id").and_then(Value::as_str),
                                v.get("call_id").and_then(Value::as_str),
                            ) {
                                (Some(agent_id), Some(call_id)) => Ok(CallerContext {
                                    host: host_name.clone(),
                                    client: ClientKind::Dsh,
                                    session_id: agent_id.to_owned(),
                                    turn_id: None,
                                    invocation_id: Some(call_id.to_owned()),
                                    host_instance_id: host_instance_id.clone(),
                                    evidence_source: EvidenceKind::DshCallNote,
                                    verified_at_ms: now_ms,
                                }),
                                _ => Err("CALLER_UNIDENTIFIED: invalid dsh call note reply".into()),
                            }
                        }
                        Ok(v) => {
                            let code = v
                                .get("code")
                                .and_then(Value::as_str)
                                .unwrap_or("CALLER_UNIDENTIFIED");
                            let msg = v
                                .get("error")
                                .and_then(Value::as_str)
                                .unwrap_or("dsh caller resolution failed");
                            Err(format!("{code}: {msg}"))
                        }
                        Err(e) => Err(format!("CALLER_UNIDENTIFIED: daemon unreachable: {e}")),
                    }
                }
                Err(e) => Err(e.to_string()),
            };
            match caller_res {
                Ok(caller) => {
                    if let Some(obj) = tool_args.as_object_mut() {
                        obj.insert(
                            "caller".into(),
                            serde_json::to_value(caller).unwrap_or(Value::Null),
                        );
                    }
                }
                Err(e) => {
                    let err = jsonrpc_error(id, -32001, e);
                    let _ = writeln!(stdout, "{err}");
                    let _ = stdout.flush();
                    continue;
                }
            }
        }

        if let Some(obj) = tool_args.as_object_mut() {
            obj.insert("action".into(), Value::String(tool_name.to_owned()));
        }

        let response = match local_ipc_request_sync(data_dir, "mcp", &tool_args, ipc_timeout) {
            Ok(v) => jsonrpc_tool_ok(id, &v),
            Err(e) => jsonrpc_error(id, -32000, format!("daemon unreachable: {e}")),
        };
        let _ = writeln!(stdout, "{response}");
        let _ = stdout.flush();
    }
    0
}

fn client_enabled(cfg: &MeshConfig, client: ClientKind) -> bool {
    cfg.clients.get(&client).map(|c| c.enabled).unwrap_or(true)
}

fn reload_verified_config_atomically(
    data_dir: &Path,
    router: &MeshRouter,
    agy_adapter: Option<&Arc<AntigravityAdapter>>,
    codex_adapter: Option<&Arc<CodexAdapter>>,
    plugin_adapters: &[Arc<MailboxPluginAdapter>],
) -> Result<(), String> {
    let new_cfg = load_verified_config(&data_dir.join("config.json")).map_err(|e| e.to_string())?;
    let allow_start = new_cfg.allow_start_session;
    let allow_exec_resume = new_cfg.allow_codex_exec_resume;
    let aliases = new_cfg.project_aliases.clone();
    router.reload_config(new_cfg).map_err(|e| e.to_string())?;
    if let Some(agy) = agy_adapter {
        agy.update_config(allow_start, aliases.clone());
    }
    if let Some(codex) = codex_adapter {
        codex.update_config(allow_start, allow_exec_resume, aliases.clone());
    }
    for pa in plugin_adapters {
        pa.update_config(aliases.clone(), allow_start);
    }
    Ok(())
}

#[derive(Clone)]
struct SharedWatchCaps {
    agy_watch: CapabilityStatus,
    agy_completion: CapabilityStatus,
    codex_approval: CapabilityStatus,
    codex_completion: CapabilityStatus,
    claude_hooks_installed: bool,
    opencode_detected_version: Option<String>,
}

fn display_peer_label(peer_key: &str) -> String {
    match peer_key.trim().to_ascii_lowercase().as_str() {
        "" => String::new(),
        "win" | "windows" => "Windows".into(),
        "mac" | "macos" => "Mac".into(),
        _ => {
            let trimmed = peer_key.trim();
            let mut chars = trimmed.chars();
            match chars.next() {
                Some(first) => format!("{}{}", first.to_ascii_uppercase(), chars.as_str()),
                None => String::new(),
            }
        }
    }
}

async fn build_live_tray_snapshot(
    router: &MeshRouter,
    caps: &SharedWatchCaps,
    peer_online: bool,
    peer_connected_clients: &[ClientKind],
) -> TraySnapshot {
    let cfg = router.config();
    let gate_snap = router.pause_gate().snapshot();
    let now_ms = now_epoch_ms();
    let peer_label = cfg
        .peers
        .keys()
        .next()
        .map(|k| display_peer_label(k))
        .unwrap_or_default();

    // Read only genuinely connected local clients (never archived DB rows) and reuse
    // 10s-cached peer connected-client summary instead of polling peer HTTP on every 2s tick.
    let local_connected_clients = router.local_connected_clients_async().await;
    let peer_connected_clients = peer_connected_clients.to_vec();

    let (away, active_waits, recent_notifications, waits_by_client) = {
        let w = router.watch().lock().unwrap_or_else(|e| e.into_inner());
        let mut by_client = BTreeMap::new();
        for c in [
            ClientKind::Antigravity,
            ClientKind::Codex,
            ClientKind::Claude,
            ClientKind::Dsh,
            ClientKind::OpenCode,
        ] {
            by_client.insert(c, w.active_wait_count_by_client(c));
        }
        (
            w.is_away_now(),
            w.active_wait_count(),
            w.recent_notifications(5),
            by_client,
        )
    };

    let mut client_health = BTreeMap::new();
    client_health.insert(
        ClientKind::Antigravity,
        ClientWatchHealth {
            approval: caps.agy_watch.clone(),
            question: caps.agy_watch.clone(),
            completion: caps.agy_completion.clone(),
            active_waits: *waits_by_client.get(&ClientKind::Antigravity).unwrap_or(&0),
        },
    );
    client_health.insert(
        ClientKind::Codex,
        ClientWatchHealth {
            approval: caps.codex_approval.clone(),
            // §7.1 C09 empirically verified on Mac & Windows Codex 0.180.0-alpha.5.1.
            question: CapabilityStatus::Unavailable(ReasonCode::UnsupportedByClient),
            completion: caps.codex_completion.clone(),
            active_waits: *waits_by_client.get(&ClientKind::Codex).unwrap_or(&0),
        },
    );
    let claude_live = router.plugin_presence().live_instances(ClientKind::Claude, now_ms);
    let dsh_live = router.plugin_presence().live_instances(ClientKind::Dsh, now_ms);
    let oc_live = router.plugin_presence().live_instances(ClientKind::OpenCode, now_ms);

    let claude_plugin_completion = claude_live
        .iter()
        .any(|hb| hb.watch_completion_supported == Some(true));
    client_health.insert(
        ClientKind::Claude,
        ClientWatchHealth {
            approval: if caps.claude_hooks_installed {
                CapabilityStatus::Supported
            } else {
                CapabilityStatus::Unavailable(ReasonCode::PluginNotLoaded)
            },
            question: if caps.claude_hooks_installed {
                CapabilityStatus::Supported
            } else {
                CapabilityStatus::Unavailable(ReasonCode::PluginNotLoaded)
            },
            completion: if caps.claude_hooks_installed || claude_plugin_completion {
                CapabilityStatus::Supported
            } else if !claude_live.is_empty() {
                CapabilityStatus::Unknown
            } else {
                CapabilityStatus::Unavailable(ReasonCode::PluginNotLoaded)
            },
            active_waits: *waits_by_client.get(&ClientKind::Claude).unwrap_or(&0),
        },
    );

    let dsh_watch_flag = |f: fn(&mesh_core::PluginPresenceHeartbeat) -> Option<bool>| {
        if dsh_live.is_empty() {
            CapabilityStatus::Unavailable(ReasonCode::PluginNotLoaded)
        } else if dsh_live.iter().any(|hb| f(hb) == Some(true)) {
            CapabilityStatus::Supported
        } else if dsh_live.iter().any(|hb| f(hb) == Some(false)) {
            CapabilityStatus::Unavailable(ReasonCode::UnsupportedByClient)
        } else {
            CapabilityStatus::Unknown
        }
    };
    client_health.insert(
        ClientKind::Dsh,
        ClientWatchHealth {
            approval: dsh_watch_flag(|hb| hb.watch_approval_supported),
            question: dsh_watch_flag(|hb| hb.watch_question_supported),
            completion: dsh_watch_flag(|hb| hb.watch_completion_supported),
            active_waits: *waits_by_client.get(&ClientKind::Dsh).unwrap_or(&0),
        },
    );

    let oc_detected = caps.opencode_detected_version.as_deref();
    let oc_detected_mismatch = oc_detected.is_some_and(|v| !is_opencode_version_supported(v));
    let oc_any_supported = oc_live
        .iter()
        .any(|hb| is_opencode_heartbeat_supported(oc_detected, hb.client_version.as_deref()));
    let oc_watch_flag = |f: fn(&mesh_core::PluginPresenceHeartbeat) -> Option<bool>| {
        if oc_detected_mismatch {
            CapabilityStatus::Unavailable(ReasonCode::VersionMismatch)
        } else if oc_live.is_empty() {
            CapabilityStatus::Unavailable(ReasonCode::PluginNotLoaded)
        } else if !oc_any_supported {
            CapabilityStatus::Unavailable(ReasonCode::VersionMismatch)
        } else if oc_live.iter().any(|hb| {
            is_opencode_heartbeat_supported(oc_detected, hb.client_version.as_deref())
                && f(hb) == Some(true)
        }) {
            CapabilityStatus::Supported
        } else if oc_live.iter().any(|hb| {
            is_opencode_heartbeat_supported(oc_detected, hb.client_version.as_deref())
                && f(hb) == Some(false)
        }) {
            CapabilityStatus::Unavailable(ReasonCode::UnsupportedByClient)
        } else {
            CapabilityStatus::Unknown
        }
    };
    client_health.insert(
        ClientKind::OpenCode,
        ClientWatchHealth {
            approval: oc_watch_flag(|hb| hb.watch_approval_supported),
            question: oc_watch_flag(|hb| hb.watch_question_supported),
            completion: oc_watch_flag(|hb| hb.watch_completion_supported),
            active_waits: *waits_by_client.get(&ClientKind::OpenCode).unwrap_or(&0),
        },
    );

    TraySnapshot {
        project: None,
        project_only: false,
        read_only_mirror: false,
        host: cfg.host,
        host_label: cfg.host_label,
        peer_label,
        peer_online,
        paused: gate_snap.paused,
        persistence_degraded: gate_snap.persistence_degraded,
        away,
        active_waits,
        tailscale_healthy: router.is_tailscale_healthy(),
        tailscale_link: router.tailscale_link(),
        live_sidecars: router.sidecars().live_sidecar_count(now_ms),
        local_connected_clients,
        peer_connected_clients,
        client_health,
        recent_messages: router.recent_messages(5),
        recent_notifications,
    }
}

fn run_service(
    data_dir: &Path,
    with_tray: bool,
    project: Option<mesh_core::project::Settings>,
) -> i32 {
    if let Err(e) = ensure_private_dir(data_dir) {
        eprintln!("Failed to initialize private data dir: {e}");
        return 1;
    }

    // Single-instance OS lock shared by both `run` and `daemon`.
    let _instance_lock = match InstanceLock::acquire(data_dir) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("Single-instance lock failed: {e}");
            return 1;
        }
    };

    let cfg = match load_verified_config(&data_dir.join("config.json")) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("Fail-Closed config load rejected: {e}");
            return 1;
        }
    };

    if data_dir
        .join(mesh_protocol::handoff::FILE)
        .try_exists()
        .unwrap_or(true)
    {
        eprintln!("A paired project profile requires project-handoff.");
        return 1;
    }
    let store = match MeshStore::open(&data_dir.join("state.sqlite")) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("SQLite store open failed: {e}");
            return 1;
        }
    };

    let pause_state = match store.get_pause_state() {
        Ok(ps) => ps,
        Err(e) => {
            eprintln!("Failed reading pause state: {e}");
            return 1;
        }
    };

    let now_ms = now_epoch_ms();
    let pause_gate = match PauseGate::new(pause_state, data_dir, now_ms) {
        Ok(g) => g,
        Err(e) => {
            eprintln!("PauseGate initialization failed: {e}");
            return 1;
        }
    };

    let inbox = match InboxEngine::new(data_dir.join("inbox")) {
        Ok(i) => i,
        Err(e) => {
            eprintln!("InboxEngine initialization failed: {e}");
            return 1;
        }
    };
    if let Err(e) = inbox.ensure_claude_file_channel_dirs() {
        eprintln!("Claude file-channel dir init failed: {e}");
        return 1;
    }

    let router = match MeshRouter::new(cfg.clone(), store.clone(), pause_gate.clone(), inbox.clone())
    {
        Ok(r) => Arc::new(r),
        Err(e) => {
            eprintln!("Router initialization failed: {e}");
            return 1;
        }
    };
    router.set_logs_dir(data_dir.join("logs"));

    // Register Phase 1B real Antigravity & Codex adapters when enabled in config.
    let (agy_app_db, agy_cli_db) = default_antigravity_db_paths();
    let agy_adapter = if client_enabled(&cfg, ClientKind::Antigravity) {
        let adapter = Arc::new(AntigravityAdapter::new(
            AntigravityAdapterConfig {
                host: cfg.host.clone(),
                allow_start_session: cfg.allow_start_session,
                project_aliases: cfg.project_aliases.clone(),
                app_db_path: agy_app_db.clone(),
                cli_db_path: agy_cli_db.clone(),
            },
            router.sidecars().clone(),
        ));
        router.register_adapter(adapter.clone());
        Some(adapter)
    } else {
        None
    };

    let codex_adapter = if client_enabled(&cfg, ClientKind::Codex) {
        let adapter = Arc::new(CodexAdapter::new(CodexAdapterConfig {
            host: cfg.host.clone(),
            codex_bin: discover_codex_binary(),
            state_db_path: default_codex_state_db_path(),
            allow_start_session: cfg.allow_start_session,
            allow_codex_exec_resume: cfg.allow_codex_exec_resume,
            wake_desktop_on_queue: true,
            project_aliases: cfg.project_aliases.clone(),
        }));
        router.register_adapter(adapter.clone());
        Some(adapter)
    } else {
        None
    };

    // Register Phase 2 thin-plugin mailbox adapters (Claude Code, dsh, OpenCode >= 2.1).
    let claude_bin = discover_claude_binary();
    let claude_ver = claude_bin.as_deref().and_then(query_binary_version_line);
    let claude_hooks_ok = hook::claude_hooks_installed();
    let dsh_bin = discover_dsh_binary();
    let oc_bin = discover_opencode_binary();
    let oc_ver = oc_bin.as_deref().and_then(query_binary_version_line);
    let oc_ver_for_caps = oc_ver.clone();

    let mut plugin_adapters: Vec<Arc<MailboxPluginAdapter>> = Vec::new();
    for (client_kind, bin_found, detected_ver, hooks_ok) in [
        (
            ClientKind::Claude,
            claude_bin.is_some(),
            claude_ver,
            claude_hooks_ok,
        ),
        (ClientKind::Dsh, dsh_bin.is_some(), None, false),
        (ClientKind::OpenCode, oc_bin.is_some(), oc_ver, false),
    ] {
        if client_enabled(&cfg, client_kind) {
            let adapter = Arc::new(
                MailboxPluginAdapter::new(
                    MailboxPluginAdapterConfig {
                        host: cfg.host.clone(),
                        client: client_kind,
                        project_aliases: cfg.project_aliases.clone(),
                        allow_start_session: cfg.allow_start_session,
                        detected_version: detected_ver,
                        binary_found: bin_found,
                        hooks_installed: hooks_ok,
                    },
                    router.plugin_presence().clone(),
                    inbox.clone(),
                    store.clone(),
                )
                .with_pause_gate(pause_gate.clone()),
            );
            router.register_adapter(adapter.clone());
            plugin_adapters.push(adapter);
        }
    }

    // Mandatory startup recovery ordering: mailbox Phase A/B BEFORE SQLite fallback recovery!
    if let Err(e) = router.startup_recover(now_ms) {
        eprintln!("Startup recovery failed: {e}");
        return 1;
    }

    // Verify Tailscale status (degrades cross-host Fail-Closed if unavailable; local IPC still runs).
    let ts_ok = match query_and_verify_tailscale(&cfg) {
        Ok(snap) => {
            let link = snap
                .peers
                .values()
                .next()
                .map(|p| p.link.clone())
                .unwrap_or(TailscaleLinkKind::Unknown);
            router.set_project_nodes(snap);
            router.set_tailscale_status(true, link);
            true
        }
        Err(e) => {
            eprintln!("Tailscale verification degraded (cross-host disabled): {e}");
            router.set_tailscale_status(false, TailscaleLinkKind::Unknown);
            false
        }
    };

    let initial_peer_label = cfg
        .peers
        .keys()
        .next()
        .map(|k| display_peer_label(k))
        .unwrap_or_default();
    let initial_snapshot = TraySnapshot::empty(
        cfg.host.clone(),
        cfg.host_label.clone(),
        initial_peer_label,
    );
    let (snapshot_tx, snapshot_rx) = watch::channel(initial_snapshot.clone());
    let (action_tx, mut action_rx) = mpsc::unbounded_channel::<TrayAction>();

    // P0-04 / P1-5: Latched shutdown channel + bounded completion signal for macOS/Windows OS exit hooks.
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let shutdown_done = tray_loop::new_shutdown_done_signal();
    let project = project.and_then(|settings| {
        tray_loop::add_shutdown_part(&shutdown_done);
        let handle = projects::attach(
            data_dir, settings, Some(router.clone()), snapshot_tx.clone(), shutdown_rx.clone(),
            shutdown_done.clone(),
        );
        if handle.is_none() {
            tray_loop::mark_shutdown_done(&shutdown_done);
            eprintln!("Project tray unavailable. Communication remains enabled.");
        }
        handle
    });
    let bg_shutdown_done = Arc::clone(&shutdown_done);
    let bg_router = Arc::clone(&router);
    let bg_data_dir = data_dir.to_path_buf();
    let bg_agy = agy_adapter.clone();
    let bg_codex = codex_adapter.clone();
    let bg_plugins = Arc::new(plugin_adapters);

    let bg_handle = std::thread::Builder::new()
        .name("agent-mesh-runtime".into())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("build tokio runtime");
            rt.block_on(async move {
                let roles = [
                    ("mcp", IpcRole::Mcp),
                    ("hook", IpcRole::Hook),
                    ("inbox_plugin", IpcRole::InboxPlugin),
                    ("sidecar", IpcRole::Sidecar),
                    ("admin", IpcRole::Admin),
                ];
                let mut ipc_servers = Vec::new();
                for (chan, role) in roles {
                    let r = Arc::clone(&bg_router);
                    let dd = bg_data_dir.clone();
                    let agy_c = bg_agy.clone();
                    let codex_c = bg_codex.clone();
                    let plugins_c = Arc::clone(&bg_plugins);
                    let handler: IpcHandler = Arc::new(move |req| {
                        let r = Arc::clone(&r);
                        let dd = dd.clone();
                        let agy_c = agy_c.clone();
                        let codex_c = codex_c.clone();
                        let plugins_c = Arc::clone(&plugins_c);
                        Box::pin(async move {
                            if role == IpcRole::Admin
                                && req.get("action").and_then(Value::as_str) == Some("reload")
                            {
                                return match tokio::task::spawn_blocking(move || {
                                    reload_verified_config_atomically(
                                        &dd,
                                        &r,
                                        agy_c.as_ref(),
                                        codex_c.as_ref(),
                                        &plugins_c,
                                    )
                                })
                                .await
                                {
                                    Ok(Ok(())) => json!({ "ok": true, "reloaded": true }),
                                    Ok(Err(e)) => {
                                        json!({ "ok": false, "code": "RELOAD_FAILED", "error": e })
                                    }
                                    Err(_) => json!({ "ok": false, "code": "RELOAD_FAILED" }),
                                };
                            }
                            r.dispatch_ipc_role(role, req).await
                        })
                    });
                    match LocalIpcServer::start(&bg_data_dir, chan, handler) {
                        Ok(srv) => ipc_servers.push(srv),
                        Err(e) => eprintln!("Failed starting IPC channel {chan}: {e}"),
                    }
                }

                let initial_http = if ts_ok {
                    match PeerHttpServer::start_tailscale(Arc::clone(&bg_router)).await {
                        Ok(s) => Some(s),
                        Err(e) => {
                            eprintln!("Failed starting Tailscale HTTP server: {e}");
                            bg_router.set_tailscale_status(false, TailscaleLinkKind::Unknown);
                            None
                        }
                    }
                } else {
                    None
                };
                let http_server = Arc::new(tokio::sync::Mutex::new(initial_http));

                // Periodic 15s bounded Tailscale monitor that also binds/stops listener.
                let ts_router = Arc::clone(&bg_router);
                let ts_http = Arc::clone(&http_server);
                let mut ts_shutdown = shutdown_rx.clone();
                let ts_task = tokio::spawn(async move {
                    let mut interval = tokio::time::interval(Duration::from_secs(15));
                    interval.tick().await;
                    loop {
                        tokio::select! {
                            _ = ts_shutdown.changed() => break,
                            _ = interval.tick() => {
                                let cfg_snap = ts_router.config();
                                let res = tokio::time::timeout(
                                    Duration::from_secs(6),
                                    tokio::task::spawn_blocking(move || {
                                        query_and_verify_tailscale(&cfg_snap)
                                    }),
                                )
                                .await;
                                match res {
                                    Ok(Ok(Ok(snap))) => {
                                        let link = snap
                                            .peers
                                            .values()
                                            .next()
                                            .map(|p| p.link.clone())
                                            .unwrap_or(TailscaleLinkKind::Unknown);
                                        ts_router.set_project_nodes(snap);
                                        let need_start = ts_http.lock().await.is_none();
                                        if need_start {
                                            match PeerHttpServer::start_tailscale(Arc::clone(&ts_router)).await {
                                                Ok(mut srv) => {
                                                    if *ts_shutdown.borrow() {
                                                        srv.stop();
                                                    } else {
                                                        let mut guard = ts_http.lock().await;
                                                        if guard.is_none() {
                                                            *guard = Some(srv);
                                                        } else {
                                                            srv.stop();
                                                        }
                                                        drop(guard);
                                                        ts_router.set_tailscale_status(true, link);
                                                    }
                                                }
                                                Err(e) => {
                                                    eprintln!("Tailscale recovery listener bind failed: {e}");
                                                    ts_router.set_tailscale_status(false, TailscaleLinkKind::Unknown);
                                                }
                                            }
                                        } else {
                                            ts_router.set_tailscale_status(true, link);
                                        }
                                    }
                                    _ => {
                                        ts_router.set_tailscale_status(false, TailscaleLinkKind::Unknown);
                                        let old_srv = ts_http.lock().await.take();
                                        if let Some(mut srv) = old_srv {
                                            srv.stop();
                                        }
                                    }
                                }
                            }
                        }
                    }
                });

                // Shared cached watch capabilities & cached peer sessions (refreshed every 10s,
                // never blocking 2s tray ticks or immediate TrayAction clicks!).
                let (agy_stop_installed, codex_stop_installed, codex_primary_hook_ready) =
                    tokio::task::spawn_blocking(|| {
                        (
                            hook::antigravity_stop_hook_installed(),
                            hook::codex_stop_hook_installed(),
                            hook::codex_permission_hook_is_authoritative(),
                        )
                    })
                    .await
                    .unwrap_or((false, false, false));

                let shared_caps = Arc::new(std::sync::Mutex::new(SharedWatchCaps {
                    agy_watch: CapabilityStatus::Unknown,
                    agy_completion: if agy_stop_installed {
                        CapabilityStatus::Supported
                    } else {
                        CapabilityStatus::Unavailable(ReasonCode::PluginNotLoaded)
                    },
                    codex_approval: if codex_primary_hook_ready {
                        CapabilityStatus::Supported
                    } else {
                        CapabilityStatus::Unavailable(ReasonCode::PluginNotLoaded)
                    },
                    codex_completion: if codex_stop_installed {
                        CapabilityStatus::Supported
                    } else {
                        CapabilityStatus::Unavailable(ReasonCode::PluginNotLoaded)
                    },
                    claude_hooks_installed: claude_hooks_ok,
                    opencode_detected_version: oc_ver_for_caps,
                }));
                let cached_peers: Arc<std::sync::RwLock<(bool, Vec<ClientKind>)>> =
                    Arc::new(std::sync::RwLock::new((false, Vec::new())));
                let snapshot_tx = Arc::new(snapshot_tx);

                // Round 2 P2-4: Dedicated 10s peer refresh task completely decoupled from 2s local Watch polling!
                let peer_router = Arc::clone(&bg_router);
                let peer_cache = Arc::clone(&cached_peers);
                let mut peer_shutdown = shutdown_rx.clone();
                let peer_refresh_task = tokio::spawn(async move {
                    let mut interval = tokio::time::interval(Duration::from_secs(10));
                    loop {
                        tokio::select! {
                            _ = peer_shutdown.changed() => break,
                            _ = interval.tick() => {
                                let fresh = peer_router.fetch_peer_connected_summary_async().await;
                                *peer_cache.write().unwrap_or_else(|e| e.into_inner()) = fresh;
                            }
                        }
                    }
                });

                // P1-7: Dedicated TrayAction task completely decoupled from Bark HTTP and DB polling
                // so Pause / Away / Quit react in milliseconds even during a Bark network outage!
                let act_router = Arc::clone(&bg_router);
                let act_data_dir = bg_data_dir.clone();
                let act_agy = bg_agy.clone();
                let act_codex = bg_codex.clone();
                let act_plugins = Arc::clone(&bg_plugins);
                let act_caps = Arc::clone(&shared_caps);
                let act_peers = Arc::clone(&cached_peers);
                let act_snap_tx = Arc::clone(&snapshot_tx);
                let mut act_shutdown = shutdown_rx.clone();
                let action_task = tokio::spawn(async move {
                    loop {
                        tokio::select! {
                            _ = act_shutdown.changed() => break,
                            maybe_action = action_rx.recv() => {
                                let Some(action) = maybe_action else {
                                    break;
                                };
                                match action {
                                    TrayAction::CopyAddress(addr) => {
                                        let _ = tokio::task::spawn_blocking(move || {
                                            let _ = copy_text_to_clipboard(&addr);
                                        })
                                        .await;
                                    }
                                    TrayAction::TogglePause => {
                                        let ts = now_epoch_ms();
                                        if act_router.pause_gate().snapshot().paused {
                                            let _ = act_router
                                                .pause_gate()
                                                .resume(act_router.store(), ts)
                                                .await;
                                        } else {
                                            let _ = act_router
                                                .pause_gate()
                                                .pause(act_router.store(), ts)
                                                .await;
                                        }
                                    }
                                    TrayAction::ToggleAway => {
                                        let mut w = act_router
                                            .watch()
                                            .lock()
                                            .unwrap_or_else(|e| e.into_inner());
                                        let next = !w.is_manual_away();
                                        w.set_manual_away(next);
                                    }
                                    TrayAction::TestPush => {
                                        let r_push = Arc::clone(&act_router);
                                        tokio::spawn(async move {
                                            let cfg_now = r_push.config();
                                            if let Ok(bark) = BarkNotifier::new(
                                                &cfg_now.watch.notifier.bark_server,
                                                &cfg_now.watch.notifier.bark_key,
                                            ) {
                                                let notif = BarkNotifier::build_test_notification(
                                                    &cfg_now.host,
                                                    &cfg_now.host_label,
                                                    &cfg_now.watch.notifier.group,
                                                    &cfg_now.watch.notifier.level,
                                                );
                                                let ok = bark.send(&notif).await.is_ok();
                                                let ts = now_epoch_ms();
                                                let mut w = r_push
                                                    .watch()
                                                    .lock()
                                                    .unwrap_or_else(|e| e.into_inner());
                                                w.record_recent_notification(
                                                    &notif,
                                                    if ok {
                                                        NotifyStatus::Sent
                                                    } else {
                                                        NotifyStatus::Failed
                                                    },
                                                    ts,
                                                );
                                            }
                                        });
                                    }
                                    TrayAction::OpenLogsDir => {
                                        let logs_dir = act_data_dir.join("logs");
                                        let _ = tokio::task::spawn_blocking(move || {
                                            if ensure_private_dir(&logs_dir).is_ok() {
                                                let _ = open_path_in_file_manager(&logs_dir);
                                            }
                                        })
                                        .await;
                                    }
                                    TrayAction::ReloadConfig => {
                                        let dd = act_data_dir.clone();
                                        let r = Arc::clone(&act_router);
                                        let agy_c = act_agy.clone();
                                        let codex_c = act_codex.clone();
                                        let plugins_c = Arc::clone(&act_plugins);
                                        let caps_c = Arc::clone(&act_caps);
                                        let _ = tokio::task::spawn_blocking(move || {
                                            if let Err(e) = reload_verified_config_atomically(
                                                &dd,
                                                &r,
                                                agy_c.as_ref(),
                                                codex_c.as_ref(),
                                                &plugins_c,
                                            ) {
                                                eprintln!("Hot-reload config failed (keeping previous): {e}");
                                            }
                                            let agy_stop = hook::antigravity_stop_hook_installed();
                                            let codex_stop = hook::codex_stop_hook_installed();
                                            let claude_ok = hook::claude_hooks_installed();
                                            let mut c = caps_c
                                                .lock()
                                                .unwrap_or_else(|e| e.into_inner());
                                            c.agy_completion = if agy_stop {
                                                CapabilityStatus::Supported
                                            } else {
                                                CapabilityStatus::Unavailable(
                                                    ReasonCode::PluginNotLoaded,
                                                )
                                            };
                                            c.codex_completion = if codex_stop {
                                                CapabilityStatus::Supported
                                            } else {
                                                CapabilityStatus::Unavailable(
                                                    ReasonCode::PluginNotLoaded,
                                                )
                                            };
                                            c.claude_hooks_installed = claude_ok;
                                        })
                                        .await;
                                    }
                                    TrayAction::Quit => break,
                                }
                                let caps_snap = act_caps
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .clone();
                                let (peer_online, peers_snap) = act_peers
                                    .read()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .clone();
                                let mut snap = build_live_tray_snapshot(
                                    &act_router,
                                    &caps_snap,
                                    peer_online,
                                    &peers_snap,
                                )
                                .await;
                                act_snap_tx.send_if_modified(|cur| {
                                    snap.project.clone_from(&cur.project);
                                    if *cur != snap {
                                        *cur = snap;
                                        true
                                    } else {
                                        false
                                    }
                                });
                            }
                        }
                    }
                });

                // P1-7: Dedicated async Bark dispatcher task completely decoupled from Watch polling
                // and TrayAction clicks (never holds Watch lock across HTTP!).
                let bark_router = Arc::clone(&bg_router);
                let mut bark_shutdown = shutdown_rx.clone();
                let bark_task = tokio::spawn(async move {
                    let mut interval = tokio::time::interval(Duration::from_secs(1));
                    loop {
                        tokio::select! {
                            _ = bark_shutdown.changed() => break,
                            _ = interval.tick() => {
                                let cfg_now = bark_router.config();
                                let batch = bark_router
                                    .watch()
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .pop_batch(16);
                                if batch.is_empty() {
                                    continue;
                                }
                                let bark_opt = BarkNotifier::new(
                                    &cfg_now.watch.notifier.bark_server,
                                    &cfg_now.watch.notifier.bark_key,
                                )
                                .ok();
                                for notif in batch {
                                    if *bark_shutdown.borrow() {
                                        break;
                                    }
                                    let ok = match bark_opt {
                                        Some(ref bark) => bark.send(&notif).await.is_ok(),
                                        None => false,
                                    };
                                    let status = if ok {
                                        NotifyStatus::Sent
                                    } else {
                                        NotifyStatus::Failed
                                    };
                                    let done_ts = now_epoch_ms();
                                    {
                                        let mut w = bark_router
                                            .watch()
                                            .lock()
                                            .unwrap_or_else(|e| e.into_inner());
                                        w.mark_delivery_result(&notif.identity, ok);
                                        w.record_recent_notification(&notif, status, done_ts);
                                    }
                                    bark_router.store().record_watch_event_best_effort(
                                        notif.identity.canonical_key(),
                                        notif.identity.host.clone(),
                                        notif.identity.client.as_str().to_owned(),
                                        notif.kind.tag().to_owned(),
                                        format!("{status:?}"),
                                        done_ts,
                                    );
                                }
                            }
                        }
                    }
                });

                // Phase 1B Watch poller (Antigravity DB + Codex Desktop log), outage-recovery requeue,
                // 10s peer session cache refresh, and TraySnapshot broadcaster.
                let watch_router = Arc::clone(&bg_router);
                let watch_agy = bg_agy.clone();
                let watch_codex = bg_codex.clone();
                let watch_app_db = agy_app_db.clone();
                let watch_cli_db = agy_cli_db.clone();
                let watch_caps = Arc::clone(&shared_caps);
                let watch_peers = Arc::clone(&cached_peers);
                let watch_snap_tx = Arc::clone(&snapshot_tx);
                let mut watch_shutdown = shutdown_rx.clone();
                let watch_task = tokio::spawn(async move {
                    let mut agy_tracker = AntigravitySummaryTracker::new();
                    let codex_tailer = Arc::new(std::sync::Mutex::new(CodexDesktopLogTailer::new(
                        discover_codex_desktop_log_dirs(),
                    )));
                    let codex_has_desktop_logs = {
                        let tailer_init = Arc::clone(&codex_tailer);
                        tokio::task::spawn_blocking(move || {
                            let mut t = tailer_init.lock().unwrap_or_else(|e| e.into_inner());
                            t.seek_to_end();
                            t.has_log_source()
                        })
                        .await
                        .unwrap_or(false)
                    };
                    if !codex_primary_hook_ready && codex_has_desktop_logs {
                        let host_now = watch_router.config().host;
                        watch_router
                            .watch()
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .set_initial_approval_source(
                                host_now,
                                ClientKind::Codex,
                                ApprovalSource::FallbackLogOrNotif,
                            );
                        watch_caps
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .codex_approval = CapabilityStatus::Supported;
                    }

                    let mut last_requeue = Instant::now();
                    let mut poll_interval = tokio::time::interval(Duration::from_secs(2));

                    loop {
                        tokio::select! {
                            _ = watch_shutdown.changed() => break,
                            _ = poll_interval.tick() => {
                                let cfg_now = watch_router.config();
                                let ts = now_epoch_ms();

                                // 0. Sync Claude Code 2.1+ sandboxed file-channel presence & watch events!
                                let r_claude_sync = Arc::clone(&watch_router);
                                let _ = tokio::task::spawn_blocking(move || {
                                    r_claude_sync.sync_claude_file_channel(ts);
                                })
                                .await;

                                // 1. Poll Antigravity App & CLI read-only DBs off Tokio runtime worker!
                                // Skip reconciliation on transient read/busy error so active waits are never spuriously cleared.
                                let app_p = watch_app_db.clone();
                                let cli_p = watch_cli_db.clone();
                                if let Ok((any_readable, transient_err, any_schema_drift, raw_rows)) =
                                    tokio::task::spawn_blocking(move || {
                                        let mut readable = false;
                                        let mut had_transient_err = false;
                                        let mut drift = false;
                                        let mut rows = Vec::new();
                                        for p in [app_p, cli_p].into_iter().flatten() {
                                            if p.is_file() {
                                                match read_antigravity_summaries_ro(&p) {
                                                    Ok(s) => {
                                                        readable = true;
                                                        if s.schema_drift {
                                                            drift = true;
                                                        }
                                                        for r in s.rows {
                                                            let is_active = r.is_active_for_watch();
                                                            rows.push(AntigravityRawRow {
                                                                conversation_id: r.conversation_id,
                                                                raw_summary: r.raw_summary,
                                                                has_waiting_steps: r.has_waiting_steps,
                                                                project_key: r.project_key,
                                                                is_active,
                                                            });
                                                        }
                                                    }
                                                    Err(_) => had_transient_err = true,
                                                }
                                            }
                                        }
                                        (readable, had_transient_err, drift, rows)
                                    })
                                    .await
                                {
                                    if any_readable && !transient_err {
                                        let mut w = watch_router
                                            .watch()
                                            .lock()
                                            .unwrap_or_else(|e| e.into_inner());
                                        let rep = agy_tracker.reconcile_snapshot(
                                            &cfg_now.host,
                                            &cfg_now.host_label,
                                            &raw_rows,
                                            &mut w,
                                            ts,
                                        );
                                        let next_agy_cap = if any_schema_drift || rep.schema_drift {
                                            CapabilityStatus::Unavailable(ReasonCode::SchemaDrift)
                                        } else {
                                            agy_tracker.watch_capability(true)
                                        };
                                        watch_caps
                                            .lock()
                                            .unwrap_or_else(|e| e.into_inner())
                                            .agy_watch = next_agy_cap.clone();
                                        if let Some(ref agy) = watch_agy {
                                            agy.set_watch_capability(next_agy_cap);
                                        }
                                    }
                                }

                                // 2. Poll Codex Desktop fallback log off Tokio worker (ZERO WatchEngine lock during disk I/O!).
                                let tailer_poll = Arc::clone(&codex_tailer);
                                if let Ok((actions, drift_lines, fb_cap)) =
                                    tokio::task::spawn_blocking(move || {
                                        let mut t =
                                            tailer_poll.lock().unwrap_or_else(|e| e.into_inner());
                                        let (acts, drift) = t.poll_actions(ts);
                                        let cap = t.fallback_capability();
                                        (acts, drift, cap)
                                    })
                                    .await
                                {
                                    if !actions.is_empty() || drift_lines > 0 {
                                        let mut w = watch_router
                                            .watch()
                                            .lock()
                                            .unwrap_or_else(|e| e.into_inner());
                                        let _ = CodexDesktopLogTailer::apply_actions_to_watch(
                                            actions,
                                            drift_lines,
                                            &cfg_now.host,
                                            &cfg_now.host_label,
                                            &mut w,
                                        );
                                    }
                                    let next_codex_cap = if codex_primary_hook_ready {
                                        CapabilityStatus::Supported
                                    } else {
                                        match fb_cap {
                                            CapabilityStatus::Supported => CapabilityStatus::Supported,
                                            CapabilityStatus::Unavailable(ReasonCode::SchemaDrift) => {
                                                CapabilityStatus::Unavailable(ReasonCode::SchemaDrift)
                                            }
                                            _ => CapabilityStatus::Unavailable(
                                                ReasonCode::PluginNotLoaded,
                                            ),
                                        }
                                    };
                                    watch_caps
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .codex_approval = next_codex_cap.clone();
                                    if let Some(ref codex) = watch_codex {
                                        codex.set_watch_approval_capability(next_codex_cap);
                                    }
                                }

                                // 3. Periodic outage recovery requeue every 30s (strictly skips Sent).
                                if last_requeue.elapsed() >= Duration::from_secs(30) {
                                    watch_router
                                        .watch()
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .requeue_unsent_active_waits();
                                    last_requeue = Instant::now();
                                }

                                // 4. Publish updated immutable TraySnapshot to main thread (peers cached by dedicated peer_refresh_task).
                                let caps_snap = watch_caps
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .clone();
                                let (peer_online, peers_snap) = watch_peers
                                    .read()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .clone();
                                let mut snap = build_live_tray_snapshot(
                                    &watch_router,
                                    &caps_snap,
                                    peer_online,
                                    &peers_snap,
                                )
                                .await;
                                watch_snap_tx.send_if_modified(|cur| {
                                    snap.project.clone_from(&cur.project);
                                    if *cur != snap {
                                        *cur = snap;
                                        true
                                    } else {
                                        false
                                    }
                                });
                            }
                        }
                    }
                });

                // P1-12: Bounded non-overlapping 60s retention pruning & expired mailbox sweep.
                let maint_router = Arc::clone(&bg_router);
                let mut maint_shutdown = shutdown_rx.clone();
                let maint_in_flight = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let maint_task = tokio::spawn(async move {
                    let mut interval = tokio::time::interval(Duration::from_secs(60));
                    interval.tick().await;
                    loop {
                        tokio::select! {
                            _ = maint_shutdown.changed() => break,
                            _ = interval.tick() => {
                                if maint_in_flight
                                    .compare_exchange(
                                        false,
                                        true,
                                        std::sync::atomic::Ordering::SeqCst,
                                        std::sync::atomic::Ordering::SeqCst,
                                    )
                                    .is_err()
                                {
                                    eprintln!("maintenance skipped: previous cycle still running");
                                    continue;
                                }
                                let st = maint_router.store().clone();
                                let inbox = maint_router.inbox().clone();
                                let flag = Arc::clone(&maint_in_flight);
                                let ts = now_epoch_ms();
                                match tokio::time::timeout(
                                    Duration::from_secs(15),
                                    tokio::task::spawn_blocking(move || {
                                        let prune_res = st.prune_expired(ts);
                                        let sweep_res = inbox.sweep_all_expired(&st, ts);
                                        flag.store(false, std::sync::atomic::Ordering::SeqCst);
                                        (prune_res, sweep_res)
                                    }),
                                )
                                .await
                                {
                                    Ok(Ok((prune_res, sweep_res))) => {
                                        if let Err(e) = prune_res {
                                            eprintln!("maintenance prune_expired failed: {e}");
                                        }
                                        if let Err(e) = sweep_res {
                                            eprintln!("maintenance inbox sweep failed: {e}");
                                        }
                                    }
                                    Ok(Err(_)) => {
                                        maint_in_flight.store(false, std::sync::atomic::Ordering::SeqCst);
                                        eprintln!("maintenance task panicked");
                                    }
                                    Err(_) => eprintln!("maintenance cycle timed out after 15s"),
                                }
                            }
                        }
                    }
                });

                // Wait until latched shutdown flag becomes true.
                if !*shutdown_rx.borrow() {
                    let _ = shutdown_rx.changed().await;
                }

                ts_task.abort();
                peer_refresh_task.abort();
                action_task.abort();
                watch_task.abort();
                maint_task.abort();
                // Round 2 P2-5: Allow in-flight Bark send up to 1.2s to settle cleanly before aborting!
                let mut bark_task = bark_task;
                if tokio::time::timeout(Duration::from_millis(1200), &mut bark_task)
                    .await
                    .is_err()
                {
                    bark_task.abort();
                }

                let _report = bg_router.pause_gate().begin_shutdown(bg_router.store()).await;
                if let Some(mut srv) = http_server.lock().await.take() {
                    srv.stop();
                }
                for srv in &mut ipc_servers {
                    srv.stop();
                }
                tray_loop::mark_shutdown_done(&bg_shutdown_done);
            });
        })
        .expect("spawn runtime thread");

    tray_loop::run_main_thread_loop(
        with_tray,
        initial_snapshot,
        snapshot_rx,
        action_tx,
        shutdown_tx,
        shutdown_done,
        project.as_ref().map(|(port, _)| port.clone()),
    );
    if let Some((_, monitor)) = project {
        let _ = monitor.join();
    }
    let _ = bg_handle.join();
    0
}
