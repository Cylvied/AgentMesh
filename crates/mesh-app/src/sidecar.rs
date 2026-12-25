use std::path::Path;
use std::time::Duration;

use mesh_core::{
    resolve_language_server_binary, AntigravityLocalExecutor, AntigravitySidecarConfig,
    SidecarCommand, SidecarRegistration,
};
use mesh_platform::{
    current_process_identity, local_ipc_request_async, IPC_TIMEOUT_CONTROL,
    IPC_TIMEOUT_LONG_POLL_REPLIES,
};
use serde_json::{json, Value};

/// Exact exponential backoff sequence specified in §2.2: `1s -> 2s -> 5s -> 15s`.
pub const SIDECAR_RECONNECT_BACKOFF_SECS: [u64; 4] = [1, 2, 5, 15];

pub fn backoff_duration(attempt: usize) -> Duration {
    let idx = attempt.min(SIDECAR_RECONNECT_BACKOFF_SECS.len() - 1);
    Duration::from_secs(SIDECAR_RECONNECT_BACKOFF_SECS[idx])
}

/// Runs `agent-mesh agy-sidecar` (§2.2 & §5.1):
/// - Reads `ANTIGRAVITY_LS_ADDRESS` & `ANTIGRAVITY_CSRF_TOKEN` strictly in local process memory.
/// - Reverse-connects to local `sidecar` IPC channel with `host_instance_id` deduplication.
/// - Reconnects on daemon restart/drop with `1s -> 2s -> 5s -> 15s` exponential backoff.
/// - Executes assigned downlink commands (`SendMessage`, `CreateConversation`, `ListConversations`, `GetConversation`).
pub fn run_agy_sidecar(data_dir: &Path) -> i32 {
    let ls_address = match std::env::var("ANTIGRAVITY_LS_ADDRESS") {
        Ok(v) if !v.trim().is_empty() => v,
        _ => {
            eprintln!("agy-sidecar: ANTIGRAVITY_LS_ADDRESS not set");
            return 1;
        }
    };
    let csrf_token = match std::env::var("ANTIGRAVITY_CSRF_TOKEN") {
        Ok(v) if !v.trim().is_empty() => v,
        _ => {
            eprintln!("agy-sidecar: ANTIGRAVITY_CSRF_TOKEN not set");
            return 1;
        }
    };

    let proc_id = current_process_identity();
    let host_instance_id = std::env::var("ANTIGRAVITY_HOST_INSTANCE_ID")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("agy-sidecar:{}:{}", proc_id.pid, proc_id.birth_ts_ns));

    let project_ids: Vec<String> = std::env::var("ANTIGRAVITY_PROJECT_ID")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .into_iter()
        .collect();

    let language_server_bin = resolve_language_server_binary(None, None);
    let service_prefix_override = std::env::var("ANTIGRAVITY_CONVERSATION_SERVICE_PREFIX")
        .ok()
        .filter(|s| !s.trim().is_empty());

    let executor = match AntigravityLocalExecutor::new(AntigravitySidecarConfig {
        ls_address,
        csrf_token,
        language_server_bin,
        service_prefix_override,
    }) {
        Ok(e) => e,
        Err(err) => {
            eprintln!("agy-sidecar init failed: {err}");
            return 1;
        }
    };

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("build agy-sidecar tokio runtime");

    let data_dir_owned = data_dir.to_path_buf();
    rt.block_on(async move {
        let mut backoff_attempt = 0usize;
        let ctrl_c = tokio::signal::ctrl_c();
        tokio::pin!(ctrl_c);

        'outer: loop {
            // 1. Refresh top-level conversations via ConversationService before registering.
            let convs = executor.list_conversations().await.unwrap_or_default();
            let reg = SidecarRegistration {
                host_instance_id: host_instance_id.clone(),
                project_ids: project_ids.clone(),
                conversations: convs,
                language_server_ready: executor.language_server_ready(),
            };
            let mut reg_req = serde_json::to_value(&reg).unwrap_or_else(|_| json!({}));
            if let Some(obj) = reg_req.as_object_mut() {
                obj.insert("action".into(), Value::String("register_sidecar".into()));
            }

            let reg_res = local_ipc_request_async(
                &data_dir_owned,
                "sidecar",
                &reg_req,
                IPC_TIMEOUT_CONTROL,
            )
            .await;

            if !matches!(reg_res, Ok(ref v) if v.get("ok").and_then(Value::as_bool) == Some(true)) {
                let wait = backoff_duration(backoff_attempt);
                backoff_attempt = backoff_attempt.saturating_add(1);
                tokio::select! {
                    _ = &mut ctrl_c => break 'outer,
                    _ = tokio::time::sleep(wait) => continue 'outer,
                }
            }

            // Connected & registered cleanly -> reset reconnect backoff!
            backoff_attempt = 0;

            let mut last_sync = tokio::time::Instant::now();
            loop {
                // Periodically refresh cached conversation inventory & heartbeat every 10s.
                if last_sync.elapsed() >= Duration::from_secs(10) {
                    let convs = executor.list_conversations().await.ok();
                    let hb_req = json!({
                        "action": "sidecar_heartbeat",
                        "host_instance_id": &host_instance_id,
                        "conversations": convs,
                    });
                    let hb_ok = matches!(
                        local_ipc_request_async(
                            &data_dir_owned,
                            "sidecar",
                            &hb_req,
                            IPC_TIMEOUT_CONTROL,
                        )
                        .await,
                        Ok(ref v) if v.get("ok").and_then(Value::as_bool) == Some(true)
                    );
                    if !hb_ok {
                        // Daemon restarted or dropped our registration -> re-register!
                        continue 'outer;
                    }
                    last_sync = tokio::time::Instant::now();
                }

                // Long-poll for next assigned downlink command.
                let poll_req = json!({
                    "action": "sidecar_poll_command",
                    "host_instance_id": &host_instance_id,
                    "wait_ms": 10_000u64,
                });
                let poll_fut = local_ipc_request_async(
                    &data_dir_owned,
                    "sidecar",
                    &poll_req,
                    IPC_TIMEOUT_LONG_POLL_REPLIES,
                );
                let poll_resp = tokio::select! {
                    _ = &mut ctrl_c => break 'outer,
                    res = poll_fut => res,
                };

                let Ok(resp_val) = poll_resp else {
                    let wait = backoff_duration(backoff_attempt);
                    backoff_attempt = backoff_attempt.saturating_add(1);
                    tokio::select! {
                        _ = &mut ctrl_c => break 'outer,
                        _ = tokio::time::sleep(wait) => continue 'outer,
                    }
                };
                if resp_val.get("ok").and_then(Value::as_bool) != Some(true) {
                    // e.g. `sidecar_not_registered` after daemon restart -> immediately re-register.
                    continue 'outer;
                }

                if let Some(cmd_val) = resp_val.get("command").filter(|v| !v.is_null()) {
                    if let Ok(cmd) = serde_json::from_value::<SidecarCommand>(cmd_val.clone()) {
                        let cmd_id = cmd.command_id().to_owned();
                        let result = executor.execute_command(cmd).await;
                        let reply_req = json!({
                            "action": "sidecar_command_result",
                            "host_instance_id": &host_instance_id,
                            "command_id": cmd_id,
                            "result": result,
                        });
                        let _ = local_ipc_request_async(
                            &data_dir_owned,
                            "sidecar",
                            &reply_req,
                            IPC_TIMEOUT_CONTROL,
                        )
                        .await;
                    }
                }
            }
        }

        // Best-effort unregister on graceful shutdown.
        let unreg = json!({
            "action": "unregister_sidecar",
            "host_instance_id": &host_instance_id,
        });
        let _ = local_ipc_request_async(
            &data_dir_owned,
            "sidecar",
            &unreg,
            Duration::from_secs(1),
        )
        .await;
    });
    0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sidecar_backoff_matches_spec_sequence() {
        assert_eq!(backoff_duration(0), Duration::from_secs(1));
        assert_eq!(backoff_duration(1), Duration::from_secs(2));
        assert_eq!(backoff_duration(2), Duration::from_secs(5));
        assert_eq!(backoff_duration(3), Duration::from_secs(15));
        assert_eq!(backoff_duration(10), Duration::from_secs(15));
    }
}
