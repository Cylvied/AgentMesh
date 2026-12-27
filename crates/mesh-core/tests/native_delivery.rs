//! Local Codex collaboration must not fan out into the desktop prompt queue.
use mesh_core::{now_epoch_ms, InboxEngine, IpcRole, MeshRouter, PauseGate, SimulatedAdapter};
use mesh_protocol::{ClientKind, MeshConfig, SessionState};
use mesh_store::{MeshStore, PauseState};
use serde_json::{json, Value};
use std::sync::Arc;

fn fixture() -> (tempfile::TempDir, MeshRouter, Arc<SimulatedAdapter>) {
    let tmp = tempfile::tempdir().unwrap();
    let cfg: MeshConfig = serde_json::from_value(json!({
        "version":1,"host":"mac","host_label":"Mac",
        "bind_tailscale_ip":"100.64.0.10","port":18765
    }))
    .unwrap();
    let gate = PauseGate::new(
        PauseState {
            paused: false,
            pause_epoch: 0,
        },
        &tmp.path().join("data"),
        now_epoch_ms(),
    )
    .unwrap();
    let inbox = InboxEngine::new(tmp.path().join("inbox")).unwrap();
    let router = MeshRouter::new(cfg, MeshStore::open_in_memory().unwrap(), gate, inbox).unwrap();
    let dest = Arc::new(SimulatedAdapter::new("mac", ClientKind::Codex));
    dest.add_session("owner", SessionState::Running, None);
    router.register_adapter(dest.clone());
    (tmp, router, dest)
}

fn request(from: &str) -> Value {
    json!({"action":"mesh_send","caller":{
        "host":"mac","client":"codex","session_id":from,"host_instance_id":"test-instance",
        "evidence_source":"simulated","verified_at_ms":now_epoch_ms()
    },"to":"mac/codex/owner","text":"synthetic update"})
}

#[tokio::test]
async fn eight_local_senders_do_not_enqueue_34_independent_turns() {
    let (_dir, router, dest) = fixture();
    let mut notices = 0;
    for (sender, count) in [11, 5, 4, 4, 3, 3, 2, 2].into_iter().enumerate() {
        for order in 0..count {
            let mut req = request(&format!("worker-{sender}"));
            req["text"] = json!(format!("synthetic update #{order}"));
            let answer = router.dispatch_ipc_role(IpcRole::Mcp, req).await;
            if answer["ok"] == false
                && answer["code"] == "NATIVE_PREFERRED"
                && answer.get("receipt").is_none()
            {
                notices += 1;
            }
        }
    }
    assert_eq!(dest.delivered_prompts().len(), 0);
    assert_eq!(notices, 34);
}

fn fallback(key: &str) -> Value {
    let mut req = request("worker");
    req["local_codex_fallback"] = json!(true);
    req["idempotency_key"] = json!(key);
    req
}

async fn send(r: &MeshRouter, req: Value) -> Value {
    r.dispatch_ipc_role(IpcRole::Mcp, req).await
}

#[tokio::test]
async fn local_alias_and_steer_cannot_turn_a_hint_into_delivery() {
    let (_dir, router, dest) = fixture();
    for mode in ["queue", "steer"] {
        let mut local = request("worker");
        local["caller"]["host"] = json!("local");
        local["delivery"] = json!(mode);
        local["require_reply"] = json!(true);
        local["idempotency_key"] = json!("record-1");
        let answer = send(&router, local).await;
        assert_eq!(answer["code"], "NATIVE_PREFERRED");
        assert_eq!(answer["submitted"], false);
        assert_eq!(answer["retryable"], false);
        assert!(answer.get("receipt").is_none());
        assert!(!answer.to_string().contains("synthetic update"));
    }
    let mut wrong = request("worker");
    wrong["caller"]["host"] = json!("win");
    let err = send(&router, wrong).await;
    assert!(err["error"]
        .as_str()
        .unwrap()
        .contains("caller host mismatch"));
    assert_eq!(
        send(&router, json!({"action":"mesh_send"})).await["code"],
        "CALLER_UNIDENTIFIED"
    );
    assert!(dest.delivered_prompts().is_empty());
}

#[tokio::test]
async fn no_automatic_fallback_or_unkeyed_exception() {
    let (_dir, router, dest) = fixture();
    for (field, bad) in [
        ("local_codex_fallback", json!(1)),
        ("local_codex_fallback", json!("true")),
        ("local_codex_fallback", Value::Null),
        ("delivery", json!("steer")),
        ("delivery", json!("other")),
        ("idempotency_key", Value::Null),
        ("idempotency_key", json!("   ")),
        ("idempotency_key", json!("a".repeat(129))),
        ("to", json!("win/codex/owner")),
        ("to", json!("mac/claude/owner")),
    ] {
        let mut req = fallback("handoff");
        req[field] = bad;
        let answer = send(&router, req).await;
        assert_eq!(answer["ok"], false);
        assert!(answer.get("receipt").is_none());
    }
    assert!(dest.delivered_prompts().is_empty());
}

#[tokio::test]
async fn no_charge_for_suppressed_calls_and_other_clients_still_work() {
    let (_dir, router, dest) = fixture();
    let other = Arc::new(SimulatedAdapter::new("mac", ClientKind::Claude));
    other.add_session("reader", SessionState::Idle, None);
    router.register_adapter(other.clone());
    for _ in 0..40 {
        assert_eq!(
            send(&router, request("worker")).await["code"],
            "NATIVE_PREFERRED"
        );
    }
    let mut req = request("worker");
    req["to"] = json!("mac/claude/reader");
    assert_eq!(send(&router, req).await["receipt"]["state"], "queued");
    assert_eq!(other.delivered_prompts().len(), 1);
    let mut other_req = request("reader");
    other_req["caller"]["client"] = json!("antigravity");
    assert_eq!(send(&router, other_req).await["receipt"]["state"], "queued");
    assert_eq!(dest.delivered_prompts().len(), 1);
}

#[tokio::test]
async fn deliberate_fallback_is_idempotent_and_reply_stays_authorized() {
    let (_dir, router, dest) = fixture();
    dest.add_session("worker", SessionState::Idle, None);
    let req = fallback("handoff");
    let first = send(&router, req.clone()).await;
    let receipt = &first["receipt"];
    assert_eq!(receipt["state"], "queued");
    let id = receipt["msg_id"].as_str().unwrap();
    // The same committed intent can be looked up without requesting a new submission.
    let mut lookup = req.clone();
    lookup
        .as_object_mut()
        .unwrap()
        .remove("local_codex_fallback");
    assert_eq!(send(&router, lookup.clone()).await, first);
    assert_eq!(send(&router, req).await, first);
    lookup["text"] = json!("changed");
    assert!(send(&router, lookup.clone()).await["error"]
        .as_str()
        .unwrap()
        .contains("idempotency conflict"));
    lookup["caller"]["session_id"] = json!("another");
    assert_eq!(send(&router, lookup).await["code"], "NATIVE_PREFERRED");
    assert_eq!(dest.delivered_prompts().len(), 1);
    let mut reply = json!({"action":"mesh_reply","reply_to":id,"caller":request("other")["caller"],"text":"review done"});
    assert_eq!(send(&router, reply.clone()).await["ok"], false);
    reply["caller"] = request("owner")["caller"].clone();
    assert_eq!(send(&router, reply).await["receipt"]["state"], "queued");
    assert_eq!(dest.delivered_prompts()[1].0, "worker");
}

#[tokio::test]
async fn no_replay_of_uncertain_and_no_dispatch_while_paused() {
    let (_dir, router, dest) = fixture();
    dest.set_force_uncertain(true);
    let req = fallback("one");
    let first = send(&router, req.clone()).await;
    assert_eq!(first["receipt"]["state"], "uncertain");
    dest.set_force_uncertain(false);
    let mut lookup = req;
    lookup["local_codex_fallback"] = json!(false);
    assert_eq!(send(&router, lookup.clone()).await, first);
    assert!(
        router
            .pause_gate()
            .pause(router.store(), now_epoch_ms())
            .await
            .paused
    );
    assert_eq!(send(&router, lookup).await, first);
    assert_eq!(
        send(&router, fallback("different")).await["code"],
        "SEND_FAILED"
    );
    assert!(dest.delivered_prompts().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn concurrent_same_intent_submits_only_once() {
    let (_dir, router, dest) = fixture();
    let router = Arc::new(router);
    let mut calls = tokio::task::JoinSet::new();
    for _ in 0..24 {
        let r = router.clone();
        calls.spawn(async move { send(&r, fallback("one-request")).await });
    }
    let mut ids = std::collections::BTreeSet::new();
    while let Some(result) = calls.join_next().await {
        let answer = result.unwrap();
        assert_eq!(answer["ok"], true);
        ids.insert(answer["receipt"]["msg_id"].as_str().unwrap().to_string());
    }
    assert_eq!(ids.len(), 1);
    assert_eq!(dest.delivered_prompts().len(), 1);
}

#[test]
fn mcp_explains_native_first_without_inventing_a_delivery() {
    let schema = mesh_core::static_tool_definitions();
    let tools = schema["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 6);
    let send = tools.iter().find(|v| v["name"] == "mesh_send").unwrap();
    let option = &send["inputSchema"]["properties"]["local_codex_fallback"];
    assert_eq!(option["type"], "boolean");
    assert_eq!(option["default"], false);
    assert!(mesh_core::mcp::MCP_SERVER_INSTRUCTIONS.contains("NATIVE_PREFERRED"));
}
