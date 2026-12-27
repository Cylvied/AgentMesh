//! Exercise the actual binary, never a reimplemented command dispatcher.
use mesh_platform::{ensure_private_dir, resolve_local_dir_for_config, IpcHandler, LocalIpcServer};
use mesh_protocol::project::{id, CHANNEL, VERSION};
use serde_json::{json, Value};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::Arc;

fn profile() -> (tempfile::TempDir, PathBuf) {
    let d = tempfile::tempdir().unwrap();
    let data = PathBuf::from(resolve_local_dir_for_config(d.path()).unwrap()).join("p");
    ensure_private_dir(&data).unwrap();
    (d, data)
}

fn binary(data: &Path, args: &[&str], input: &str) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_agent-mesh"))
        .arg("--data-dir")
        .arg(data)
        .args(args)
        .stdin(Stdio::piped())
        .stderr(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    if !input.is_empty() {
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();
    }
    child.wait_with_output().unwrap()
}

#[test]
fn ordinary_mcp_and_hook_work_without_enabling_projects() {
    let (_d, data) = profile();
    let args = ["mcp", "--client=codex"];
    let req = json!({"jsonrpc":"2.0","id":1,"method":"tools/list"});
    let fake = json!({"jsonrpc":"2.0","id":2,"method":"tools/call",
        "params":{"name":"mesh_project_designate","arguments":{"role":"user"}}});
    let output = binary(&data, &args, &format!("{req}\n{fake}\n"));
    assert!(output.status.success());
    let results = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(results.len(), 2);
    assert_eq!(results[0]["result"]["tools"].as_array().unwrap().len(), 6);
    assert_eq!(results[0]["result"], mesh_core::static_tool_definitions());
    assert_eq!(results[1]["error"]["code"], -32602);
    assert!(binary(&data, &["hook", "codex", "stop"], "{}\n")
        .status
        .success());
    assert_eq!(std::fs::read_dir(data).unwrap().count(), 0);
}
#[test]
fn missing_project_invalid_options_and_headless_never_start_a_writer() {
    let (_d, data) = profile();
    for args in [
        &["projects", "--project", "p"][..],
        &["projects", "--project", "p", "--designate", "somebody"],
        &["run", "--project", "p", "--review-commit", "HEAD"],
        &["daemon", "--project", "p"],
        &["project-station", "p", "--appoint"],
        &["project-station", "p", "--check-codex", "--activate"],
        &["project-handoff", "--project", "p", "--handover"],
        &["project-handoff", "--project", "p", "--approve"],
        &["project-handoff", "--project", "p", "--resume", "thread"],
        &["project-status", "p", "--revoke"],
        &["project-status", "p"],
    ] {
        let result = binary(&data, args, "");
        assert!(!result.status.success(), "{args:?}");
        assert!(result.stdout.is_empty());
        assert!(!String::from_utf8_lossy(&result.stderr).contains(data.to_str().unwrap()));
    }
    assert!(!data.join("state.sqlite").exists());
    assert!(!data.join("runtime-state.json").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_receipt_and_export_use_read_only_project_channel() {
    let (_d, data) = profile();
    let project = id();
    let op = id();
    let p = project.clone();
    let n = op.clone();
    let handler: IpcHandler = Arc::new(move |req| {
        let v = json!({"project":p,"revision":3,"term":1,"permissions":2});
        let query = &req["read"];
        let result = match query["kind"].as_str() {
            Some("status") => json!({"project":v,"pending":1}),
            Some("pending")
                if query["project"] == p && query["revision"] == 3 && query["offset"] == 0 =>
            {
                json!({"project":v,"offset":0,"items":[{"number":1,"commit":"a".repeat(40),"seen":true}]})
            }
            Some("receipt") if query["project"] == p && query["operation"] == n => {
                json!({"historical":{"operation":n,"action":"submit","effective":v}})
            }
            _ => Value::Null,
        };
        let valid = !result.is_null() && req["folder"] == "p" && req["version"] == VERSION;
        Box::pin(async move { json!({"version":VERSION,"ok":valid,"result":result}) })
    });
    let mut service = LocalIpcServer::start(&data, CHANNEL, handler).unwrap();
    let output = binary(&data, &["project-status", "p", "--export"], "");
    assert!(output.status.success());
    let handback: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(handback["pending_review"][0]["seen"], true);
    assert_eq!(handback["accepted"], false);
    let output = binary(
        &data,
        &["project-status", "p", "--receipt", &project, &op],
        "",
    );
    assert!(output.status.success());
    let receipt: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(receipt["historical"]["operation"], op);
    assert!(
        !binary(&data, &["project-status", "p", "--receipt", &id(), &op], "")
            .status
            .success()
    );
    service.stop();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pairing_template_has_no_credentials_and_does_not_grant_access() {
    let (_d, data) = profile();
    let project = id();
    let history = mesh_protocol::sha256_hex(id().as_bytes());
    let secret = mesh_protocol::sha256_hex(id().as_bytes());
    let cfg = json!({"version":1,"host":"alpha","host_label":"Local","bind_tailscale_ip":"100.64.0.1","port":17481,
        "self_node_id":"node-a","peers":{"beta":{"ip":"100.64.0.2","port":17482,"node_id":"node-b","shared_key_hex":secret}}});
    mesh_platform::write_private_atomic(
        &data.join("config.json"),
        &serde_json::to_vec(&cfg).unwrap(),
    )
    .unwrap();
    let result = json!({"project":{"project":project,"revision":9000},"history":history,"last":{"operation":id()}});
    let handler: IpcHandler = Arc::new(move |req| {
        let status = json!({"version":1,"ok":req["read"]["kind"]=="status","result":result});
        Box::pin(async move { status })
    });
    let mut server = LocalIpcServer::start(&data, CHANNEL, handler).unwrap();
    let run = |host: &str, epoch: &str| {
        binary(
            &data,
            &["project-status", "demo", "--view-template", host, epoch],
            "",
        )
    };
    let output = run("beta", "7");
    assert!(output.status.success());
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        value,
        json!({"grant":{"version":1,"project":project,"history":history,"source":"alpha","reader":"beta","epoch":7,
        "scope":"primary-pause-reviews-v1"},"reader_node":"node-b","source_node":"node-a"})
    );
    assert!(!value.to_string().contains(&secret));
    assert!(!run("beta", "0").status.success());
    assert!(!run("unknown", "7").status.success());
    assert!(!data.join("project-view.json").exists());
    assert!(!data.join("project-view-v1").exists());
    server.stop();
}

#[test]
fn isolated_mirror_initializes_a_new_profile_and_never_starts_a_writer() {
    let (_d, parent) = profile();
    let data = parent.join("reader");
    let args = ["project-mirror", "--init", data.to_str().unwrap()];
    assert!(binary(&parent, &args, "").status.success());
    assert_eq!(std::fs::read_dir(&data).unwrap().count(), 0);
    assert!(!binary(&parent, &args, "").status.success());
    assert!(
        !binary(&parent, &["project-mirror", "--init", "relative"], "")
            .status
            .success()
    );
    for bad in [
        &["project-mirror", "--designate"][..],
        &["project-mirror", "--once", "--start"],
        &["mirror-status", "--page", "invalid", "0"],
        &["mirror-status", "--seen", "1"],
        &["mirror-status", "--revoke"],
        &["mirror-status", "--export"],
        &["project-mirror", "--once"],
        &["mirror-status"],
    ] {
        let result = binary(&data, bad, "");
        assert!(!result.status.success());
        assert!(result.stdout.is_empty());
    }
    let cfg = json!({"version":1,"host":"beta","host_label":"Reader","bind_tailscale_ip":"100.64.0.2","port":17482,
        "self_node_id":"node-b","peers":{"alpha":{"ip":"100.64.0.1","port":17481,"node_id":"node-a","shared_key_hex":mesh_protocol::sha256_hex(id().as_bytes())}}});
    let permission = json!({"source_node":"node-a","reader_node":"node-b","grant":{"version":1,
        "scope":"primary-pause-reviews-v1","project":id(),"history":"a".repeat(64),"source":"alpha","reader":"beta","epoch":1}});
    for (name, body) in [
        ("config.json", cfg),
        ("project-view.json", permission),
        (
            "runtime-state.json",
            json!({"paused":true,"pause_epoch":1,"updated_at_ms":1}),
        ),
    ] {
        mesh_platform::write_private_atomic(&data.join(name), &serde_json::to_vec(&body).unwrap())
            .unwrap();
    }
    let result = binary(&data, &["project-mirror", "--once"], "");
    assert!(!result.status.success() && result.stdout.is_empty());
    assert!(data.join("project-view-v1").join("view.head").is_file());
    assert!(!data.join("state.sqlite").exists());
    assert!(!data.join("inbox").exists());
    assert!(!data.join("logs").exists());
    assert!(!binary(&data, &["mirror-status"], "").status.success());
    assert!(!binary(&data, &["projects", "--project", "demo"], "")
        .status
        .success());
}

#[test]
fn a_management_profile_cannot_be_opened_as_a_general_listener() {
    let (_d, data) = profile();
    let config = json!({"version":1,"host":"alpha","host_label":"Alpha",
        "port":17480,"bind_tailscale_ip":"100.64.1.1","allow_start_session":true});
    mesh_platform::write_private_atomic(
        &data.join("config.json"),
        &serde_json::to_vec(&config).unwrap(),
    )
    .unwrap();
    mesh_platform::write_private_atomic(&data.join(mesh_protocol::handoff::FILE), b"{}").unwrap();
    assert!(mesh_platform::load_verified_config(&data.join("config.json")).is_ok());
    let out = binary(&data, &["daemon"], "");
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("project-handoff"));
    assert!(!data.join("state.sqlite").exists());
    assert!(!data.join("runtime-state.json").exists());
}
