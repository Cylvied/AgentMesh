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
