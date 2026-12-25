use std::io::{Read, Write};
use std::process::{Command, Stdio};
use std::sync::Once;
use std::time::{Duration, Instant};

static WARMUP: Once = Once::new();

fn ensure_binary_scanned(bin: &str) {
    // Run `--help` once so first-launch OS binary scanning (macOS AMFI / Windows Defender)
    // on a freshly linked debug executable does not skew hook runtime measurements.
    WARMUP.call_once(|| {
        let _ = Command::new(bin)
            .arg("--help")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    });
}

/// Verifies §2.2 & Phase 0 S05 contract:
/// `agent-mesh hook antigravity stop` with UNCLOSED stdin and OFFLINE daemon MUST exit 0
/// within <= 800ms and emit `{"decision":"stop"}` on stdout.
#[test]
fn hook_exits_zero_under_800ms_with_unclosed_stdin_and_offline_daemon() {
    let td = tempfile::tempdir().unwrap();
    let bin = env!("CARGO_BIN_EXE_agent-mesh");
    ensure_binary_scanned(bin);

    let start = Instant::now();
    let mut child = Command::new(bin)
        .args([
            "--data-dir",
            td.path().to_str().unwrap(),
            "hook",
            "antigravity",
            "stop",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn agent-mesh hook");

    // Intentionally KEEP stdin handle open without writing or closing EOF!
    let _kept_open_stdin = child.stdin.take();

    let status = child.wait().expect("wait for hook");
    let elapsed = start.elapsed();

    let mut stdout = String::new();
    if let Some(mut out) = child.stdout.take() {
        let _ = out.read_to_string(&mut stdout);
    }

    assert!(status.success(), "hook must always exit 0, got {status}");
    assert!(
        elapsed <= Duration::from_millis(800),
        "hook exceeded 800ms hard cap: {elapsed:?}"
    );
    assert!(
        stdout.contains("{\"decision\":\"stop\"}"),
        "expected antigravity stop json on stdout, got: {stdout:?}"
    );
}

#[test]
fn hook_parses_json_without_eof_and_exits_fast() {
    let td = tempfile::tempdir().unwrap();
    let bin = env!("CARGO_BIN_EXE_agent-mesh");
    ensure_binary_scanned(bin);

    let start = Instant::now();
    let mut child = Command::new(bin)
        .args([
            "--data-dir",
            td.path().to_str().unwrap(),
            "hook",
            "antigravity",
            "stop",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn agent-mesh hook");

    let mut stdin = child.stdin.take().unwrap();
    stdin
        .write_all(br#"{"fullyIdle":true,"terminationReason":"NO_TOOL_CALL","conversation_id":"c1"}"#)
        .unwrap();
    stdin.flush().unwrap();
    // Intentionally keep `stdin` open without EOF!

    let status = child.wait().expect("wait for hook");
    let elapsed = start.elapsed();
    drop(stdin);

    assert!(status.success());
    assert!(
        elapsed <= Duration::from_millis(800),
        "hook with open JSON stdin exceeded 800ms: {elapsed:?}"
    );
}

#[test]
fn codex_stop_and_post_tool_use_hooks_exit_zero_fast() {
    let td = tempfile::tempdir().unwrap();
    let bin = env!("CARGO_BIN_EXE_agent-mesh");
    ensure_binary_scanned(bin);

    for (event, body) in [
        (
            "Stop",
            br#"{"thread_id":"thr-1","turn_id":"t-1","stop_hook_active":false,"reason":"completed"}"#.as_slice(),
        ),
        (
            "PostToolUse",
            br#"{"thread_id":"thr-1","tool_use_id":"tool-9"}"#.as_slice(),
        ),
    ] {
        let start = Instant::now();
        let mut child = Command::new(bin)
            .args([
                "--data-dir",
                td.path().to_str().unwrap(),
                "hook",
                "codex",
                event,
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn codex hook");
        {
            let mut stdin = child.stdin.take().unwrap();
            stdin.write_all(body).unwrap();
            stdin.flush().unwrap();
        }
        let status = child.wait().expect("wait for codex hook");
        let elapsed = start.elapsed();
        assert!(status.success(), "codex {event} hook must exit 0");
        assert!(
            elapsed <= Duration::from_millis(800),
            "codex {event} hook exceeded 800ms: {elapsed:?}"
        );
    }
}
