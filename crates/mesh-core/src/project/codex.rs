//! A dedicated local app-server pipe for a *new*, empty Codex thread.
//! The driver has no prompt, turn, queue, resume, tool or approval operation.
use super::{Admission, Live};
use mesh_platform::{
    is_process_alive, process_identity_for_pid,
    project::{codex_command, SessionHome},
    ChildProcessGuard, ProcessIdentity,
};
use mesh_protocol::{
    project::{id, valid_id, Owner},
    sha256_hex,
};
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, SyncSender};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::{Duration, Instant};

const LIMIT: u64 = 1024 * 1024;
const HOLD: Duration = Duration::from_millis(800);
const START: Duration = Duration::from_secs(15);
type Result<T> = std::result::Result<T, ()>;
type Request = (Value, SyncSender<Result<Value>>);

struct Pipe {
    child: Child,
    _guard: ChildProcessGuard,
    _home: SessionHome,
    identity: ProcessIdentity,
    requests: SyncSender<Request>,
    cancelled: Option<Arc<AtomicBool>>,
    seq: u64,
}
impl Drop for Pipe {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub(super) fn exchange(
    input: &mut impl BufRead,
    out: &mut impl Write,
    request: &Value,
) -> Result<Value> {
    checked_exchange(input, out, request, |_| true)
}

// The empty management pipe has no send path. The worker additionally
// checks every intervening notification before it can spend a turn.
pub(super) fn checked_exchange(
    input: &mut impl BufRead,
    out: &mut impl Write,
    request: &Value,
    mut accept: impl FnMut(&Value) -> bool,
) -> Result<Value> {
    serde_json::to_writer(&mut *out, request).map_err(|_| ())?;
    out.write_all(b"\n")
        .and_then(|_| out.flush())
        .map_err(|_| ())?;
    let Some(id) = request.get("id") else {
        return Ok(Value::Null);
    };
    for _ in 0..128 {
        let mut buf = Vec::new();
        input
            .by_ref()
            .take(LIMIT + 1)
            .read_until(b'\n', &mut buf)
            .map_err(|_| ())?;
        if buf.len() as u64 > LIMIT || buf.last() != Some(&b'\n') {
            return Err(());
        }
        let response: Value = serde_json::from_slice(&buf).map_err(|_| ())?;
        if response.get("method").is_some() {
            if response.get("id").is_some() || !accept(&response) {
                return Err(());
            } // Not an approval surface.
            continue;
        }
        if response.get("id") != Some(id) || response.get("error").is_some() {
            return Err(());
        }
        return response.get("result").cloned().ok_or(());
    }
    Err(())
}

impl Pipe {
    fn open(mut command: Command, cwd: &Path, home: SessionHome) -> Result<Self> {
        let guard = ChildProcessGuard::new().map_err(|_| ())?;
        let mut child = command
            .current_dir(cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|_| ())?;
        let (requests, rx) = mpsc::sync_channel::<Request>(1);
        let setup = (|| {
            guard.attach_pid(child.id()).map_err(|_| ())?;
            let identity = process_identity_for_pid(child.id())
                .filter(|p| p.birth_ts_ns > 0)
                .ok_or(())?;
            let mut output = child.stdin.take().ok_or(())?;
            let mut input = BufReader::new(child.stdout.take().ok_or(())?);
            std::thread::Builder::new()
                .name("mesh-project-stdio".into())
                .spawn(move || {
                    while let Ok((request, result)) = rx.recv() {
                        let answer = exchange(&mut input, &mut output, &request);
                        let failed = answer.is_err();
                        if result.try_send(answer).is_err() || failed {
                            break;
                        }
                    }
                })
                .map_err(|_| ())?;
            Ok(identity)
        })();
        match setup {
            Ok(identity) => Ok(Self {
                child,
                _guard: guard,
                _home: home,
                identity,
                requests,
                seq: 0,
                cancelled: None,
            }),
            Err(()) => {
                let _ = child.kill();
                let _ = child.wait();
                Err(())
            }
        }
    }
    fn alive(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None)) && is_process_alive(&self.identity)
    }
    fn call(&mut self, method: &str, params: Value, deadline: Instant) -> Result<Value> {
        if !self.alive() || Instant::now() >= deadline {
            return Err(());
        }
        let mut req = json!({"jsonrpc":"2.0","method":method});
        if method != "initialized" {
            self.seq += 1;
            req["id"] = json!(self.seq);
            req["params"] = params;
        }
        let (tx, rx) = mpsc::sync_channel(1);
        self.requests.try_send((req, tx)).map_err(|_| ())?;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero()
                || self
                    .cancelled
                    .as_ref()
                    .is_some_and(|a| a.load(Ordering::SeqCst))
            {
                return Err(());
            }
            match rx.recv_timeout(left.min(Duration::from_millis(60))) {
                Ok(v) => return v,
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(_) => return Err(()),
            }
        }
    }
}

pub(super) fn same_dir(value: &Value, expected: &Path) -> bool {
    value.as_str().is_some_and(|raw| {
        Path::new(raw).is_absolute() &&
        matches!((Path::new(raw).canonicalize(),expected.canonicalize()),(Ok(a),Ok(b)) if a==b)
    })
}
pub(super) struct Identity {
    pub(super) thread: String,
    session: String,
    pub(super) cwd: PathBuf,
    pub(super) owner: Owner,
}
impl Identity {
    pub(super) fn from_start(
        start: &Value,
        cwd: PathBuf,
        device: &str,
        process: &ProcessIdentity,
    ) -> Result<Self> {
        let t = &start["thread"];
        let thread = t["id"]
            .as_str()
            .filter(|v| valid_id(v))
            .ok_or(())?
            .to_owned();
        let session = t["sessionId"]
            .as_str()
            .filter(|v| valid_id(v))
            .ok_or(())?
            .to_owned();
        if start["modelProvider"] != "openai"
            || start["sandbox"]["type"] != "readOnly"
            || start["approvalPolicy"] != "on-request"
            || start["isolatedDynamicTools"] != true
            || start["instructionSources"] != json!([])
            || !same_dir(&start["cwd"], &cwd)
        {
            return Err(());
        }
        let channel = id();
        let owner = Owner {
            thread: sha256_hex(format!("codex/{device}/{thread}").as_bytes()),
            instance: sha256_hex(
                format!(
                    "pipe/{device}/{}/{}/{thread}/{session}/{channel}",
                    process.pid, process.birth_ts_ns
                )
                .as_bytes(),
            ),
        };
        let proof = Self {
            thread,
            session,
            cwd,
            owner,
        };
        if !proof.matches(t) {
            return Err(());
        }
        Ok(proof)
    }
    pub(super) fn matches(&self, t: &Value) -> bool {
        t["id"] == self.thread
            && t["sessionId"] == self.session
            && t["ephemeral"] == true
            && t["modelProvider"] == "openai"
            && t["turns"] == json!([])
            && t["forkedFromId"].is_null()
            && t["parentThreadId"].is_null()
            && same_dir(&t["cwd"], &self.cwd)
    }
}

struct Dedicated {
    pipe: Pipe,
    identity: Identity,
}
impl Dedicated {
    fn verify_now(&mut self) -> Result<()> {
        let deadline = Instant::now() + HOLD;
        let check = self.pipe.call(
            "thread/read",
            json!({"threadId":self.identity.thread,"includeTurns":false}),
            deadline,
        )?;
        let thread = &check["thread"];
        if !self.identity.matches(thread) || thread["status"]["type"] != "idle" {
            return Err(());
        }
        let list = self.pipe.call("thread/loaded/list", json!({}), deadline)?;
        if list["data"] != json!([self.identity.thread])
            || !list["nextCursor"].is_null()
            || !self.pipe.alive()
        {
            return Err(());
        }
        Ok(())
    }
}
impl Live for Dedicated {
    fn owner(&self) -> Owner {
        self.identity.owner.clone()
    }
    fn verify(&mut self) -> bool {
        self.verify_now().is_ok()
    }
    fn alive(&mut self) -> bool {
        self.pipe.alive()
    }
}

// The isolated host uses the process directory. Do not pass a second cwd or
// implicit instruction defaults. Both response paths are verified independently.
fn empty_thread_params() -> Value {
    json!({
        "ephemeral":true,"sandbox":"read-only","approvalPolicy":"on-request",
        "environments":[],"selectedCapabilityRoots":[],"isolatedDynamicTools":true,"dynamicTools":[],
        "allowProviderModelFallback":false,"modelProvider":"openai",
        "baseInstructions":"This empty session is reserved for local identity verification. Do not take actions.",
        "developerInstructions":"Remain idle. Do not access files, use tools, start work or send messages."
    })
}

/// This is the sole production adapter. No PATH search, credential forwarding, tools,
/// existing thread selection, or external caller-provided binary/arguments.
pub(super) fn prepare(
    cwd: PathBuf,
    home: SessionHome,
    device: String,
    permit: Admission,
) -> std::result::Result<Box<dyn Live>, &'static str> {
    let mut command = codex_command().ok_or("未找到受支持的本机 Codex 应用")?;
    command.env_clear();
    for k in [
        "SystemRoot",
        "WINDIR",
        "TEMP",
        "TMP",
        "TMPDIR",
        "LANG",
        "LC_ALL",
        "PATHEXT",
    ] {
        if let Some(v) = std::env::var_os(k) {
            command.env(k, v);
        }
    }
    let root = home.path().to_owned();
    for k in [
        "CODEX_HOME",
        "HOME",
        "USERPROFILE",
        "LOCALAPPDATA",
        "APPDATA",
    ] {
        command.env(k, &root);
    }
    command
        .args([
            "app-server",
            "--stdio",
            "--forced-login-method",
            "chatgpt",
            "--log-dir",
        ])
        .arg(&root);
    for name in [
        "apps",
        "memories",
        "external_agent_memory_import",
        "multi_agent",
        "shell_tool",
        "unified_exec",
        "shell_snapshot",
    ] {
        command.args(["--disable", name]);
    }
    command.args(["-c", "web_search=\"disabled\""]);
    let deadline = Instant::now() + START;
    if !permit.active() {
        return Err("启动许可已变更");
    }
    let mut pipe = Pipe::open(command, &cwd, home).map_err(|_| "无法启动专属 Codex 进程")?;
    pipe.cancelled = Some(permit.cancelled.clone());
    let initialized=pipe.call("initialize",json!({
        "clientInfo":{"name":"agent_mesh_local","version":env!("CARGO_PKG_VERSION"),"title":"AgentMesh local projects"},
        "capabilities":{"experimentalApi":true}
    }),deadline).map_err(|_|"Codex 初始化未完成")?;
    if !same_dir(&initialized["codexHome"], &root) {
        return Err("Codex 私有目录不匹配");
    }
    pipe.call("initialized", Value::Null, deadline)
        .map_err(|_| "Codex 初始化中断")?;
    if !permit.active() {
        return Err("会话许可已变更");
    }
    let res = pipe
        .call("thread/start", empty_thread_params(), deadline)
        .map_err(|_| "Codex 未确认创建空会话")?;
    let identity = Identity::from_start(&res, cwd, &device, &pipe.identity)
        .map_err(|_| "未能确认空会话的只读范围")?;
    let mut live = Dedicated { pipe, identity };
    live.verify_now().map_err(|_| "未能复核新线程与运行实例")?;
    if !permit.active() {
        return Err("会话许可已变更");
    }
    live.pipe.cancelled = None;
    Ok(Box::new(live))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;
    #[test]
    fn isolated_empty_thread_request_includes_both_instructions_and_no_tools() {
        let params = empty_thread_params();
        let request = json!({"jsonrpc":"2.0","id":1,"method":"thread/start","params":params});
        let mut wire = Vec::new();
        exchange(
            &mut Cursor::new("{\"id\":1,\"result\":{}}\n"),
            &mut wire,
            &request,
        )
        .unwrap();
        let frame: Value = serde_json::from_slice(&wire).unwrap();
        let p = &frame["params"];
        for k in ["baseInstructions", "developerInstructions"] {
            assert!(
                p[k].as_str().is_some_and(|s| !s.trim().is_empty()),
                "missing {k}"
            );
        }
        assert_eq!(frame["method"], "thread/start");
        assert_eq!(p["ephemeral"], true);
        assert_eq!(p["sandbox"], "read-only");
        assert_eq!(p["approvalPolicy"], "on-request");
        assert_eq!(p["modelProvider"], "openai");
        assert_eq!(p["allowProviderModelFallback"], false);
        assert_eq!(p["isolatedDynamicTools"], true);
        for k in ["environments", "selectedCapabilityRoots", "dynamicTools"] {
            assert_eq!(p[k], json!([]));
        }
        for k in [
            "threadId",
            "input",
            "prompt",
            "permissions",
            "config",
            "cwd",
        ] {
            assert!(p.get(k).is_none());
        }
    }

    #[test]
    fn only_the_exact_fresh_thread_is_eligible() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path();
        let proc = ProcessIdentity {
            pid: 1,
            birth_ts_ns: 2,
        };
        let thread = id();
        let mut start = json!({
            "cwd":p,"modelProvider":"openai","sandbox":{"type":"readOnly"},"approvalPolicy":"on-request",
            "instructionSources":[],"isolatedDynamicTools":true,
            "thread":{"id":thread,"sessionId":id(),"ephemeral":true,"turns":[],"cwd":p,
                "modelProvider":"openai","name":"same-title"}
        });
        let identity = Identity::from_start(&start, p.to_owned(), "device", &proc).unwrap();
        let second = Identity::from_start(&start, p.to_owned(), "device", &proc).unwrap();
        assert_eq!(identity.owner.thread, second.owner.thread);
        assert_ne!(identity.owner.instance, second.owner.instance);
        for (k, v) in [
            ("id", json!(id())),
            ("sessionId", json!(id())),
            ("turns", json!([{}])),
            ("ephemeral", json!(false)),
            ("parentThreadId", json!(id())),
            ("cwd", json!(p.join("absent"))),
        ] {
            let mut t = start["thread"].clone();
            t[k] = v;
            assert!(!identity.matches(&t));
        }
        start["instructionSources"] = json!(["external"]);
        assert!(Identity::from_start(&start, p.to_owned(), "device", &proc).is_err());
    }
    #[test]
    fn framed_pipe_rejects_truncation_mismatch_or_approval_without_answering() {
        let req = json!({"id":1,"method":"thread/read"});
        for input in [
            r#"{"id":1,"result":{}}"#.to_string(),
            "{\"id\":2,\"result\":{}}\n".into(),
            "{\"id\":1,\"method\":\"approval\"}\n".into(),
            "a".repeat(LIMIT as usize + 8),
        ] {
            let mut output = Vec::new();
            assert!(exchange(&mut Cursor::new(input), &mut output, &req).is_err());
            assert_eq!(output, format!("{req}\n").as_bytes());
        }
        let mut data = Cursor::new("{\"method\":\"thread/started\"}\n{\"id\":1,\"result\":42}\n");
        assert_eq!(exchange(&mut data, &mut Vec::new(), &req), Ok(json!(42)));
    }
}
