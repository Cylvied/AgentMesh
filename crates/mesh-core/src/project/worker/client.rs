use super::{answer, Admission, Checklist, Host, Prepared, SessionHome, Summary, Ticket, MODEL};
use crate::project::codex::{checked_exchange, exchange, same_dir, Identity};
use mesh_platform::{
    is_process_alive, process_identity_for_pid, project::codex_command, ChildProcessGuard,
    ProcessIdentity,
};
use mesh_protocol::{project::id, sha256_hex};
use serde_json::{json, Value};
use std::{
    io::{BufReader, Read, Write},
    path::Path,
    process::{Child, Command, Stdio},
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, SyncSender},
    },
    time::{Duration, Instant},
};

const PREPARE: Duration = Duration::from_secs(50);
const TURN: Duration = Duration::from_secs(180);
const IDLE: Duration = Duration::from_secs(600);
const FAILED: &str = "专属执行会话不可用，未发送任务";
const QUOTA: &str = "无法核实订阅或普通额度，未发送任务";
const SCOPE: &str = "执行会话的只读隔离范围未核实，未发送任务";
type Response = Result<(String, Summary), ()>;

// Use the installed, platform-selected application and its own subscription.
// The application handles sign-in internally. No credential is read, copied,
// piped, or passed in. Never inherit a custom API key, provider or CODEX_HOME.
// The cwd and server log directory are disposable and separate from the
// allowed project. No shell or user-selected program is used.
fn command(root: &Path) -> Option<Command> {
    let mut command = codex_command()?;
    command.env_clear();
    for key in [
        "SystemRoot",
        "WINDIR",
        "TEMP",
        "TMP",
        "TMPDIR",
        "LANG",
        "LC_ALL",
        "PATHEXT",
        "HOME",
        "USERPROFILE",
        "HOMEDRIVE",
        "HOMEPATH",
        "LOCALAPPDATA",
        "APPDATA",
        "ProgramFiles",
        "ProgramData",
        "USERNAME",
        "USER",
        "LOGNAME",
    ] {
        if let Some(v) = std::env::var_os(key) {
            command.env(key, v);
        }
    }
    command
        .args([
            "app-server",
            "--stdio",
            "--forced-login-method",
            "chatgpt",
            "--log-dir",
        ])
        .arg(root);
    for feature in [
        "apps",
        "memories",
        "external_agent_memory_import",
        "multi_agent",
        "shell_tool",
        "unified_exec",
        "shell_snapshot",
        "plugins",
        "hooks",
        "image_generation",
    ] {
        command.args(["--disable", feature]);
    }
    command.args([
        "-c",
        "web_search=\"disabled\"",
        "-c",
        "mcp_servers.agent-mesh.enabled=false",
    ]);
    Some(command)
}

fn params() -> Value {
    json!({
        "ephemeral":true, "modelProvider":"openai", "model":MODEL, "serviceTier":"default",
        "allowProviderModelFallback":false, "sandbox":"read-only",
        "approvalPolicy":"on-request", "approvalsReviewer":"user",
        "isolatedDynamicTools":true, "dynamicTools":[], "environments":[], "selectedCapabilityRoots":[],
        "baseInstructions":"Read-only arithmetic exercise. Only use the synthetic numbers in the user message. Do not use tools, files, commands or other threads.",
        "developerInstructions":"No external actions. Respond with the single requested JSON object."
    })
}

fn fixed(start: &Value) -> bool {
    start["model"] == MODEL
        && start["modelProvider"] == "openai"
        && start["approvalsReviewer"] == "user"
        && start["sandbox"]
            .get("networkAccess")
            .is_none_or(|v| v == false)
        && matches!(start["serviceTier"].as_str(), Some("default" | "standard"))
        && start["thread"]["environments"] == json!([])
}

// Keep a transient comparison value to detect a change of account during
// preparation. Only the application reads its sign-in material. This value
// is not part of the host fingerprint, delivery receipt, public status or logs.
fn subscription(user: &Value, snapshot: &Value) -> Option<String> {
    let account = &user["account"];
    let plan = account["planType"].as_str()?;
    if account["type"] != "chatgpt"
        || !matches!(
            plan,
            "plus"
                | "pro"
                | "team"
                | "business"
                | "enterprise"
                | "edu"
                | "prolite"
                | "go"
                | "promax"
        )
        || snapshot["ordinaryUsageAllowed"] != true
    {
        return None;
    }
    let limits = &snapshot["rateLimits"];
    if !limits["rateLimitReachedType"].is_null()
        || (!limits["spendControlReached"].is_null() && limits["spendControlReached"] != false)
        || (!limits["planType"].is_null() && limits["planType"] != plan)
    {
        return None;
    }
    let mut count = 0;
    for name in ["primary", "secondary"] {
        if !limits[name].is_null() {
            let used = limits[name]["usedPercent"].as_f64()?;
            if !(0.0..95.0).contains(&used) {
                return None;
            }
            count += 1;
        }
    }
    let principal = user["userId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .or_else(|| account["email"].as_str().filter(|s| !s.is_empty()))?;
    if count == 0 {
        return None;
    }
    Some(sha256_hex(
        &serde_json::to_vec(&(
            principal,
            plan,
            &snapshot["accountId"],
            &account["workspaceName"],
        ))
        .ok()?,
    ))
}

// includeTurns=false does not prove a new thread has never been used.
// Require a fresh, isolated process and pipe, check every snapshot and
// reject any intervening activity, including a turn that already finished.
fn empty(identity: &Identity, t: &Value) -> bool {
    identity.matches(t)
        && t["status"]["type"] == "idle"
        && t["model"] == MODEL
        && t["environments"] == json!([])
        && t["attachedToThreadId"].is_null()
        && t["path"].is_null()
        && t["preview"] == ""
}

fn quiet(identity: &Identity, method: &str, p: &Value) -> bool {
    if p["threadId"] != identity.thread {
        return false;
    }
    match method {
        "thread/status/changed" => p["status"]["type"] == "idle",
        "thread/settings/updated" => {
            let settings = &p["threadSettings"];
            answer::settings_ok(settings)
                && same_dir(&settings["cwd"], &identity.cwd)
                && settings["environments"] == json!([])
        }
        "thread/readState/changed"
        | "thread/name/updated"
        | "thread/section/changed"
        | "thread/project/updated" => true,
        _ => false,
    }
}

struct Rpc<R, W> {
    input: BufReader<R>,
    output: W,
    seq: u64,
}
impl<R: Read, W: Write> Rpc<R, W> {
    fn call(
        &mut self,
        method: &str,
        params: Value,
        mut allow: impl FnMut(&str, &Value) -> bool,
    ) -> Result<Value, ()> {
        self.seq += 1;
        let request = json!({"jsonrpc":"2.0","id":self.seq,"method":method,"params":params});
        checked_exchange(&mut self.input, &mut self.output, &request, |frame| {
            let Some(name) = frame["method"].as_str() else {
                return false;
            };
            let p = &frame["params"];
            if !p["turnId"].is_null() || !p["turn"].is_null() || !p["item"].is_null() {
                return false;
            }
            match name {
                "configWarning" | "warning" | "remoteControl/status/changed" => true,
                // A rolling delta cannot affirm ordinaryUsageAllowed or
                // the same billing identity. Never erase it with a reply.
                "account/rateLimits/updated" => false,
                _ => allow(name, p),
            }
        })
    }
    fn quota(&mut self, identity: Option<&Identity>) -> Result<String, ()> {
        // During initial discovery the app announces its current mode.
        // Later notifications have no principal to compare, so stop.
        let mut announced = None;
        let user = self.call("account/read", json!({"refreshToken":false}), |name, p| {
            if let Some(thread) = identity {
                return quiet(thread, name, p);
            }
            name == "account/updated"
                && p["authMode"] == "chatgpt"
                && p["planType"].is_string()
                && announced.replace(p["planType"].clone()).is_none()
        })?;
        if announced.is_some_and(|plan| plan != user["account"]["planType"]) {
            return Err(());
        }
        let limits = self.call("account/rateLimits/read", json!({}), |name, p| {
            identity.is_some_and(|thread| quiet(thread, name, p))
        })?;
        subscription(&user, &limits).ok_or(())
    }
    fn idle(&mut self, identity: &Identity, mut expect_start: bool) -> Result<(), ()> {
        let reply = self.call(
            "thread/read",
            json!({"threadId":identity.thread,"includeTurns":false}),
            |name, p| {
                if expect_start && name == "thread/started" {
                    expect_start = false;
                    return empty(identity, &p["thread"]);
                }
                quiet(identity, name, p)
            },
        )?;
        empty(identity, &reply["thread"]).then_some(()).ok_or(())
    }
    fn open(
        &mut self,
        cwd: &Path,
        pid: &ProcessIdentity,
        permit: &Admission,
    ) -> Result<(Identity, String), &'static str> {
        self.call("initialize",json!({
            "clientInfo":{"name":"agent_mesh_checklist","version":env!("CARGO_PKG_VERSION"),"title":"AgentMesh checklist"},
            "capabilities":{"experimentalApi":true}
        }), |_,_| false).map_err(|_|FAILED)?;
        exchange(
            &mut self.input,
            &mut self.output,
            &json!({"jsonrpc":"2.0","method":"initialized"}),
        )
        .map_err(|_| FAILED)?;
        if !permit.active() {
            return Err(FAILED);
        }
        let account = self.quota(None).map_err(|_| QUOTA)?;
        if !permit.active() {
            return Err(FAILED);
        }
        let mut notice = None;
        let start = self
            .call("thread/start", params(), |name, p| {
                name == "thread/started" && notice.replace(p["thread"].clone()).is_none()
            })
            .map_err(|_| SCOPE)?;
        if !fixed(&start) {
            return Err(SCOPE);
        }
        let chosen = Identity::from_start(&start, cwd.to_owned(), &id(), pid).map_err(|_| SCOPE)?;
        if !empty(&chosen, &start["thread"]) || notice.as_ref().is_some_and(|t| !empty(&chosen, t))
        {
            return Err(SCOPE);
        }
        self.idle(&chosen, notice.is_none()).map_err(|_| SCOPE)?;
        if !permit.active() {
            return Err(FAILED);
        }
        Ok((chosen, account))
    }
    fn run(
        mut self,
        pid: &ProcessIdentity,
        identity: Identity,
        account: String,
        list: Checklist,
        pass: Ticket,
    ) -> Response {
        if !pass.valid() || !is_process_alive(pid) || self.quota(Some(&identity))? != account {
            return Err(());
        }
        self.idle(&identity, false)?;
        // Do not reinterpret a prefetched event (or a partial frame)
        // following the final snapshot as a notification from our turn.
        if !self.input.buffer().is_empty() {
            return Err(());
        }
        let params = answer::params(&identity.thread, MODEL, &list).ok_or(())?;
        let seq = self.seq + 1;
        let mut bytes = serde_json::to_vec(
            &json!({"jsonrpc":"2.0","id":seq,"method":"turn/start","params":params}),
        )
        .map_err(|_| ())?;
        bytes.push(b'\n');
        if !is_process_alive(pid) {
            return Err(());
        }
        // Do not put another queue, process launch or account RPC between
        // this test and the single write. Even a short write is uncertain.
        pass.begin()?;
        self.output
            .write_all(&bytes)
            .and_then(|_| self.output.flush())
            .map_err(|_| ())?;
        let (turn, summary) = answer::collect(&mut self.input, seq, &identity.thread, &list)?;
        let stamp = sha256_hex(
            &serde_json::to_vec(&("codex-turn-v4", identity.owner.instance, turn))
                .map_err(|_| ())?,
        );
        Ok((stamp, summary))
    }
}

struct Process {
    child: Child,
    _guard: ChildProcessGuard,
    _home: SessionHome,
}
impl Drop for Process {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

struct Dedicated {
    actor: Process,
    identity: ProcessIdentity,
    instance: String,
    start: Instant,
    tx: SyncSender<(Checklist, Ticket)>,
    rx: Receiver<Response>,
}
impl Host for Dedicated {
    fn fingerprint(&self) -> &str {
        &self.instance
    }
    fn available(&mut self) -> bool {
        self.start.elapsed() < IDLE
            && matches!(self.actor.child.try_wait(), Ok(None))
            && is_process_alive(&self.identity)
    }
    fn run(mut self: Box<Self>, list: Checklist, permit: Ticket) -> Response {
        if !self.available() || !permit.valid() {
            return Err(());
        }
        let cancelled = permit.guard.cancelled.clone();
        self.tx.try_send((list, permit)).map_err(|_| ())?;
        // Do not discard a valid completion merely because the host exited
        // after flushing its last frame. The reader owns the one response.
        wait(&self.rx, &cancelled, TURN).ok_or(())?
    }
}
fn wait<T>(rx: &Receiver<T>, cancel: &AtomicBool, limit: Duration) -> Option<T> {
    let start = Instant::now();
    while !cancel.load(Ordering::SeqCst) && start.elapsed() < limit {
        match rx.recv_timeout(Duration::from_millis(50)) {
            Ok(t) => return Some(t),
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(_) => break,
        }
    }
    None
}

pub(super) fn start(home: SessionHome, permit: Admission) -> Prepared {
    let cwd = home.path().to_owned();
    let guard = ChildProcessGuard::new().map_err(|_| FAILED)?;
    let mut cmd = command(&cwd).ok_or("未找到受支持的本机 Codex 应用")?;
    if !permit.active() {
        return Err(FAILED);
    }
    let child = cmd
        .current_dir(&cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| FAILED)?;
    let mut actor = Process {
        child,
        _guard: guard,
        _home: home,
    };
    actor
        ._guard
        .attach_pid(actor.child.id())
        .map_err(|_| FAILED)?;
    let identity = process_identity_for_pid(actor.child.id())
        .filter(|i| i.birth_ts_ns > 0)
        .ok_or(FAILED)?;
    let mut rpc = Rpc {
        input: BufReader::new(actor.child.stdout.take().ok_or(FAILED)?),
        output: actor.child.stdin.take().ok_or(FAILED)?,
        seq: 0,
    };
    let (finish, rx) = mpsc::sync_channel(1);
    let (tx, jobs) = mpsc::sync_channel(1);
    let (prepared, ready) = mpsc::sync_channel(1);
    let cancel = permit.cancelled.clone();
    let pid = identity.clone();
    std::thread::Builder::new()
        .name("mesh-checklist-stdio".into())
        .spawn(move || {
            let (thread, account) = match rpc.open(&cwd, &pid, &permit) {
                Ok(v) => v,
                Err(reason) => {
                    let _ = prepared.try_send(Err(reason));
                    return;
                }
            };
            drop(permit);
            if prepared
                .try_send(Ok(thread.owner.instance.clone()))
                .is_err()
            {
                return;
            }
            // Exactly one receive, followed by an owning (consuming) call.
            if let Ok((list, pass)) = jobs.recv() {
                let _ = finish.try_send(rpc.run(&pid, thread, account, list, pass));
            }
        })
        .map_err(|_| FAILED)?;
    let instance = wait(&ready, &cancel, PREPARE).ok_or(FAILED)??;
    Ok(Box::new(Dedicated {
        actor,
        identity,
        instance,
        start: Instant::now(),
        tx,
        rx,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quota_uses_explicit_included_usage_and_an_unchanged_subscription() {
        let user = json!({"userId":"a","account":{"type":"chatgpt","planType":"plus"}});
        let limits = json!({"accountId":"b","ordinaryUsageAllowed":true,"rateLimits":{"primary":{"usedPercent":52},"secondary":{"usedPercent":82}}});
        let initial = subscription(&user, &limits).unwrap();
        for (path, value) in [
            ("/ordinaryUsageAllowed", json!(false)),
            ("/ordinaryUsageAllowed", Value::Null),
            ("/rateLimits/primary/usedPercent", json!(95)),
            ("/rateLimits/secondary/usedPercent", json!(-1)),
            ("/rateLimits/secondary", json!({})),
            ("/rateLimits", json!({})),
            ("/rateLimits/primary/usedPercent", json!("50")),
        ] {
            let mut changed = limits.clone();
            *changed.pointer_mut(path).unwrap() = value;
            assert!(subscription(&user, &changed).is_none());
        }
        for (field, value) in [
            ("type", "apiKey"),
            ("planType", "free"),
            ("planType", "self_serve_business_usage_based"),
        ] {
            let mut changed = user.clone();
            changed["account"][field] = json!(value);
            assert!(subscription(&changed, &limits).is_none());
        }
        let mut changed = user.clone();
        changed["userId"] = json!("different");
        assert_ne!(subscription(&changed, &limits), Some(initial));
    }

    #[test]
    fn isolated_worker_never_inherits_management_or_shell_capabilities() {
        let p = params();
        assert_eq!(p["model"], MODEL);
        for key in ["environments", "dynamicTools", "selectedCapabilityRoots"] {
            assert_eq!(p[key], json!([]));
        }
        for key in ["ephemeral", "isolatedDynamicTools"] {
            assert_eq!(p[key], true);
        }
        for key in ["input", "threadId", "cwd", "config", "permissions"] {
            assert!(!p.as_object().unwrap().contains_key(key));
        }
        assert_eq!(p["approvalPolicy"], "on-request");
        assert_eq!(p["approvalsReviewer"], "user");
        assert_eq!(p["sandbox"], "read-only");
        assert_eq!(p["allowProviderModelFallback"], false);
        assert_eq!(p["serviceTier"], "default");
        let mut start = p;
        start["thread"] = json!({"environments":[]});
        start["sandbox"] = json!({"type":"readOnly","networkAccess":false});
        assert!(fixed(&start));
        for (k, v) in [
            ("model", json!("other")),
            ("serviceTier", json!("fast")),
            ("approvalsReviewer", json!("auto_review")),
            ("sandbox", json!({"type":"readOnly","networkAccess":true})),
        ] {
            let mut changed = start.clone();
            changed[k] = v;
            assert!(!fixed(&changed));
        }
    }
}

#[cfg(test)]
#[path = "rpc_tests.rs"]
mod rpc_tests;
