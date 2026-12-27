//! Native menu events, the production actors, per-device WAL, HTTP and IPC.
//! The local account, node probe and empty Codex child are fixture-owned.
use super::*;
use mesh_platform::project_view::recovery::OFFLINE;
use mesh_protocol::{checklist, dispatch, Address, DeliveryMode, Envelope};

const LIST: [u32; 6] = [5, 0, 5, 12, 7, 7];
const ISSUE: &str = "派发清单核对";
const ACCEPT: &str = "承接清单核对";
const START: &str = "开工核对";

struct Desktop {
    fixture: Fixture,
    port: ProjectPort,
    menu: watch::Receiver<Panel>,
    ipc: LocalIpcServer,
    stop: watch::Sender<bool>,
    actor: tokio::task::JoinHandle<Result<usize, Error>>,
}

impl Desktop {
    fn start(fixture: Fixture, launch: Option<delivery::Start>) -> (Self, Arc<link::Link>) {
        let mut controller = open(&fixture).unwrap();
        if let Some(worker) = controller.delivery.as_mut() {
            worker.launch = launch;
        }
        let (q, stop) = queues();
        let port = q.port.clone();
        let menu = port.subscribe();
        let ipc = endpoint(&fixture.data, port.clone()).unwrap();
        let link = link::Link::new(controller.policy.clone(), port.clone()).unwrap();
        let actor = tokio::spawn(async move {
            controller.run(q, basic_launch()).await?;
            Ok(controller.dispatch.runs)
        });
        (
            Self {
                fixture,
                port,
                menu,
                ipc,
                stop,
                actor,
            },
            link,
        )
    }
    async fn status(&self) -> Value {
        let mut response = self.fixture.ipc(lookup(Read::Status {})).await;
        assert_eq!(response["ok"], true);
        let s = response["result"].take();
        assert!(s.get("recovery").is_none());
        assert!(!s.to_string().contains("\"items\""));
        s
    }
    async fn choose(&mut self, name: &str) {
        let panel = wait_for(&mut self.menu, name).await;
        self.port.click(&token(&panel, name));
    }
    fn forbidden(&self, actions: &[&str]) {
        let panel = self.menu.borrow();
        for r in panel.rows.iter().filter(|r| r.token.is_some()) {
            assert!(
                !actions.iter().any(|a| r.text.contains(a)),
                "unexpected action: {}",
                r.text
            );
        }
    }
    async fn close(mut self, expected_runs: usize) -> dispatch::Ledger {
        self.stop.send_replace(true);
        // Read the execution counter from the actor itself, independently of
        // the durable receipt and the count returned by project-status.
        assert_eq!(self.actor.await.unwrap().unwrap(), expected_runs);
        self.ipc.stop();
        let reopened = open(&self.fixture).unwrap();
        assert!(!reopened.current());
        assert_eq!(reopened.dispatch.runs, 0);
        reopened.control().unwrap().dispatch.clone().unwrap()
    }
}

struct Transport {
    _server: PeerHttpServer,
    client: PeerHttpClient,
    beta: Arc<link::Link>,
}

impl Transport {
    async fn poll(&self, count: usize) {
        for _ in 0..count {
            assert!(self.beta.poll(&self.client).await);
        }
    }
    async fn ordinary_route_rejected(&self, action: &str) {
        // Even a valid signed envelope with the exact current label and click
        // token must not be routed to the project actor as a native choice.
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        let msg = Envelope {
            version: 1,
            msg_id: id(),
            thread_chain_id: id(),
            reply_to: None,
            budget_grant: 0,
            from: Address::new("beta", ClientKind::Codex, id()).unwrap(),
            to: Address::new("alpha", ClientKind::Codex, id()).unwrap(),
            delivery: DeliveryMode::Queue,
            require_reply: false,
            text: format!("{START} {action}"),
            idempotency_key: None,
            created_at_ms: now,
            expires_at_ms: now + 60_000,
        };
        msg.validate(mesh_protocol::MAX_TEXT_BYTES).unwrap();
        assert!(self.client.post_deliver("alpha", &msg).await.is_err());
    }
}

async fn connected(other: [u32; 6]) -> (Desktop, Desktop, Transport) {
    connect(other, None).await
}
async fn connect(
    other: [u32; 6],
    launch: Option<delivery::Start>,
) -> (Desktop, Desktop, Transport) {
    let mut rig = Rig::new();
    if launch.is_some() {
        rig.grant.version = dispatch::CODEX_VERSION;
        rig.grant.scope = dispatch::CODEX_SCOPE.into();
    } else {
        rig.grant.version = dispatch::VERSION;
        rig.grant.scope = dispatch::SCOPE.into();
    }
    for (site, items) in [(&rig.a, LIST), (&rig.b, other)] {
        write(&site.data, FILE, json!(rig.grant));
        write(
            &site.data,
            checklist::FILE,
            json!({"version":1, "items":items}),
        );
    }
    let (mut mac, alpha) = Desktop::start(rig.a, None);
    let (win, beta) = Desktop::start(rig.b, launch);
    let mut opts = PeerServerOptions::default();
    opts.peer_ip_overrides
        .insert("beta".into(), "127.0.0.1".parse().unwrap());
    let server = PeerHttpServer::test_handoff("127.0.0.1:0".parse().unwrap(), alpha, opts)
        .await
        .unwrap();
    let mut client = PeerHttpClient::from_config(beta.config()).unwrap();
    client.override_peer_addr("alpha", server.local_addr());
    let link = Transport {
        _server: server,
        client,
        beta,
    };
    link.poll(3).await;
    mac.choose("准备专属").await;
    mac.choose("为本机主控").await;
    wait_for(&mut mac.menu, "撤销 Codex").await;
    link.poll(3).await;
    (mac, win, link)
}

async fn hand_over(from: &mut Desktop, to: &mut Desktop, link: &Transport) {
    to.choose("准备专属").await;
    to.choose("接任（仅预留）").await;
    wait_for(&mut to.menu, "撤回本机预留").await;
    link.poll(2).await;
    from.choose("确认交给").await;
    wait_for(&mut from.menu, "已冻结").await;
    link.poll(6).await;
    assert_eq!(from.status().await["handoff"]["role"], "follower");
    assert_eq!(to.status().await["handoff"]["management"], true);
}

async fn check_results(
    issuer: &Desktop,
    worker: &Desktop,
    task: &Value,
    owner_term: u64,
    handed_over: bool,
) {
    // A follower's local management record advances at handoff, not when
    // accepting a job. On the first round it still has enrollment term zero.
    let management_term = owner_term + u64::from(handed_over);
    let worker_term = if owner_term == 1 && !handed_over {
        0
    } else {
        management_term
    };
    for (desktop, executions, term, manages) in [
        (issuer, 0, management_term, !handed_over),
        (worker, 1, worker_term, handed_over),
    ] {
        let s = desktop.status().await;
        let d = &s["dispatch"];
        assert_eq!(s["project"]["term"], term);
        assert_eq!(s["handoff"]["management"], manages);
        assert_eq!(s["pending"], 0, "a result is not a Git review");
        assert_eq!(d["owner_term"], owner_term);
        assert_eq!(d["matched"], true);
        assert_eq!(d["phase"], "pending");
        assert_eq!(d["handoff_ready"], true);
        assert_eq!(d["task"], *task);
        assert_eq!(d["executions"], executions);
        assert_eq!(d["pending"], 1);
        assert_eq!(
            d["result"],
            json!({"count":6,"distinct":4,"sum":36,"sum_squares":292})
        );
        desktop.forbidden(&[ISSUE, ACCEPT, START, "停用本机管理"]);
    }
}

async fn round_trip(mut manager: Desktop, mut executor: Desktop, link: Transport, term: u64) {
    let issue = token(&wait_for(&mut manager.menu, ISSUE).await, ISSUE);
    manager.port.click(&issue);
    manager.port.click(&issue);
    link.poll(3).await;
    let accept = token(&wait_for(&mut executor.menu, ACCEPT).await, ACCEPT);
    executor.port.click(&accept);
    executor.port.click(&accept);
    link.poll(3).await;
    let before = wait_for(&mut manager.menu, START).await;
    let old = token(&before, START);
    let state = manager.status().await;
    assert!(!state.to_string().contains(&old));
    let task = &state["dispatch"]["task"];
    assert_eq!(task.as_str().unwrap().len(), 8);
    // An ordinary message and a status query cannot start the accepted job.
    if term == 1 {
        link.ordinary_route_rejected(&old).await;
    }
    let denied = manager
        .fixture
        .ipc(json!({
            "version":1,"folder":"p","read":{"kind":"permit","token":old}
        }))
        .await;
    assert_eq!(denied["ok"], false);
    for desktop in [&manager, &executor] {
        let s = desktop.status().await;
        let d = &s["dispatch"];
        assert_eq!(d["task"], *task);
        assert_eq!(d["phase"], "accepted");
        assert_eq!(d["handoff_ready"], false);
        desktop.forbidden(&["准备专属", "确认交给"]);
        assert_eq!(d["executions"], 0);
        assert_eq!(d["pending"], 0);
        assert!(d["result"].is_null());
    }

    manager.choose("暂停此项目").await;
    wait_for(&mut manager.menu, "恢复此项目").await;
    link.poll(2).await;
    for desktop in [&manager, &executor] {
        desktop.forbidden(&[ISSUE, ACCEPT, START, "接任（仅预留）"]);
    }
    manager.port.click(&old);
    manager.choose("恢复此项目").await;
    wait_for(&mut manager.menu, "暂停此项目").await;
    link.poll(3).await;
    // A live acceptance is not a reusable permit. Interrupt only this pair's
    // link before attempting the displayed action, then require a new choice.
    let interrupted = token(&wait_for(&mut manager.menu, START).await, START);
    assert_ne!(interrupted, old);
    for desktop in [&manager, &executor] {
        write_private_atomic(&desktop.fixture.data.join(OFFLINE), b"offline").unwrap();
    }
    assert!(!link.beta.poll(&link.client).await);
    manager.port.click(&interrupted);
    for desktop in [&mut manager, &mut executor] {
        wait_for(&mut desktop.menu, "未核实连接").await;
        let s = desktop.status().await;
        assert_eq!(s["handoff"]["online"], false);
        assert_eq!(s["dispatch"]["phase"], "accepted");
        assert_eq!(s["dispatch"]["executions"], 0);
        desktop.forbidden(&[ISSUE, ACCEPT, START, "停用本机管理"]);
        std::fs::remove_file(desktop.fixture.data.join(OFFLINE)).unwrap();
    }
    link.poll(4).await;
    wait_for(&mut manager.menu, START).await;
    manager.port.click(&interrupted);
    manager.port.click(&old);
    link.poll(2).await;
    assert_eq!(manager.status().await["dispatch"]["phase"], "accepted");
    assert_eq!(executor.status().await["dispatch"]["executions"], 0);
    let permit = token(&wait_for(&mut manager.menu, START).await, START);
    manager.port.click(&permit);
    manager.port.click(&permit);
    link.poll(6).await;
    for desktop in [&mut manager, &mut executor] {
        wait_for(&mut desktop.menu, "待验收 1").await;
    }
    check_results(&manager, &executor, task, term, false).await;
    // Activation preserves the completed attempt on each side. Even the new
    // manager cannot reuse the old permit or create a second work item.
    hand_over(&mut manager, &mut executor, &link).await;
    for desktop in [&manager, &executor] {
        for past in [&issue, &accept, &permit] {
            desktop.port.click(past);
        }
    }
    link.poll(3).await;
    check_results(&manager, &executor, task, term, true).await;
    for (site, other, operation, action) in [
        (&manager, &executor, issue, "issue"),
        (&executor, &manager, accept, "accept"),
        (&manager, &executor, permit, "permit"),
    ] {
        let query = lookup(Read::Receipt {
            project: state["project"]["project"].as_str().unwrap().into(),
            operation,
        });
        let receipt = site.fixture.ipc(query.clone()).await;
        assert_eq!(receipt["result"]["historical"]["action"], action);
        assert_eq!(other.fixture.ipc(query).await["ok"], false);
    }
    let saved = manager.close(0).await;
    assert_eq!(saved, executor.close(1).await);
    let work = saved.work.unwrap();
    assert_eq!(work.phase, dispatch::Phase::Pending);
    assert_eq!(&work.order.task[..8], task.as_str().unwrap());
    assert_eq!(work.order.leader.term, term);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn listener_dispatches_once_then_hands_result_to_the_poller() {
    let (alpha, beta, link) = connected(LIST).await;
    round_trip(alpha, beta, link, 1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn poller_dispatches_once_after_a_planned_handoff() {
    let (mut alpha, mut beta, link) = connected(LIST).await;
    hand_over(&mut alpha, &mut beta, &link).await;
    round_trip(beta, alpha, link, 2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn online_but_different_order_is_not_a_matching_checklist() {
    // Equal item counts, distinct counts, sums and squared sums. Binding only
    // the eventual answer instead of the exact input would miss the change.
    let (mut alpha, mut beta, link) = connected([0, 5, 5, 12, 7, 7]).await;
    link.poll(2).await;
    for desktop in [&mut alpha, &mut beta] {
        wait_for(&mut desktop.menu, "清单不一致").await;
        let s = desktop.status().await;
        assert_eq!(s["handoff"]["online"], true);
        assert_eq!(s["dispatch"]["matched"], false);
        assert_eq!(s["dispatch"]["phase"], "idle");
        assert_eq!(s["dispatch"]["handoff_ready"], false);
        assert_eq!(s["dispatch"]["executions"], 0);
        desktop.forbidden(&[
            ISSUE,
            ACCEPT,
            START,
            "准备专属",
            "确认交给",
            "接任（仅预留）",
        ]);
    }
    let a = alpha.close(0).await;
    let b = beta.close(0).await;
    assert!(a.work.is_none() && b.work.is_none());
    assert_ne!(a.input.digest, b.input.digest);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_new_offer_leaves_a_way_to_close_an_unreserved_candidate() {
    let (mut manager, mut worker, link) = connected(LIST).await;
    worker.choose("准备专属").await;
    let prepared = wait_for(&mut worker.menu, "接任（仅预留）").await;
    let old = token(&prepared, "接任（仅预留）");
    manager.choose(ISSUE).await;
    wait_for(&mut manager.menu, "已派发").await;
    link.poll(3).await;
    let offered = wait_for(&mut worker.menu, "待本机承接").await;
    worker.forbidden(&["接任（仅预留）", ACCEPT, START]);
    worker.port.click(&old);
    worker.port.click(&token(&offered, "放弃候选并关闭空会话"));
    worker.choose(ACCEPT).await;
    wait_for(&mut worker.menu, "已承接").await;
    link.poll(3).await;
    wait_for(&mut manager.menu, START).await;
    let s = worker.status().await;
    assert_eq!(s["handoff"]["role"], "follower");
    assert_eq!(s["dispatch"]["phase"], "accepted");
    assert_eq!(s["dispatch"]["runs_since_start"], 0);
    assert_eq!(s["live"], false);
    assert_eq!(manager.close(0).await, worker.close(0).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subscription_worker_keeps_status_and_controls_live_without_a_second_send() {
    use crate::project::worker::{Host, Ticket};
    use mesh_protocol::checklist::{Checklist, Summary};
    struct Client {
        instance: String,
        calls: Arc<AtomicUsize>,
        release: Arc<AtomicBool>,
    }
    impl Host for Client {
        fn fingerprint(&self) -> &str {
            &self.instance
        }
        fn available(&mut self) -> bool {
            true
        }
        fn run(self: Box<Self>, list: Checklist, pass: Ticket) -> Result<(String, Summary), ()> {
            let cancel = pass.guard.cancelled.clone();
            pass.begin()?;
            self.calls.fetch_add(1, Ordering::SeqCst);
            let then = Instant::now();
            while !self.release.load(Ordering::SeqCst) {
                if cancel.load(Ordering::SeqCst) || then.elapsed() > Duration::from_secs(6) {
                    return Err(());
                }
                std::thread::sleep(Duration::from_millis(3));
            }
            Ok((label("fake-turn"), list.run()))
        }
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let release = Arc::new(AtomicBool::new(false));
    let jobs = calls.clone();
    let flag = release.clone();
    let (mut a, mut b, link) = connect(
        LIST,
        Some(Arc::new(move |permit| {
            assert!(permit.active());
            Ok(Box::new(Client {
                instance: label("test-session"),
                calls: jobs.clone(),
                release: flag.clone(),
            }))
        })),
    )
    .await;
    let send = "派发 Codex 核对";
    let receive = "承接并准备新 Codex";
    let allow = "确认开工";
    a.choose(send).await;
    link.poll(3).await;
    b.choose(receive).await;
    wait_for(&mut b.menu, "已承接，等主控端").await;
    link.poll(3).await;
    let token = token(&wait_for(&mut a.menu, allow).await, allow);
    let before = b.status().await;
    let task = before["dispatch"]["task"].clone();
    let message = before["dispatch"]["delivery_id"].clone();
    assert_eq!(before["dispatch"]["worker_stage"], "ready");
    assert_eq!(before["dispatch"]["model_turn_limit"], 1);
    assert_eq!(before["dispatch"]["delivery_claimed"], false);
    assert!(!before.to_string().contains(&label("test-session")));
    assert_eq!(message.as_str().unwrap().len(), 8);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    link.ordinary_route_rejected(&token).await;
    let denied = a
        .fixture
        .ipc(json!({"version":1,"folder":"p","read":{"kind":"permit","token":token}}))
        .await;
    assert_eq!(denied["ok"], false);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    a.port.click(&token);
    a.port.click(&token);
    link.poll(3).await;
    wait_for(&mut b.menu, "等待核对结果").await;
    // This is a real signed exchange and a real IPC query while the fake
    // vendor is still busy. No one has made the result available yet.
    let busy = b.status().await;
    assert_eq!(busy["dispatch"]["worker_stage"], "in_flight");
    assert_eq!(busy["dispatch"]["phase"], "claimed");
    assert_eq!(busy["dispatch"]["delivery_claimed"], true);
    assert_eq!(busy["dispatch"]["pending"], 0);
    assert_eq!(busy["dispatch"]["runs_since_start"], 1);
    b.forbidden(&[receive, "准备专属", "接任（仅预留）"]);
    a.forbidden(&[send, allow, "确认交给"]);
    a.choose("暂停此项目").await;
    wait_for(&mut a.menu, "恢复此项目").await;
    link.poll(2).await;
    release.store(true, Ordering::SeqCst);
    wait_for(&mut b.menu, "等对端核对回交").await;
    link.poll(5).await;
    wait_for(&mut a.menu, "待验收 1").await;
    let result = b.status().await;
    assert_eq!(result["dispatch"]["delivery_id"], message);
    assert_eq!(result["dispatch"]["turn_confirmed"], true);
    assert!(!result.to_string().contains(&label("fake-turn")));
    a.port.click(&token);
    link.poll(2).await;
    check_results(&a, &b, &task, 1, false).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    drop(link);
    assert_eq!(a.close(0).await, b.close(1).await);
}
