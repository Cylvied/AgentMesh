//! Drive the production event loop and same-user IPC. Only the vendor child and
//! the account-level project directory are replaced, never the decision logic.
use super::*;
use mesh_platform::{
    ensure_private_dir, local_ipc_request_async, resolve_local_dir_for_config, write_private_atomic,
};
use mesh_protocol::project::Read;
use std::sync::atomic::AtomicUsize;
use tempfile::TempDir;

struct Local(PathBuf);
impl Seal for Local {
    fn load(&self) -> Result<Option<Vec<u8>>, Error> {
        Ok(self.0.exists().then(|| std::fs::read(&self.0).unwrap()))
    }
    fn save(&self, data: &[u8]) -> Result<(), Error> {
        write_private_atomic(&self.0, data).unwrap();
        Ok(())
    }
}

struct Fixture {
    _dir: TempDir,
    root: PathBuf,
    data: PathBuf,
}
impl Fixture {
    fn new() -> Self {
        let d = tempfile::tempdir().unwrap();
        let root = PathBuf::from(resolve_local_dir_for_config(d.path()).unwrap()).join("s");
        ensure_private_dir(&root).unwrap();
        let data = root.join("p");
        ensure_private_dir(&data).unwrap();
        ensure_private_dir(&root.join("repo")).unwrap();
        std::fs::File::create_new(root.join("journal")).unwrap();
        let f = Self {
            _dir: d,
            root,
            data,
        };
        f.config(true);
        f
    }
    fn config(&self, allowed: bool) {
        let cfg = json!({"version":1,"host":"local","host_label":"Local","bind_tailscale_ip":"100.64.0.2","port":18765,
            "allowed_folders":{"p":self.root.join("repo")},"allow_start_session":allowed});
        write_private_atomic(
            &self.data.join("config.json"),
            &serde_json::to_vec(&cfg).unwrap(),
        )
        .unwrap();
    }
    fn controller(&self) -> Controller<Local> {
        let policy = Policy::load("p", &self.data, None).unwrap();
        let journal =
            Journal::open(&self.root.join("journal"), Local(self.root.join("pin"))).unwrap();
        Controller::new(
            journal,
            policy,
            Settings {
                folder: "p".into(),
                review_commit: Some("a".repeat(40)),
            },
        )
        .unwrap()
    }
    async fn ipc(&self, q: Value) -> Value {
        local_ipc_request_async(&self.data, CHANNEL, &q, Duration::from_secs(2))
            .await
            .unwrap()
    }
}
struct Fake {
    who: Owner,
    ok: Arc<AtomicBool>,
    verified: Arc<AtomicUsize>,
}
impl Fake {
    fn new() -> Self {
        Self {
            who: Owner {
                thread: label(&id()),
                instance: label(&id()),
            },
            ok: Arc::new(AtomicBool::new(true)),
            verified: Arc::default(),
        }
    }
}
impl Live for Fake {
    fn owner(&self) -> Owner {
        self.who.clone()
    }
    fn alive(&mut self) -> bool {
        self.ok.load(Ordering::SeqCst)
    }
    fn verify(&mut self) -> bool {
        self.verified.fetch_add(1, Ordering::SeqCst);
        self.alive()
    }
}
fn basic_launch() -> Launch {
    Arc::new(|_, _, _| Ok(Box::new(Fake::new())))
}
fn lookup(read: Read) -> Value {
    json!(Query {
        version: VERSION,
        folder: "p".into(),
        read
    })
}
async fn wait_for(rx: &mut watch::Receiver<Panel>, text: &str) -> Panel {
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let p = rx.borrow_and_update().clone();
            if p.rows.iter().any(|r| r.text.contains(text)) {
                return p;
            }
            rx.changed().await.unwrap();
        }
    })
    .await
    .unwrap_or_else(|_| panic!("missing {text} in {:?}", rx.borrow()))
}
fn token(p: &Panel, text: &str) -> String {
    p.rows
        .iter()
        .find(|r| r.token.is_some() && r.text.contains(text))
        .unwrap()
        .token
        .clone()
        .unwrap()
}
fn select<S: Seal>(c: &mut Controller<S>, kind: impl Fn(&Action) -> bool) -> Choice {
    c.render(c.last_gate, false).unwrap();
    c.choices.iter().find(|c| kind(&c.action)).unwrap().clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_path_and_read_only_ipc_close_the_loop_without_sharing_authority() {
    let f = Fixture::new();
    let mut c = f.controller();
    let (q, stop) = queues();
    let port = q.port.clone();
    let mut ui = port.subscribe();
    let mut ipc = endpoint(&f.data, port.clone()).unwrap();
    let worker = tokio::spawn(async move { c.run(q, basic_launch()).await });
    let initial = wait_for(&mut ui, "准备专属").await;
    assert!(initial.rows.iter().all(|r| !r.text.contains("人工登记")));
    let snapshot = f.ipc(lookup(Read::Status {})).await;
    let project = snapshot["result"]["project"]["project"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(snapshot["result"]["live"], false);
    assert_eq!(snapshot["result"]["pending"], 0);
    let start = token(&initial, "准备专属");
    assert!(!snapshot.to_string().contains(&start));
    assert!(!snapshot.to_string().contains(f.data.to_str().unwrap()));
    for req in [
        json!({"version":1,"folder":"p","read":{"kind":"designate","token":start}}),
        json!({"version":1,"folder":"p","read":{"kind":"submit","commit":"anything"}}),
        json!({"version":1,"folder":"q","read":{"kind":"status"}}),
        json!({"version":2,"folder":"p","read":{"kind":"status"}}),
        json!({"action":"resume","message":"designate"}),
    ] {
        assert_eq!(f.ipc(req).await["ok"], false);
    }
    port.click(&start);
    let candidate = wait_for(&mut ui, "指定 Codex").await;
    assert_eq!(
        f.ipc(lookup(Read::Status {})).await["result"]["primary"],
        Value::Null
    );
    let nominate = token(&candidate, "指定 Codex");
    port.click(&nominate);
    port.click(&nominate);
    let active = wait_for(&mut ui, "人工登记").await;
    let submit = token(&active, "人工登记");
    port.click(&submit);
    let returned = wait_for(&mut ui, "标为已读").await;
    let status = f.ipc(lookup(Read::Status {})).await;
    assert_eq!(status["result"]["pending"], 1);
    assert_eq!(status["result"]["unread"], 1);
    assert_eq!(status["result"]["last"]["operation"], submit);
    assert_eq!(status["result"]["project"]["term"], 1);
    let old = status["result"]["project"]["revision"].as_u64().unwrap();
    let get_page = || {
        lookup(Read::Pending {
            project: project.clone(),
            revision: old,
            offset: 0,
        })
    };
    assert_eq!(
        f.ipc(get_page()).await["result"]["items"][0]["commit"],
        "a".repeat(40)
    );
    port.click(&token(&returned, "标为已读"));
    let seen = wait_for(&mut ui, "仍待复核").await;
    assert_eq!(f.ipc(get_page()).await["ok"], false);
    assert_eq!(f.ipc(lookup(Read::Status {})).await["result"]["unread"], 0);
    let wrong = lookup(Read::Receipt {
        project: id(),
        operation: submit.clone(),
    });
    assert_eq!(f.ipc(wrong).await["ok"], false);
    let right = lookup(Read::Receipt {
        project: project.clone(),
        operation: submit.clone(),
    });
    assert_eq!(
        f.ipc(right).await["result"]["historical"]["action"],
        "submit"
    );
    port.click(&token(&seen, "暂停此项目"));
    let paused = wait_for(&mut ui, "恢复此项目").await;
    port.click(&submit); // old view has no live permit
    assert_eq!(
        f.ipc(lookup(Read::Status {})).await["result"]["paused"],
        true
    );
    port.click(&token(&paused, "撤销 Codex"));
    let revoked = wait_for(&mut ui, "已撤销").await;
    port.click(&token(&revoked, "恢复此项目"));
    let vacant = wait_for(&mut ui, "准备专属").await;
    port.click(&nominate);
    assert!(vacant.rows.iter().all(|r| !r.text.contains("指定 Codex")));
    let status = f.ipc(lookup(Read::Status {})).await;
    assert_eq!(status["result"]["primary"], Value::Null);
    assert_eq!(status["result"]["pending"], 1);
    stop.send_replace(true);
    worker.await.unwrap().unwrap();
    ipc.stop();
    let c = f.controller();
    assert!(c.state().unwrap().owner.is_none());
    assert_eq!(c.state().unwrap().reviews.len(), 1);
}

#[test]
fn only_a_live_designated_instance_can_register_even_after_restart() {
    let f = Fixture::new();
    let mut c = f.controller();
    let mock = Fake::new();
    let alive = mock.ok.clone();
    let verified = mock.verified.clone();
    c.live = Some(Box::new(mock));
    c.candidate_until = Some(Instant::now() + TTL);
    let pick = select(&mut c, |a| matches!(a, Action::Designate(_)));
    c.save(pick, || true).unwrap();
    assert_eq!(verified.load(Ordering::SeqCst), 1);
    let report = select(&mut c, |a| matches!(a, Action::Submit(_)));
    alive.store(false, Ordering::SeqCst);
    assert_eq!(c.save(report, || true), Err(Error::Denied));
    drop(c);
    let mut c = f.controller();
    assert!(!c.current());
    assert!(c.state().unwrap().owner.is_some());
    let p = c.render(c.last_gate, false).unwrap();
    assert!(p.rows.iter().any(|r| r.text.contains("原会话离线")));
    assert!(!c
        .choices
        .iter()
        .any(|c| matches!(c.action, Action::Prepare | Action::Submit(_))));
}

#[test]
fn stale_candidate_allowlist_and_global_pause_fail_closed() {
    let f = Fixture::new();
    let mut c = f.controller();
    c.live = Some(Box::new(Fake::new()));
    c.candidate_until = Some(Instant::now() + TTL);
    let pick = select(&mut c, |a| matches!(a, Action::Designate(_)));
    c.candidate_until = Some(Instant::now() - Duration::from_secs(1));
    assert_eq!(c.save(pick.clone(), || true), Err(Error::Denied));
    c.candidate_until = Some(Instant::now() + TTL);
    f.config(false);
    assert_eq!(c.save(pick.clone(), || true), Err(Error::Changed));
    f.config(true);
    let global = RuntimeStateFile {
        paused: true,
        pause_epoch: 1,
        updated_at_ms: 1,
    };
    write_private_atomic(
        &f.data.join("runtime-state.json"),
        &serde_json::to_vec(&global).unwrap(),
    )
    .unwrap();
    assert_eq!(c.save(pick.clone(), || true), Err(Error::Changed));
    std::fs::rename(f.root.join("repo"), f.root.join("old")).unwrap();
    ensure_private_dir(&f.root.join("repo")).unwrap();
    assert!(c.policy.gate().is_none());
    assert!(c.save(pick, || true).is_err());
    assert!(c.state().unwrap().owner.is_none());
}

#[test]
fn actual_queue_limits_hold_locally_on_full_control_and_coalesce_duplicate_clicks() {
    let (q, _) = queues();
    let p = &q.port;
    let mut panel = Panel::notice("test");
    for index in 0..74 {
        let operation = id();
        panel.rows.push(Row {
            text: format!("test{index}"),
            token: Some(operation.clone()),
            control: index >= 65,
            stop: (index == 73).then(|| {
                Arc::new(Choice {
                    operation,
                    version: Version {
                        project: id(),
                        revision: 1,
                        term: 0,
                        permissions: 1,
                    },
                    gate: Gate::default(),
                    action: Action::Pause,
                    prepare_proof: None,
                })
            }),
        });
    }
    let tokens = panel
        .rows
        .iter()
        .filter_map(|r| r.token.clone())
        .collect::<Vec<_>>();
    p.panels.send_replace(panel);
    for t in &tokens[..65] {
        p.click(t);
        p.click(t);
    }
    assert_eq!(q.ordinary.len(), 64);
    assert!(p.panels.borrow().title.contains("未受理"));
    for t in &tokens[65..] {
        p.click(t);
    }
    assert_eq!(q.control.len(), 8);
    assert!(p.hold.held());
    assert!(p.panels.borrow().title.contains("已挡住新动作"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pause_during_preparation_prevents_late_assignment_and_survives_restart() {
    let f = Fixture::new();
    let mut c = f.controller();
    let (q, stop) = queues();
    let port = q.port.clone();
    let mut ui = port.subscribe();
    let preparing = Arc::new(AtomicBool::new(false));
    let flag = preparing.clone();
    let launch: Launch = Arc::new(move |_, _, permit| {
        flag.store(true, Ordering::SeqCst);
        let deadline = Instant::now() + Duration::from_secs(3);
        while permit.active() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(8));
        }
        // Deliberately return a previously prepared result after the local stop.
        Ok(Box::new(Fake::new()))
    });
    let worker = tokio::spawn(async move { c.run(q, launch).await });
    let first = wait_for(&mut ui, "准备专属").await;
    port.click(&token(&first, "准备专属"));
    let waiting = wait_for(&mut ui, "正在核实新会话").await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while !preparing.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let start = Instant::now();
    port.click(&token(&waiting, "暂停此项目"));
    let paused = wait_for(&mut ui, "恢复此项目").await;
    assert!(start.elapsed() < OP_LIMIT);
    assert!(paused.rows.iter().all(|r| !r.text.contains("指定 Codex")));
    port.click(&token(&paused, "恢复此项目"));
    let vacant = wait_for(&mut ui, "准备专属").await;
    assert!(vacant.rows.iter().all(|r| !r.text.contains("指定 Codex")));
    stop.send_replace(true);
    worker.await.unwrap().unwrap();
    let c = f.controller();
    assert!(c.state().unwrap().owner.is_none());
    assert_eq!(c.state().unwrap().version.term, 0);
    assert_eq!(c.state().unwrap().version.revision, 3);
}

#[test]
fn revoking_launch_permission_before_the_menu_click_starts_no_child() {
    let f = Fixture::new();
    let mut c = f.controller();
    let (q, _stop) = queues();
    let p = c.render(c.last_gate, false).unwrap();
    let request = token(&p, "准备专属");
    f.config(false);
    let gate = c.policy.gate().unwrap();
    assert!(c.refresh(gate));
    let launch: Launch = Arc::new(|_, _, _| panic!("unapproved"));
    let click = Click {
        stop: None,
        token: request,
        arrived: Instant::now(),
        slots: Arc::default(),
    };
    assert_eq!(c.click(click, &q, &launch, &mut None), Err(Error::Changed));
    let p = c.render(gate, false).unwrap();
    assert!(!p.rows.iter().any(|r| r.text.contains("准备专属")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn earlier_ordinary_request_loses_to_queued_pause() {
    let f = Fixture::new();
    let mut c = f.controller();
    let (mut q, _stop) = queues();
    c.live = Some(Box::new(Fake::new()));
    c.candidate_until = Some(Instant::now() + TTL);
    let pick = select(&mut c, |a| matches!(a, Action::Designate(_)));
    c.save(pick, || true).unwrap();
    let panel = c.render(c.last_gate, false).unwrap();
    q.port.panels.send_replace(panel.clone());
    q.port.click(&token(&panel, "人工登记"));
    q.port.click(&token(&panel, "暂停此项目"));
    let Some(Event::Click(ordinary)) = q.ordinary.recv().await else {
        panic!()
    };
    assert_eq!(
        c.click(ordinary, &q, &basic_launch(), &mut None),
        Err(Error::Changed)
    );
    let pause = q.control.recv().await.unwrap();
    c.click(pause, &q, &basic_launch(), &mut None).unwrap();
    assert!(c.state().unwrap().paused);
    assert!(c.state().unwrap().reviews.is_empty());
}

struct ReviewSeal<'a> {
    file: Local,
    after_intent: Box<dyn Fn() + 'a>,
}
impl Seal for ReviewSeal<'_> {
    fn load(&self) -> Result<Option<Vec<u8>>, Error> {
        self.file.load()
    }
    fn save(&self, bytes: &[u8]) -> Result<(), Error> {
        self.file.save(bytes)?;
        let data: Value = serde_json::from_slice(bytes).unwrap();
        if !data["pending"].is_null() {
            (self.after_intent)();
        }
        Ok(())
    }
}

fn integrated(f: &Fixture) -> Arc<MeshRouter> {
    use crate::{now_epoch_ms, InboxEngine, PauseGate};
    use mesh_store::{MeshStore, PauseState};
    Arc::new(
        MeshRouter::new(
            load_verified_config(&f.data.join("config.json")).unwrap(),
            MeshStore::open_in_memory().unwrap(),
            PauseGate::new(
                PauseState {
                    paused: false,
                    pause_epoch: 0,
                },
                &f.data,
                now_epoch_ms(),
            )
            .unwrap(),
            InboxEngine::new(f.root.join("inbox")).unwrap(),
        )
        .unwrap(),
    )
}

fn appoint_fake<S: Seal>(c: &mut Controller<S>) {
    c.live = Some(Box::new(Fake::new()));
    c.candidate_until = Some(Instant::now() + TTL);
    let pick = select(c, |a| matches!(a, Action::Designate(_)));
    c.save(pick, || true).unwrap();
}

// Mutate authority immediately after a real, durable pending intent, before SQL.
#[test]
fn review_changed_during_intent() {
    for connected in [false, true] {
        for fault in ["permission", "paused", "directory", "active"] {
            if !connected && fault == "active" {
                continue;
            }
            for target in ["register", "designate", "submit", "seen", "resume"] {
                let f = Fixture::new();
                let router = connected.then(|| integrated(&f));
                let armed = std::cell::Cell::new(target == "register");
                let seal = ReviewSeal {
                    file: Local(f.root.join("pin")),
                    after_intent: Box::new(|| {
                        if !armed.replace(false) {
                            return;
                        }
                        match fault {
                            "permission" => f.config(false),
                            "active" => {
                                let r = router.as_ref().unwrap();
                                let mut cfg = r.config();
                                cfg.allow_start_session = false;
                                r.reload_config(cfg).unwrap();
                            }
                            "paused" => {
                                if let Some(r) = &router {
                                    tokio::runtime::Builder::new_current_thread()
                                        .enable_all()
                                        .build()
                                        .unwrap()
                                        .block_on(
                                            r.pause_gate().pause(r.store(), crate::now_epoch_ms()),
                                        );
                                } else {
                                    write_private_atomic(
                                        &f.data.join("runtime-state.json"),
                                        &serde_json::to_vec(&RuntimeStateFile {
                                            paused: true,
                                            pause_epoch: 1,
                                            updated_at_ms: 1,
                                        })
                                        .unwrap(),
                                    )
                                    .unwrap();
                                }
                            }
                            _ => {
                                std::fs::rename(f.root.join("repo"), f.root.join("old")).unwrap();
                                ensure_private_dir(&f.root.join("repo")).unwrap();
                            }
                        }
                    }),
                };
                let policy = Policy::load("p", &f.data, router.clone()).unwrap();
                let binding = policy.binding.clone();
                let reopen =
                    || Journal::open(&f.root.join("journal"), Local(f.root.join("pin"))).unwrap();
                let j = Journal::open(&f.root.join("journal"), seal).unwrap();
                let settings = Settings {
                    folder: "p".into(),
                    review_commit: Some("a".repeat(40)),
                };
                let controller = Controller::new(j, policy, settings);
                if target == "register" {
                    assert!(matches!(controller, Err(Error::Changed)));
                    drop(controller);
                    assert!(!armed.get());
                    assert!(reopen().find(&binding).unwrap().is_none());
                    continue;
                }
                let mut c = controller.unwrap();
                let choice = match target {
                    "designate" => {
                        c.live = Some(Box::new(Fake::new()));
                        c.candidate_until = Some(Instant::now() + TTL);
                        select(&mut c, |a| matches!(a, Action::Designate(_)))
                    }
                    "submit" | "seen" => {
                        appoint_fake(&mut c);
                        let report = select(&mut c, |a| matches!(a, Action::Submit(_)));
                        if target == "submit" {
                            report
                        } else {
                            c.save(report, || true).unwrap();
                            select(&mut c, |a| matches!(a, Action::Seen(_)))
                        }
                    }
                    _ => {
                        let stop = select(&mut c, |a| matches!(a, Action::Pause));
                        c.save(stop, || true).unwrap();
                        select(&mut c, |a| matches!(a, Action::Resume))
                    }
                };
                let before = c.state().unwrap().clone();
                armed.set(true);
                c.save(choice.clone(), || true).unwrap();
                assert!(!armed.get());
                assert_ne!(c.policy.gate(), Some(c.last_gate));
                assert_eq!(c.state().unwrap().last.action, "cancelled");
                drop(c);
                let j = reopen();
                let state = j.find(&binding).unwrap().unwrap();
                assert_eq!(state.owner, before.owner);
                assert_eq!(state.paused, before.paused);
                assert_eq!(state.reviews, before.reviews);
                assert_eq!(state.version.term, before.version.term);
                assert_eq!(
                    j.receipt(&before.version.project, &choice.operation),
                    Some(&state.last)
                );
                assert_eq!(state.last.action, "cancelled");
            }
        }
    }
}
#[test]
fn review_queued_pause_after_revoke() {
    for revoke_first in [true, false] {
        let f = Fixture::new();
        let mut c = f.controller();
        let (mut q, _stop) = queues();
        appoint_fake(&mut c);
        let original = c.state().unwrap().owner.clone();
        let panel = c.render(c.last_gate, false).unwrap();
        q.port.panels.send_replace(panel.clone());
        let mut ops = [token(&panel, "撤销 Codex"), token(&panel, "暂停此项目")];
        if !revoke_first {
            ops.reverse();
        }
        for op in &ops {
            q.port.click(op);
            q.port.click(op);
        }
        assert_eq!(q.control.len(), 2);
        let stop = q.control.try_recv().unwrap();
        c.click(stop, &q, &basic_launch(), &mut None).unwrap();
        assert!(q.port.hold.held());
        let panel = c.render(c.last_gate, true).unwrap();
        assert!(panel
            .rows
            .iter()
            .all(|r| !r.text.contains("准备专属") && !r.text.contains("恢复此项目")));
        q.port.panels.send_replace(panel);
        let stop = q.control.try_recv().unwrap();
        c.click(stop, &q, &basic_launch(), &mut None).unwrap();
        assert!(!q.port.hold.held());
        let screen = c.render(c.last_gate, false).unwrap();
        assert!(screen.rows.iter().all(|r| !r.text.contains("准备专属")));
        assert!(screen.rows.iter().any(|r| r.text.contains(if revoke_first {
            "旧暂停"
        } else {
            "未撤销"
        })));
        let s = c.state().unwrap();
        assert!(s.paused);
        assert_eq!(s.owner, if revoke_first { None } else { original });
        assert_eq!(s.last.action, "cancelled");
        assert_eq!(s.last.operation, ops[1]);
        let project = s.version.project.clone();
        drop(c);
        let c = f.controller();
        assert!(c.state().unwrap().paused);
        assert_eq!(
            c.journal.receipt(&project, &ops[0]).unwrap().action,
            if revoke_first { "revoke" } else { "pause" }
        );
        assert_eq!(
            c.journal.receipt(&project, &ops[1]).unwrap().action,
            "cancelled"
        );
    }
}

#[test]
fn review_pause_while_submit_in_progress() {
    let f = Fixture::new();
    let (mut q, _stop) = queues();
    let pause_id = std::cell::RefCell::new(None::<String>);
    let seal = ReviewSeal {
        file: Local(f.root.join("pin")),
        after_intent: Box::new(|| {
            if let Some(ticket) = pause_id.borrow_mut().take() {
                q.port.click(&ticket);
            }
        }),
    };
    let journal = Journal::open(&f.root.join("journal"), seal).unwrap();
    let mut c = Controller::new(
        journal,
        Policy::load("p", &f.data, None).unwrap(),
        Settings {
            folder: "p".into(),
            review_commit: Some("a".repeat(40)),
        },
    )
    .unwrap();
    appoint_fake(&mut c);
    let panel = c.render(c.last_gate, false).unwrap();
    q.port.panels.send_replace(panel.clone());
    let pause = token(&panel, "暂停此项目");
    let submit = token(&panel, "人工登记");
    *pause_id.borrow_mut() = Some(pause.clone());
    q.port.click(&submit);
    let Event::Click(item) = q.ordinary.try_recv().unwrap() else {
        panic!()
    };
    c.click(item, &q, &basic_launch(), &mut None).unwrap();
    assert!(q.port.hold.held());
    let panel = c.render(c.last_gate, true).unwrap();
    q.port.panels.send_replace(panel.clone());
    q.port.click(&token(&panel, "核对上次回执"));
    let Event::Click(check) = q.ordinary.try_recv().unwrap() else {
        panic!()
    };
    c.click(check, &q, &basic_launch(), &mut None).unwrap();
    assert!(c.message.contains("已取消"));
    assert!(q.port.hold.held());
    let control = q.control.try_recv().unwrap();
    assert_eq!(control.token, pause);
    c.click(control, &q, &basic_launch(), &mut None).unwrap();
    assert!(!q.port.hold.held());
    let screen = c.render(c.last_gate, false).unwrap();
    q.port.panels.send_replace(screen.clone());
    q.port.click(&token(&screen, "核对上次回执"));
    let Event::Click(check) = q.ordinary.try_recv().unwrap() else {
        panic!()
    };
    c.click(check, &q, &basic_launch(), &mut None).unwrap();
    assert!(c.state().unwrap().paused);
    drop(c);
    let c = f.controller();
    let s = c.state().unwrap();
    assert!(s.paused && s.reviews.is_empty());
    for op in [pause, submit] {
        assert_eq!(
            c.journal.receipt(&s.version.project, &op).unwrap().action,
            "cancelled"
        );
    }
}

#[test]
fn queue_refusal_leaves_pagination_and_original_receipt_available() {
    let f = Fixture::new();
    let mut c = f.controller();
    let (mut q, _stop) = queues();
    appoint_fake(&mut c);
    for i in 1..=mesh_protocol::project::PAGE + 1 {
        c.settings.review_commit = Some(format!("{i:040x}"));
        let choice = select(&mut c, |a| matches!(a, Action::Submit(_)));
        c.save(choice, || true).unwrap();
    }
    let before = c.state().unwrap().version.clone();
    q.port.hold.rejected.store(true, Ordering::SeqCst);
    for label in ["下一页", "上一页", "核对上次回执", "暂停此项目"] {
        assert!(q.port.hold.held());
        let panel = c.render(c.last_gate, true).unwrap();
        assert!(panel.rows.iter().all(|r| !r.text.contains("标为已读")));
        q.port.panels.send_replace(panel.clone());
        q.port.click(&token(&panel, label));
        let item = if label == "暂停此项目" {
            assert_eq!(c.state().unwrap().version, before);
            q.control.try_recv().unwrap()
        } else {
            let Event::Click(item) = q.ordinary.try_recv().unwrap() else {
                panic!()
            };
            item
        };
        c.click(item, &q, &basic_launch(), &mut None).unwrap();
    }
    assert!(!q.port.hold.held());
    assert!(c.state().unwrap().paused);
}
#[tokio::test]
async fn review_first_start_ipc_failure() {
    let mut f = Fixture::new();
    let short = f.data.clone();
    f.data = f.root.join("long-path".repeat(15));
    ensure_private_dir(&f.data).unwrap();
    f.config(true);
    let (mut q, _stop) = queues();
    q.port.tray_ready(true);
    // Named pipes do not have the Unix socket length limit. In that case force
    // an invalid endpoint by supplying a regular file as the data directory.
    let mut bad = f.data.clone();
    if let Ok(mut server) = endpoint(&bad, q.port.clone()) {
        server.stop();
        bad = f.data.join("config.json");
    }
    let result = open_ready(&mut q, &bad, || Ok(f.controller())).await;
    assert!(result.is_err());
    assert!(!f.root.join("pin").exists());
    assert_eq!(f.root.join("journal").metadata().unwrap().len(), 0);
    f.data = short;
    let (mut server, c) = open_ready(&mut q, &f.data, || Ok(f.controller()))
        .await
        .unwrap();
    assert_eq!(c.state().unwrap().last.action, "register");
    assert!(!q.tray.has_changed().unwrap());
    server.stop();
}

#[tokio::test]
async fn unavailable_tray_or_shutdown_cannot_register_a_project() {
    let f = Fixture::new();
    for ready in [true, false] {
        let (mut q, stop) = queues();
        q.port.tray_ready(ready);
        if ready {
            stop.send_replace(true);
        }
        assert!(open_ready(&mut q, &f.data, || Ok(f.controller()))
            .await
            .is_err());
        assert!(!f.root.join("pin").exists());
    }
    let (mut q, _stop) = queues();
    q.port.tray_ready(true);
    let port = q.port.clone();
    let seal = ReviewSeal {
        file: Local(f.root.join("pin")),
        after_intent: Box::new(|| port.tray_ready(false)),
    };
    let j = Journal::open(&f.root.join("journal"), seal).unwrap();
    let policy = Policy::load("p", &f.data, None).unwrap();
    let binding = policy.binding.clone();
    let tray = q.tray.clone();
    let result = open_ready(&mut q, &f.data, || {
        Controller::open_if(
            j,
            policy,
            Settings {
                folder: "p".into(),
                review_commit: None,
            },
            || *tray.borrow() == Some(true),
        )
        .map_err(|_| STOPPED)
    })
    .await;
    assert!(result.is_err());
    drop(result);
    let j = Journal::open(&f.root.join("journal"), Local(f.root.join("pin"))).unwrap();
    assert!(j.find(&binding).unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tray_loss_stops_project_loop_and_private_endpoint() {
    let f = Fixture::new();
    let (mut q, _stop) = queues();
    let p = q.port.clone();
    let mut ui = p.subscribe();
    p.tray_ready(true);
    let (mut server, mut c) = open_ready(&mut q, &f.data, || Ok(f.controller()))
        .await
        .unwrap();
    let worker = tokio::spawn(async move {
        let result = c.run(q, basic_launch()).await;
        server.stop();
        result
    });
    wait_for(&mut ui, "准备专属").await;
    assert_eq!(f.ipc(lookup(Read::Status {})).await["ok"], true);
    p.tray_ready(false);
    assert!(p.failed());
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), worker)
            .await
            .unwrap()
            .unwrap(),
        Err(Error::Denied)
    );
    assert!(local_ipc_request_async(
        &f.data,
        CHANNEL,
        &lookup(Read::Status {}),
        Duration::from_millis(200)
    )
    .await
    .is_err());
}
#[path = "handoff_tests.rs"]
mod handoff_tests;
#[path = "sync_tests.rs"]
mod sync_tests;
