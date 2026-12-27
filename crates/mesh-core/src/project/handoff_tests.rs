//! Two real journals, a native selection path, authenticated transport and
//! same-account read-only IPC. Only the OS account, node probe and CLI are fakes.
use super::*;
use crate::{PeerHttpClient, PeerHttpServer, PeerServerOptions};
use mesh_protocol::handoff::{Grant, Statement, FILE, SCOPE};
use mesh_store::project::handoff::Role;

type Actor = Controller<Local>;
struct Rig {
    a: Fixture,
    b: Fixture,
    grant: Grant,
}
fn journal(f: &Fixture) -> Journal<Local> {
    Journal::open(&f.root.join("journal"), Local(f.root.join("pin"))).unwrap()
}
fn open(f: &Fixture) -> Result<Actor, Error> {
    let policy = pair::Pair::load("p", &f.data).ok_or(Error::Denied)?;
    policy.pair.as_ref().unwrap().set_verified(true);
    Controller::new(
        journal(f),
        policy,
        Settings {
            folder: "p".into(),
            review_commit: Some("a".repeat(40)),
        },
    )
}
fn write(data: &Path, name: &str, v: Value) {
    write_private_atomic(&data.join(name), &serde_json::to_vec(&v).unwrap()).unwrap();
}
impl Rig {
    fn new() -> Self {
        let key = label(&id());
        let site = |name: &str, peer: &str, i: u16| {
            let mut f = Fixture::new();
            f.data = f.root.join("pair");
            mesh_platform::project_view::create_profile(&f.data).unwrap();
            write(
                &f.data,
                "config.json",
                json!({
                    "version":1,"host":name,"host_label":name,"port":18000+i,
                    "bind_tailscale_ip":format!("100.64.1.{i}"),"self_node_id":format!("node-{name}"),
                    "allow_start_session":true,"allowed_folders":{"p":f.root.join("repo")},
                    "peers":{(peer):{"ip":format!("100.64.1.{}",3-i),"port":18003-i,
                        "node_id":format!("node-{peer}"),"shared_key_hex":key}}
                }),
            );
            let cfg = load_verified_config(&f.data.join("config.json")).unwrap();
            let policy = Policy::load("p", &f.data, None).unwrap();
            let info = pair::station(&cfg, &policy, journal(&f).device()).unwrap();
            (f, info)
        };
        let (a, origin) = site("alpha", "beta", 1);
        let (b, partner) = site("beta", "alpha", 2);
        let grant = Grant {
            version: 1,
            scope: SCOPE.into(),
            epoch: 1,
            origin,
            partner,
        };
        for f in [&a, &b] {
            write(&f.data, FILE, json!(grant))
        }
        Self { a, b, grant }
    }
    fn start(&self) -> (Actor, Actor) {
        let (mut a, mut b) = (open(&self.a).unwrap(), open(&self.b).unwrap());
        for _ in 0..2 {
            tick(&mut a, &mut b)
        }
        (a, b)
    }
}
fn role(c: &Actor) -> &'static str {
    c.control().unwrap().role.name()
}
fn tick(a: &mut Actor, b: &mut Actor) {
    let request = b.exchange(None, || true).unwrap().unwrap();
    let reply = a.exchange(Some(request), || true).unwrap().unwrap();
    b.exchange(Some(reply), || true).unwrap();
    assert!(!a.state().unwrap().manages() || !b.state().unwrap().manages());
}
fn candidate(c: &mut Actor) -> Owner {
    let fake = Fake::new();
    let who = fake.owner();
    c.live = Some(Box::new(fake));
    c.candidate_until = Some(Instant::now() + TTL);
    who
}
fn appoint(c: &mut Actor) {
    candidate(c);
    let click = select(c, |k| matches!(k, Action::Designate(_)));
    c.save(click, || true).unwrap();
}
fn reserve(a: &mut Actor, b: &mut Actor) {
    tick(a, b);
    candidate(b);
    let click = select(b, |k| matches!(k, Action::Reserve(..)));
    b.handoff_click(click, || true).unwrap();
    tick(a, b);
}
fn freeze(a: &mut Actor) {
    let click = select(a, |k| matches!(k, Action::Give(_)));
    a.handoff_click(click, || true).unwrap();
}
fn ready(a: &mut Actor, b: &mut Actor) {
    appoint(a);
    reserve(a, b);
    freeze(a);
    tick(a, b);
    assert_eq!(role(a), "frozen");
    assert_eq!(role(b), "ready");
}

#[test]
fn grant_loss_changed_epoch_swapped_roles_and_read_only_grants_never_promote() {
    let rig = Rig::new();
    let b = open(&rig.b).unwrap();
    assert!(!b.state().unwrap().manages());
    assert!(Policy::load("p", &rig.b.data, None).is_none());
    let mut g = rig.grant.clone();
    g.epoch += 1;
    write(&rig.b.data, FILE, json!(g));
    assert!(b.policy.gate().is_none());
    drop(b);
    assert!(open(&rig.b).is_err());
    g = rig.grant.clone();
    std::mem::swap(&mut g.origin, &mut g.partner);
    write(&rig.b.data, FILE, json!(g));
    assert!(open(&rig.b).is_err());
    write(&rig.b.data, FILE, json!(rig.grant));
    assert!(open(&rig.b).is_err()); // same text, replaced local grant
    write(
        &rig.b.data,
        mesh_platform::project_view::GRANT_FILE,
        json!({}),
    );
    assert!(open(&rig.b).is_err());
    std::fs::remove_file(rig.b.data.join(FILE)).unwrap();
    std::fs::remove_file(rig.b.data.join(mesh_platform::project_view::GRANT_FILE)).unwrap();
    let p = Policy::load("p", &rig.b.data, None).unwrap();
    assert!(Controller::new(
        journal(&rig.b),
        p,
        Settings {
            folder: "p".into(),
            review_commit: None
        }
    )
    .is_err());
    let replacement = Fixture::new();
    let p = pair::Pair::load("p", &rig.a.data).unwrap();
    assert!(Controller::new(
        journal(&replacement),
        p,
        Settings {
            folder: "p".into(),
            review_commit: None
        }
    )
    .is_err());
}

#[test]
fn latest_stop_invalidates_ready_and_no_old_confirmation_can_resume_the_transfer() {
    let rig = Rig::new();
    let (mut a, mut b) = rig.start();
    ready(&mut a, &mut b);
    let old = b.exchange(None, || true).unwrap().unwrap();
    assert!(matches!(old.state, Statement::Ready { .. }));
    let pause = select(&mut a, |k| *k == Action::Pause);
    a.save(pause, || true).unwrap();
    let reply = a.exchange(Some(old.clone()), || true).unwrap();
    b.exchange(reply, || true).unwrap();
    assert!(a.state().unwrap().paused && a.state().unwrap().manages());
    assert_eq!(role(&b), "follower");
    assert!(!b.current());
    assert!(matches!(
        a.exchange(Some(old), || true).unwrap().unwrap().state,
        Statement::Hello {}
    ));
    for _ in 0..4 {
        tick(&mut a, &mut b)
    }
    assert_eq!(role(&a), "managing");
    reserve(&mut a, &mut b);
    freeze(&mut a);
    tick(&mut a, &mut b);
    tick(&mut a, &mut b);
    assert_eq!(role(&b), "managing");
    assert!(b.state().unwrap().paused);
}

#[test]
fn lost_connection_before_release_needs_explicit_abort_after_reopen() {
    let rig = Rig::new();
    let (mut a, mut b) = rig.start();
    ready(&mut a, &mut b);
    drop(a);
    let mut a = open(&rig.a).unwrap();
    for _ in 0..3 {
        tick(&mut a, &mut b)
    }
    assert_eq!(role(&a), "frozen");
    assert_eq!(role(&b), "ready");
    let cancel = select(&mut a, |k| *k == Action::Abort);
    a.handoff_click(cancel, || true).unwrap();
    tick(&mut a, &mut b);
    assert_eq!(role(&b), "follower");
    assert!(a.state().unwrap().manages() && !a.current());
}

#[test]
fn drop_after_release_then_lose_reserved_instance_only_activates_vacancy() {
    let rig = Rig::new();
    let (mut a, mut b) = rig.start();
    ready(&mut a, &mut b);
    let request = b.exchange(None, || true).unwrap();
    let dropped = a.exchange(request, || true).unwrap().unwrap();
    assert!(matches!(dropped.state, Statement::Released { .. }));
    assert_eq!(role(&a), "released");
    assert_eq!(role(&b), "ready");
    drop((a, b));
    let (mut a, mut b) = rig.start();
    for _ in 0..2 {
        tick(&mut a, &mut b)
    }
    assert_eq!(role(&a), "follower");
    assert_eq!(role(&b), "managing");
    assert!(b.state().unwrap().owner.is_none());
    assert!(b.exchange(Some(dropped), || true).is_err());
    assert!(b.state().unwrap().owner.is_none());
    assert_eq!(b.state().unwrap().version.term, 2);
    tick(&mut a, &mut b);
    appoint(&mut b);
    assert!(b.current());
}

#[test]
fn lost_ack_is_replayed_without_restoring_old_writer_or_starting_another_term() {
    let rig = Rig::new();
    let (mut a, mut b) = rig.start();
    ready(&mut a, &mut b);
    tick(&mut a, &mut b);
    let before = b.state().unwrap().version.clone();
    assert!(b.current());
    let _lost = b.exchange(None, || true).unwrap();
    drop(a);
    let mut a = open(&rig.a).unwrap();
    assert_eq!(role(&a), "released");
    for _ in 0..4 {
        tick(&mut a, &mut b)
    }
    assert_eq!(role(&a), "follower");
    assert_eq!(before, b.state().unwrap().version);
    assert!(b.current());
}

#[test]
fn replacement_session_before_release_blocks_and_only_manual_cancel_restores_origin() {
    let rig = Rig::new();
    let (mut a, mut b) = rig.start();
    ready(&mut a, &mut b);
    candidate(&mut b);
    tick(&mut a, &mut b);
    assert!(a.waiting_for_cancel());
    assert_eq!(role(&a), "frozen");
    assert_eq!(role(&b), "ready");
    let abort = select(&mut a, |k| *k == Action::Abort);
    a.handoff_click(abort, || true).unwrap();
    tick(&mut a, &mut b);
    assert!(a.current() && a.state().unwrap().manages());
    assert_eq!(role(&b), "follower");
}

#[test]
fn fresh_echo_alone_cannot_change_cut_instance_or_grant_and_replays_fail() {
    let rig = Rig::new();
    let (mut a, mut b) = rig.start();
    ready(&mut a, &mut b);
    let original = b.exchange(None, || true).unwrap().unwrap();
    let mut stale = original.clone();
    stale.history = label("obsolete");
    assert!(a.exchange(Some(stale), || true).is_err());
    let mut other = original.clone();
    other.state = Statement::Ready {
        tag: label("previous"),
    };
    let _ = a.exchange(Some(other), || true).unwrap();
    let response = a.exchange(Some(original), || true).unwrap().unwrap();
    assert!(matches!(response.state, Statement::Hello {}));
    assert_eq!(role(&a), "frozen");
    assert!(matches!(a.control().unwrap().role, Role::Frozen(_)));
}

#[test]
fn shutdown_between_intent_and_commit_fences_release_and_no_private_data_is_sent() {
    let rig = Rig::new();
    let (mut a, mut b) = rig.start();
    ready(&mut a, &mut b);
    let request = b.exchange(None, || true).unwrap().unwrap();
    let frame = serde_json::to_string(&request).unwrap();
    let s = b.state().unwrap();
    let (owner, _) = b.control().unwrap().role.reservation().unwrap();
    for hidden in [
        &s.binding.label,
        &s.binding.directory,
        &s.binding.host,
        &owner.thread,
        &owner.instance,
        &s.last.operation,
        b.journal.device(),
        "revision",
        "node-alpha",
        "node-beta",
        "allowed_folders",
        "shared_key_hex",
    ] {
        assert!(!frame.contains(hidden));
    }
    let calls = std::cell::Cell::new(0);
    let result = a.exchange(Some(request), || {
        calls.set(calls.get() + 1);
        calls.get() < 3
    });
    assert_eq!(result, Err(Error::Changed));
    assert_eq!(role(&a), "frozen");
    assert_eq!(a.state().unwrap().last.action, "cancelled");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn real_two_way_http_and_trays_keep_paused_review_and_reject_ordinary_routes() {
    let rig = Rig::new();
    let (mut a, mut b) = (open(&rig.a).unwrap(), open(&rig.b).unwrap());
    let (qa, sa) = queues();
    let (qb, sb) = queues();
    let pa = qa.port.clone();
    let pb = qb.port.clone();
    let mut ua = pa.subscribe();
    let mut ub = pb.subscribe();
    let mut ia = endpoint(&rig.a.data, pa.clone()).unwrap();
    let mut ib = endpoint(&rig.b.data, pb.clone()).unwrap();
    let alpha = link::Link::new(a.policy.clone(), pa.clone()).unwrap();
    let beta = link::Link::new(b.policy.clone(), pb.clone()).unwrap();
    let verified = b.policy.pair.clone().unwrap();
    let mut opts = PeerServerOptions::default();
    opts.peer_ip_overrides
        .insert("beta".into(), "127.0.0.1".parse().unwrap());
    let _server = PeerHttpServer::test_handoff("127.0.0.1:0".parse().unwrap(), alpha, opts)
        .await
        .unwrap();
    let mut client = PeerHttpClient::from_config(beta.config()).unwrap();
    client.override_peer_addr("alpha", _server.local_addr());
    let wa = tokio::spawn(async move { a.run(qa, basic_launch()).await });
    let wb = tokio::spawn(async move { b.run(qb, basic_launch()).await });
    assert!(client.get_health("alpha").await.is_err());
    assert!(client.get_sessions("alpha").await.is_err());
    verified.set_verified(false);
    assert!(!beta.poll(&client).await);
    verified.set_verified(true);
    for _ in 0..2 {
        assert!(beta.poll(&client).await)
    }
    for op in [
        "准备专属",
        "指定 Codex",
        "人工登记",
        "标为已读",
        "暂停此项目",
    ] {
        let panel = wait_for(&mut ua, op).await;
        pa.click(&token(&panel, op));
        // A priority pause can overtake a queued ordinary read. Wait for
        // the actual receipt instead of clicking on the previous menu.
        if op == "标为已读" {
            wait_for(&mut ua, "已读，仍待复核").await;
        }
    }
    wait_for(&mut ua, "恢复此项目").await;
    for _ in 0..2 {
        assert!(beta.poll(&client).await)
    }
    assert!(ub
        .borrow()
        .rows
        .iter()
        .all(|r| !r.text.contains("恢复此项目")));
    for op in ["准备专属", "指定 Codex"] {
        let panel = wait_for(&mut ub, op).await;
        pb.click(&token(&panel, op));
    }
    wait_for(&mut ub, "撤回本机预留").await;
    assert!(beta.poll(&client).await);
    let give = token(&wait_for(&mut ua, "确认交给 beta").await, "确认交给 beta");
    assert!(!rig
        .a
        .ipc(lookup(Read::Status {}))
        .await
        .to_string()
        .contains(&give));
    let denied = rig
        .a
        .ipc(json!({"version":1,"folder":"p","read":{"kind":"give","token":give}}))
        .await;
    assert_eq!(denied["ok"], false);
    pa.click(&give);
    pa.click(&give);
    wait_for(&mut ua, "已冻结").await;
    assert!(beta.poll(&client).await);
    let staging = rig.b.ipc(lookup(Read::Status {})).await;
    assert_eq!(staging["result"]["handoff"]["role"], "ready");
    assert_eq!(staging["result"]["pending"], 0);
    for _ in 0..3 {
        assert!(beta.poll(&client).await)
    }
    wait_for(&mut ub, "已接手").await;
    for (f, expected) in [(&rig.a, "follower"), (&rig.b, "managing")] {
        let status = f.ipc(lookup(Read::Status {})).await;
        let s = &status["result"];
        assert_eq!(s["handoff"]["role"], expected);
        assert_eq!(s["paused"], true);
        assert_eq!(s["pending"], 1);
        assert_eq!(s["unread"], 0);
        assert_eq!(s["project"]["term"], 2);
        assert_eq!(s["history"], rig.grant.history());
        if expected == "follower" {
            assert_eq!(s["handoff"]["last_user"]["operation"], give);
            assert_eq!(s["handoff"]["last_user"]["action"], "freeze");
        } else {
            assert!(!s.to_string().contains(&give));
            assert_eq!(s["handoff"]["last_user"]["action"], "reserve");
        }
    }
    for op in ["准备专属", "指定 Codex"] {
        let panel = wait_for(&mut ua, op).await;
        pa.click(&token(&panel, op));
    }
    wait_for(&mut ua, "撤回本机预留").await;
    assert!(beta.poll(&client).await);
    let give_back = token(&wait_for(&mut ub, "确认交给 alpha").await, "确认交给 alpha");
    pb.click(&give_back);
    wait_for(&mut ub, "已冻结").await;
    for _ in 0..4 {
        assert!(beta.poll(&client).await)
    }
    let final_a = rig.a.ipc(lookup(Read::Status {})).await;
    assert_eq!(final_a["result"]["handoff"]["role"], "managing");
    assert_eq!(final_a["result"]["live"], true);
    assert_eq!(final_a["result"]["paused"], true);
    assert_eq!(final_a["result"]["pending"], 1);
    assert_eq!(final_a["result"]["unread"], 0);
    assert_eq!(final_a["result"]["project"]["term"], 3);
    assert_eq!(
        rig.b.ipc(lookup(Read::Status {})).await["result"]["handoff"]["role"],
        "follower"
    );
    sa.send_replace(true);
    sb.send_replace(true);
    wa.await.unwrap().unwrap();
    wb.await.unwrap().unwrap();
    ia.stop();
    ib.stop();
}

#[tokio::test]
async fn immediate_pause_overtakes_queued_seen_and_carries_unread_across_both_acting_roles() {
    let rig = Rig::new();
    let (mut a, mut b) = rig.start();
    appoint(&mut a);
    let submit = select(&mut a, |k| matches!(k, Action::Submit(_)));
    a.save(submit, || true).unwrap();
    let (mut q, _stop) = queues();
    let panel = a.render(a.last_gate, false).unwrap();
    q.port.panels.send_replace(panel.clone());
    q.port.click(&token(&panel, "标为已读"));
    q.port.click(&token(&panel, "暂停此项目"));
    let Some(Event::Click(seen)) = q.ordinary.recv().await else {
        panic!()
    };
    assert_eq!(
        a.click(seen, &q, &basic_launch(), &mut None),
        Err(Error::Changed)
    );
    let pause = q.control.recv().await.unwrap();
    a.click(pause, &q, &basic_launch(), &mut None).unwrap();
    assert!(a.state().unwrap().paused);
    assert!(!a.state().unwrap().reviews[0].seen);
    reserve(&mut a, &mut b);
    freeze(&mut a);
    for _ in 0..4 {
        tick(&mut a, &mut b)
    }
    assert!(b.state().unwrap().paused && b.state().unwrap().manages());
    assert!(!b.state().unwrap().reviews[0].seen);
}

#[test]
fn exact_resume_after_a_dropped_middle_page_and_duplicate_data() {
    let rig = Rig::new();
    let (mut a, mut b) = rig.start();
    appoint(&mut a);
    for i in 1..=mesh_protocol::handoff::PAGE * 2 + 3 {
        let r = Record {
            operation: id(),
            expected: a.state().unwrap().version.clone(),
            change: Change::Submit {
                commit: format!("{i:064x}"),
            },
        };
        a.journal.commit(r, || true).unwrap();
    }
    // Synchronous fixture writes suspend the normal polling loop. Force a
    // missed reply even on fast disks and require a fresh view before reserving.
    for c in [&a, &b] {
        c.policy.pair.as_ref().unwrap().set_verified(true);
    }
    let request = b.exchange(None, || true).unwrap();
    let _lost = a.exchange(request, || true).unwrap().unwrap();
    tick(&mut a, &mut b);
    assert!(b.remote_leader().is_none());
    tick(&mut a, &mut b);
    assert_eq!(
        b.remote_leader().unwrap().reviews,
        mesh_protocol::handoff::PAGE * 2 + 3
    );
    reserve(&mut a, &mut b);
    freeze(&mut a);
    tick(&mut a, &mut b);
    let request = b.exchange(None, || true).unwrap();
    let lost = a.exchange(request, || true).unwrap().unwrap();
    assert!(matches!(
        lost.state,
        Statement::Frozen {
            offset: mesh_protocol::handoff::PAGE,
            ..
        }
    ));
    assert_eq!(role(&b), "staging");
    assert!(b.state().unwrap().reviews.is_empty());
    for _ in 0..9 {
        tick(&mut a, &mut b)
    }
    assert_eq!(role(&a), "follower");
    assert_eq!(role(&b), "managing");
    assert_eq!(
        a.state().unwrap().items().collect::<Vec<_>>(),
        b.state().unwrap().items().collect::<Vec<_>>()
    );
    let after = b.state().unwrap().version.clone();
    assert!(b.exchange(Some(lost), || true).is_err());
    assert_eq!(b.state().unwrap().version, after);
}

#[test]
fn sealed_stop_loses_to_release_and_is_never_reported_delivered() {
    let rig = Rig::new();
    let (mut a, mut b) = rig.start();
    ready(&mut a, &mut b);
    let stale = select(&mut a, |k| *k == Action::Pause);
    tick(&mut a, &mut b);
    assert_eq!(role(&a), "released");
    a.journal
        .fence_stale_stop(stale.operation, &stale.version)
        .unwrap();
    tick(&mut a, &mut b);
    assert!(a.control().unwrap().pending_stop);
    assert!(a
        .render(a.last_gate, false)
        .unwrap()
        .rows
        .iter()
        .any(|r| r.text.contains("限制待送达")));
    assert!(b.current());
    assert!(!b.state().unwrap().paused);
    drop(a);
    let a = open(&rig.a).unwrap();
    assert!(a.control().unwrap().pending_stop);
    assert!(a.state().unwrap().paused && !a.state().unwrap().manages());
}

#[test]
fn second_nomination_and_user_choice_seen_before_revision_change_are_rejected() {
    let rig = Rig::new();
    let (mut a, mut b) = rig.start();
    appoint(&mut a);
    reserve(&mut a, &mut b);
    let stale = select(&mut a, |k| matches!(k, Action::Give(_)));
    let remove = select(&mut b, |k| *k == Action::Withdraw);
    b.handoff_click(remove, || true).unwrap();
    reserve(&mut a, &mut b);
    assert_eq!(a.handoff_click(stale, || true), Err(Error::Changed));
    let give = select(&mut a, |k| matches!(k, Action::Give(_)));
    let pause = select(&mut a, |k| *k == Action::Pause);
    a.save(pause, || true).unwrap();
    assert!(a.handoff_click(give, || true).is_err());
    assert!(a.state().unwrap().manages());
    assert_eq!(role(&b), "reserved");
}

#[test]
fn restart_disallows_resuming_until_ownership_matches_and_a_conflict_blocks_again() {
    let rig = Rig::new();
    let (mut a, mut b) = rig.start();
    appoint(&mut a);
    let pause = select(&mut a, |x| *x == Action::Pause);
    a.save(pause, || true).unwrap();
    drop(a);
    let mut a = open(&rig.a).unwrap();
    let blocked = a.render(a.last_gate, false).unwrap();
    assert!(blocked.rows.iter().all(|r| !r.text.contains("恢复此项目")));
    for _ in 0..3 {
        tick(&mut a, &mut b)
    }
    let old = select(&mut a, |x| *x == Action::Resume);
    let mut incompatible = b.exchange(None, || true).unwrap().unwrap();
    incompatible.state = Statement::Managing {
        leader: None,
        cancelled: None,
    };
    assert!(a.exchange(Some(incompatible), || true).is_err());
    assert!(!a.reconciled() && !a.connected());
    assert_eq!(a.save(old, || true), Err(Error::Changed));
    assert!(a.state().unwrap().paused);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn review_h1_visible_old_menu_stop_after_release_is_local_only() {
    for verb in ["暂停此项目", "撤销 Codex"] {
        let rig = Rig::new();
        let (mut a, mut b) = rig.start();
        ready(&mut a, &mut b);
        let (q, stop) = queues();
        let port = q.port.clone();
        let mut ui = port.subscribe();
        let run = tokio::spawn(async move { a.run(q, basic_launch()).await });
        // Retain the actual old menu snapshot, as the native tray does
        // while a menu is being tracked and a replacement is pending.
        let displayed = wait_for(&mut ui, "已冻结").await;
        let previous = token(&displayed, verb);
        let req = b.exchange(None, || true).unwrap();
        let reply = port.exchange(req).await.unwrap();
        b.exchange(Some(reply), || true).unwrap();
        wait_for(&mut ui, "已交权").await;
        assert!(b.current() && !b.state().unwrap().paused);
        port.click(&previous);
        let s = port.query(lookup(Read::Status {})).await;
        assert_eq!(s["result"]["handoff"]["pending_stop"], true);
        assert!(s["result"]["feedback"]
            .as_str()
            .unwrap()
            .contains("现管理端未确认"));
        assert!(!s["result"]["feedback"]
            .as_str()
            .unwrap()
            .contains("项目已暂停"));
        let request = b.exchange(None, || true).unwrap();
        let response = port.exchange(request).await;
        b.exchange(response, || true).unwrap();
        assert!(b.current() && !b.state().unwrap().paused);
        let state = port.query(lookup(Read::Status {})).await;
        assert_eq!(state["result"]["handoff"]["role"], "follower");
        assert_eq!(state["result"]["handoff"]["pending_stop"], true);
        let version = state["result"]["project"].clone();
        port.click(&previous);
        assert_eq!(
            port.query(lookup(Read::Status {})).await["result"]["project"],
            version
        );
        drop(displayed);
        stop.send_replace(true);
        run.await.unwrap().unwrap();
        let again = open(&rig.a).unwrap();
        assert!(again.control().unwrap().pending_stop);
        assert!(again
            .journal
            .receipt(&again.state().unwrap().version.project, &previous)
            .is_some());
    }
}

#[test]
fn review_h2_manual_receipts_outlive_activation_confirmation_and_reopen() {
    let rig = Rig::new();
    let (mut a, mut b) = rig.start();
    ready(&mut a, &mut b);
    let give = a.state().unwrap().last.clone();
    let reserve = b
        .read(
            Query {
                folder: "p".into(),
                version: VERSION,
                read: Read::Status {},
            },
            b.last_gate,
            false,
        )
        .unwrap();
    let prior = reserve["result"]["handoff"]["last_user"].clone();
    assert_eq!(prior["action"], "reserve");
    assert_eq!(give.action, "freeze");
    for _ in 0..4 {
        tick(&mut a, &mut b)
    }
    drop((a, b));
    let (mut a, mut b) = rig.start();
    for (c, expected) in [(&mut a, json!(give)), (&mut b, prior)] {
        let status = c
            .read(
                Query {
                    folder: "p".into(),
                    version: VERSION,
                    read: Read::Status {},
                },
                c.last_gate,
                false,
            )
            .unwrap();
        assert_eq!(status["result"]["handoff"]["last_user"], expected);
        let op = expected["operation"].as_str().unwrap();
        let receipt = c
            .read(
                Query {
                    folder: "p".into(),
                    version: VERSION,
                    read: Read::Receipt {
                        project: rig.grant.project(),
                        operation: op.into(),
                    },
                },
                c.last_gate,
                false,
            )
            .unwrap();
        assert_eq!(receipt["result"]["historical"], expected);
        c.check_last().unwrap();
        assert!(c.message.contains(&op[..8]));
    }
}

#[test]
fn review_h3_reservation_prompts_for_withdrawal_when_origin_is_vacant() {
    let rig = Rig::new();
    let (mut a, mut b) = rig.start();
    appoint(&mut a);
    reserve(&mut a, &mut b);
    let revoke = select(&mut a, |k| matches!(k, Action::Revoke));
    a.save(revoke, || true).unwrap();
    tick(&mut a, &mut b);
    let menu = b.render(b.last_gate, false).unwrap();
    assert!(menu.rows.iter().any(|r| r.text.contains("请撤回")));
    assert!(menu.rows.iter().all(|r| !r.text.contains("等原端交权")));
    let release = select(&mut b, |k| matches!(k, Action::Withdraw));
    b.handoff_click(release, || true).unwrap();
    tick(&mut a, &mut b);
    appoint(&mut a);
    assert!(a.current());
}

#[tokio::test]
async fn review_h1_accepted_stop_during_redraw_cannot_change_the_new_owner() {
    let rig = Rig::new();
    let (mut a, mut b) = rig.start();
    ready(&mut a, &mut b);
    let (mut q, _stop) = queues();
    q.port.publish(a.render(a.last_gate, false).unwrap());
    let visible = q.port.subscribe().borrow().clone();
    let stale = token(&visible, "撤销 Codex");
    // The writer already crossed its final check. Its new panel hasn't
    // replaced the rendered one when the user's stop enters the queue.
    tick(&mut a, &mut b);
    let new_owner = b.state().unwrap().owner.clone();
    q.port.click(&stale);
    assert!(q.port.hold.held());
    q.port.publish(a.render(a.last_gate, true).unwrap());
    let submitted = q.control.recv().await.unwrap();
    a.click(submitted, &q, &basic_launch(), &mut None).unwrap();
    assert!(!q.port.hold.held());
    assert!(a.message.contains("现管理端未确认"));
    assert!(a.control().unwrap().pending_stop);
    assert_eq!(a.state().unwrap().operator_receipt().operation, stale);
    assert_eq!(a.state().unwrap().operator_receipt().action, "cancelled");
    assert_eq!(b.state().unwrap().owner, new_owner);
    assert!(b.current() && !b.state().unwrap().paused);
}

#[test]
fn review_h1_snapshot_lifetime_retains_stops_only_and_retires_their_ids() {
    let rig = Rig::new();
    let (mut a, mut b) = rig.start();
    appoint(&mut a);
    reserve(&mut a, &mut b);
    let (mut q, _stop) = queues();
    q.port.publish(a.render(a.last_gate, false).unwrap());
    let shown = q.port.subscribe().borrow().clone();
    let stop = token(&shown, "暂停此项目");
    let give = token(&shown, "确认交给");
    for _ in 0..10 {
        q.port.publish(a.render(a.last_gate, false).unwrap());
    }
    freeze(&mut a);
    tick(&mut a, &mut b);
    tick(&mut a, &mut b);
    q.port.publish(a.render(a.last_gate, false).unwrap());
    q.port.click(&give);
    assert!(q.control.try_recv().is_err());
    q.port.click(&stop);
    assert!(q.control.try_recv().is_ok());
    q.port.hold.finish(&stop, false);
    drop(shown);
    q.port.publish(a.render(a.last_gate, false).unwrap());
    q.port.click(&stop);
    assert!(q.control.try_recv().is_err());
    assert!(q.port.displayed_stops.lock().unwrap().is_empty());
}

#[test]
fn review_h3_disconnected_origin_session_can_be_reselected_after_withdrawal() {
    let rig = Rig::new();
    let (mut a, mut b) = rig.start();
    appoint(&mut a);
    reserve(&mut a, &mut b);
    a.drop_live();
    tick(&mut a, &mut b);
    let p = b.render(b.last_gate, false).unwrap();
    assert!(p
        .rows
        .iter()
        .any(|r| r.text.contains("原端主控不可用，请撤回")));
    assert!(p.rows.iter().all(|r| !r.text.contains("等原端交权")));
    let withdraw = select(&mut b, |k| *k == Action::Withdraw);
    b.handoff_click(withdraw, || true).unwrap();
    tick(&mut a, &mut b);
    let revoke = select(&mut a, |k| matches!(k, Action::Revoke));
    a.save(revoke, || true).unwrap();
    appoint(&mut a);
    assert!(a.current());
}

#[path = "recovery_tests.rs"]
mod recovery_tests;

#[path = "recovery_link_tests.rs"]
mod recovery_link_tests;

#[path = "dispatch_link_tests.rs"]
mod dispatch_link_tests;
#[path = "dispatch_tests.rs"]
mod dispatch_tests;
