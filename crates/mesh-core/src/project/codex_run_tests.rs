//! Two private project registers, one real partner delivery database, no CLI.
//! The host records sends at the same ticket boundary as the stdio adapter.
use super::*;
use crate::project::worker::{Host, Ticket};
use checklist::{Checklist, Summary};
use mesh_platform::project_view::recovery::OFFLINE;
use mesh_store::delivery::Status;

const NUMBERS: [u32; 6] = [2, 3, 2, 7, 0, 1];

fn model_rig() -> Rig {
    let mut r = Rig::new();
    r.grant.version = tasks::CODEX_VERSION;
    r.grant.scope = tasks::CODEX_SCOPE.into();
    for f in [&r.a, &r.b] {
        write(&f.data, FILE, json!(r.grant));
        write(
            &f.data,
            checklist::FILE,
            json!({"version":1,"items":NUMBERS}),
        );
    }
    r
}

#[derive(Clone, Copy)]
enum Reply {
    Good,
    AfterSend,
    Lost,
    Incorrect,
}

#[derive(Default)]
struct Probe {
    sessions: AtomicUsize,
    calls: AtomicUsize,
    entered: AtomicBool,
    delay: AtomicBool,
    unavailable: AtomicBool,
}

impl Probe {
    fn wait_if_delayed(&self, cancelled: &AtomicBool) -> Result<(), ()> {
        let start = Instant::now();
        while self.delay.load(Ordering::SeqCst) {
            if start.elapsed() > Duration::from_secs(3) || cancelled.load(Ordering::SeqCst) {
                return Err(());
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        Ok(())
    }
    fn check(&self, sessions: usize, calls: usize) {
        assert_eq!(self.sessions.load(Ordering::SeqCst), sessions);
        assert_eq!(self.calls.load(Ordering::SeqCst), calls);
    }
}

struct Synthetic {
    instance: String,
    probe: Arc<Probe>,
    reply: Reply,
}

impl Host for Synthetic {
    fn fingerprint(&self) -> &str {
        &self.instance
    }
    fn available(&mut self) -> bool {
        !self.probe.unavailable.load(Ordering::SeqCst)
    }
    fn run(self: Box<Self>, list: Checklist, pass: Ticket) -> Result<(String, Summary), ()> {
        assert_eq!(list.model_items(), Some(NUMBERS.as_slice()));
        self.probe.entered.store(true, Ordering::SeqCst);
        // Permit deterministic interruptions before or after the unique write.
        let cancelled = pass.guard.cancelled.clone();
        if !matches!(self.reply, Reply::AfterSend) {
            self.probe.wait_if_delayed(&cancelled)?;
        }
        pass.begin()?;
        self.probe.calls.fetch_add(1, Ordering::SeqCst);
        let mut result = list.run();
        match self.reply {
            Reply::AfterSend => self.probe.wait_if_delayed(&cancelled)?,
            Reply::Lost => return Err(()),
            Reply::Incorrect => {
                result.sum_squares += 2;
                assert!(result.valid() && !list.verifies(&result));
            }
            Reply::Good => {}
        }
        Ok((label(&id()), result))
    }
}

fn install(b: &mut Actor, probe: &Arc<Probe>, reply: Reply) {
    let probe = probe.clone();
    b.delivery.as_mut().unwrap().launch = Some(Arc::new(move |permit| {
        assert!(permit.active());
        probe.sessions.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(Synthetic {
            instance: label(&id()),
            probe: probe.clone(),
            reply,
        }))
    }));
}

fn poll(b: &mut Actor, done: impl Fn(&Actor) -> bool) {
    let start = Instant::now();
    loop {
        b.refresh_delivery().unwrap();
        if done(b) {
            return;
        }
        assert!(
            start.elapsed() < Duration::from_secs(3),
            "stalled at {:?}",
            phase(b)
        );
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn receipt(b: &Actor) -> &Status {
    b.delivery.as_ref().unwrap().status().unwrap()
}

fn click_twice(c: &mut Actor, action: &str) {
    let ticket = choice(c, action);
    c.dispatch_click(ticket.clone(), &|| true).unwrap();
    let revision = c.state().unwrap().version.clone();
    assert!(c.dispatch_click(ticket, &|| true).is_err());
    assert_eq!(c.state().unwrap().version, revision);
}

fn ready_model(reply: Reply) -> (Rig, Actor, Actor, Arc<Probe>) {
    let r = model_rig();
    let (mut a, mut b) = r.start();
    assert!(a.delivery.is_none());
    let probe = Arc::new(Probe::default());
    install(&mut b, &probe, reply);
    appoint(&mut a);
    tick(&mut a, &mut b);
    click_twice(&mut a, "issue");
    tick(&mut a, &mut b);
    probe.check(0, 0);
    click_twice(&mut b, "accept");
    assert!(b.control().unwrap().engaged);
    assert_eq!(phase(&b), Some(Phase::Offered));
    no_launch(&mut a);
    no_launch(&mut b);
    poll(&mut b, |c| phase(c) == Some(Phase::Accepted));
    assert_eq!(b.state().unwrap().operator_receipt().action, "engage");
    assert!(b.control().unwrap().delivery.is_some());
    assert!(!receipt(&b).claimed);
    tick(&mut a, &mut b);
    assert_eq!(phase(&a), Some(Phase::Accepted));
    probe.check(1, 0);
    (r, a, b, probe)
}

fn finish(b: &mut Actor) {
    poll(b, |c| !c.delivery.as_ref().unwrap().running());
    b.refresh_delivery().unwrap();
}

#[test]
fn one_model_receipt_survives_replays_handoff_and_restart() {
    let (r, mut a, mut b, probe) = ready_model(Reply::Good);
    for site in [&mut a, &mut b] {
        let panel = site.render(site.last_gate, false).unwrap();
        assert!(!panel.rows.iter().any(|row| row.text.contains("内置核对")));
        assert!(panel
            .rows
            .iter()
            .any(|row| row.text.contains("订阅") && row.text.contains("1 回合")));
    }
    b.check_last().unwrap();
    assert!(b.message.contains("承接") && !b.message.contains("未知"));
    let reservation = receipt(&b).clone();
    let before = choice(&mut a, "permit");
    let go = launch_frame(&mut a, &mut b);
    assert!(a.dispatch_click(before, &|| true).is_err());
    b.exchange(Some(go.clone()), || true).unwrap();
    assert_eq!(phase(&b), Some(Phase::Claimed));
    assert!(receipt(&b).claimed);
    assert!(b.exchange(Some(go.clone()), || true).is_err());
    finish(&mut b);
    assert_eq!(phase(&b), Some(Phase::Returned));
    let proof = receipt(&b).clone();
    assert_eq!(
        (&proof.host, &proof.message),
        (&reservation.host, &reservation.message)
    );
    assert!(proof.turn.is_some());
    assert_eq!(
        proof.result,
        Some(Summary {
            count: 6,
            distinct: 5,
            sum: 15,
            sum_squares: 67
        })
    );
    let request = b.exchange(None, || true).unwrap().unwrap();
    let wire = serde_json::to_string(&request).unwrap();
    let status = b.dispatch_status().unwrap();
    assert_eq!(status["model_turn_limit"], 1);
    assert_eq!(status["turn_confirmed"], true);
    assert_eq!(status["delivery_id"], proof.message[..8]);
    for field in [&proof.host, &proof.message, proof.turn.as_ref().unwrap()] {
        assert!(!wire.contains(field) && !status.to_string().contains(field));
    }
    let answer = a.exchange(Some(request.clone()), || true).unwrap().unwrap();
    b.exchange(Some(answer), || true).unwrap();
    let _ = a.exchange(Some(request), || true);
    sync(&mut a, &mut b, 4);
    let rev = a.state().unwrap().version.clone();
    sync(&mut a, &mut b, 4);
    assert_eq!(a.state().unwrap().version, rev);
    assert_eq!(a.dispatch_status().unwrap()["pending"], 1);
    assert_eq!(b.dispatch_status().unwrap()["runs_since_start"], 1);
    probe.check(1, 1);
    reserve(&mut a, &mut b);
    freeze(&mut a);
    sync(&mut a, &mut b, 5);
    assert_eq!(role(&b), "managing");
    drop((a, b));
    let (mut a, mut b) = r.start();
    install(&mut b, &probe, Reply::Good);
    assert!(b.exchange(Some(go), || true).is_err());
    sync(&mut a, &mut b, 4);
    assert_eq!(receipt(&b), &proof);
    assert_eq!(b.dispatch_status().unwrap()["executions"], 1);
    for actor in [&mut a, &mut b] {
        actor.refresh_delivery().unwrap();
        let status = actor.dispatch_status().unwrap();
        assert_eq!(status["runs_since_start"], 0);
        assert_eq!(status["pending"], 1);
        assert_eq!(status["result"], json!(proof.result));
        assert_eq!(phase(actor), Some(Phase::Pending));
        no_launch(actor);
    }
    probe.check(1, 1);
}

#[test]
fn lost_start_and_unclaimed_permission_never_wake_a_worker() {
    let (r, mut a, mut b, probe) = ready_model(Reply::Good);
    let delayed = launch_frame(&mut a, &mut b);
    sync(&mut a, &mut b, 4);
    assert!(b.control().unwrap().permit_seen);
    assert!(b.exchange(Some(delayed.clone()), || true).is_err());
    assert!(!receipt(&b).claimed);
    drop((a, b));
    let (mut a, mut b) = r.start();
    install(&mut b, &probe, Reply::Good);
    assert!(b.exchange(Some(delayed), || true).is_err());
    sync(&mut a, &mut b, 4);
    b.refresh_delivery().unwrap();
    assert_eq!(phase(&b), Some(Phase::Accepted));
    assert_eq!(b.dispatch_status().unwrap()["uncertain"], true);
    assert!(!receipt(&b).claimed);
    no_launch(&mut a);
    no_launch(&mut b);
    probe.check(1, 0);
}

#[test]
fn a_lost_or_invalid_completion_never_falls_back_to_the_builtin_worker() {
    for reply in [Reply::Lost, Reply::Incorrect] {
        let (r, mut a, mut b, probe) = ready_model(reply);
        let go = launch_frame(&mut a, &mut b);
        b.exchange(Some(go.clone()), || true).unwrap();
        finish(&mut b);
        probe.check(1, 1);
        let unknown = receipt(&b).clone();
        assert!(unknown.claimed && unknown.result.is_none() && unknown.turn.is_none());
        sync(&mut a, &mut b, 4);
        assert_eq!(b.dispatch_status().unwrap()["worker_stage"], "unknown");
        drop((a, b));
        let (mut a, mut b) = r.start();
        install(&mut b, &probe, Reply::Good);
        assert!(b.exchange(Some(go), || true).is_err());
        sync(&mut a, &mut b, 4);
        b.refresh_delivery().unwrap();
        assert_eq!(phase(&a), Some(Phase::Permitted));
        assert_eq!(phase(&b), Some(Phase::Claimed));
        assert_eq!(receipt(&b), &unknown);
        let menu = a.render(a.last_gate, false).unwrap();
        assert!(menu.rows.iter().any(|r| r.text.contains("对端已领取")
            && r.text.contains("结果待核实")
            && r.text.contains("不会自动重试")));
        for actor in [&mut a, &mut b] {
            let status = actor.dispatch_status().unwrap();
            assert_eq!(status["pending"], 0);
            assert_eq!(status["uncertain"], true);
            assert!(!actor.task_handoff_ready());
            no_launch(actor);
        }
        probe.check(1, 1);
    }
}

#[test]
fn an_interruption_between_claim_and_pipe_write_consumes_the_ticket() {
    let (r, mut a, mut b, probe) = ready_model(Reply::Good);
    probe.delay.store(true, Ordering::SeqCst);
    let go = launch_frame(&mut a, &mut b);
    b.exchange(Some(go.clone()), || true).unwrap();
    poll(&mut b, |_| probe.entered.load(Ordering::SeqCst));
    assert_eq!(phase(&b), Some(Phase::Claimed));
    assert!(receipt(&b).claimed);
    probe.check(1, 0);
    let path = r.b.data.join(OFFLINE);
    write_private_atomic(&path, b"offline").unwrap();
    b.refresh_link(b.last_gate);
    assert!(!b.connected());
    b.refresh_delivery().unwrap();
    // Even a fast reconnect cannot make the old check pass again.
    std::fs::remove_file(path).unwrap();
    sync(&mut a, &mut b, 3);
    assert!(b.connected());
    probe.delay.store(false, Ordering::SeqCst);
    finish(&mut b);
    drop((a, b));
    let (mut a, mut b) = r.start();
    install(&mut b, &probe, Reply::Good);
    assert!(b.exchange(Some(go), || true).is_err());
    sync(&mut a, &mut b, 3);
    b.refresh_delivery().unwrap();
    assert_eq!(phase(&b), Some(Phase::Claimed));
    assert_eq!(b.dispatch_status().unwrap()["uncertain"], true);
    assert!(receipt(&b).claimed && receipt(&b).result.is_none());
    no_launch(&mut a);
    no_launch(&mut b);
    probe.check(1, 0);
}

#[test]
fn an_expired_session_cannot_be_replaced_under_the_old_acceptance() {
    let (r, mut a, mut b, probe) = ready_model(Reply::Good);
    let old = choice(&mut a, "permit");
    probe.unavailable.store(true, Ordering::SeqCst);
    b.refresh_delivery().unwrap();
    assert!(!b.delivery.as_ref().unwrap().ready());
    sync(&mut a, &mut b, 3);
    assert!(a.dispatch_click(old, &|| true).is_err());
    drop(b);
    let mut b = open(&r.b).unwrap();
    probe.unavailable.store(false, Ordering::SeqCst);
    install(&mut b, &probe, Reply::Good);
    sync(&mut a, &mut b, 4);
    no_launch(&mut a);
    no_launch(&mut b);
    click(&mut a, "cancel");
    sync(&mut a, &mut b, 3);
    assert_eq!(phase(&b), Some(Phase::Cancelled));
    assert!(!receipt(&b).claimed);
    assert!(a.task_handoff_ready());
    probe.check(1, 0);
}

#[test]
fn the_worker_grant_is_bounded_and_cannot_follow_a_reversed_handoff() {
    for items in [json!([100]), json!(vec![0; 17])] {
        let r = model_rig();
        write(
            &r.b.data,
            checklist::FILE,
            json!({"version":1,"items":items}),
        );
        assert!(open(&r.b).is_err());
    }
    let r = model_rig();
    write(
        &r.a.data,
        checklist::FILE,
        json!({"version":1,"items":[2,3,2,7,1,0]}),
    );
    let (mut a, mut b) = r.start();
    appoint(&mut a);
    tick(&mut a, &mut b);
    assert_eq!(a.dispatch_status().unwrap()["matched"], false);
    no_launch(&mut a);

    let r = model_rig();
    let (mut a, mut b) = r.start();
    ready(&mut a, &mut b);
    sync(&mut a, &mut b, 5);
    assert_eq!(role(&b), "managing");
    assert_eq!(phase(&b), None);
    assert!(b.current() && b.reconciled());
    no_launch(&mut b);
}

#[test]
fn a_builtin_enrollment_cannot_supply_a_model_grant_or_receive_its_frames() {
    let r = rig();
    let (a, b) = r.start();
    assert!(a.delivery.is_none() && b.delivery.is_none());
    drop((a, b));
    let model = Grant {
        version: tasks::CODEX_VERSION,
        scope: tasks::CODEX_SCOPE.into(),
        ..r.grant.clone()
    };
    write(&r.b.data, FILE, json!(model));
    assert!(open(&r.b).is_err());
    // Same stations, epoch, node pins, list and application version. Only
    // the authorized runner differs, so the histories must not match.
    let other = model_rig();
    let builtin = Grant {
        version: tasks::VERSION,
        scope: tasks::SCOPE.into(),
        ..other.grant.clone()
    };
    write(&other.a.data, FILE, json!(builtin));
    let mut a = open(&other.a).unwrap();
    let mut sender = open(&other.b).unwrap();
    let request = sender.exchange(None, || true).unwrap().unwrap();
    assert!(request.valid());
    assert!(a.exchange(Some(request), || true).is_err());
    assert!(a.delivery.is_none() && phase(&a).is_none());
    let invalid = model_rig();
    let wrong = Grant {
        version: tasks::VERSION,
        ..invalid.grant
    };
    write(&invalid.a.data, FILE, json!(wrong));
    assert!(open(&invalid.a).is_err());
}

#[test]
fn completion_after_disconnect_survives_restart_and_only_repairs_the_return() {
    let (r, mut a, mut b, probe) = ready_model(Reply::AfterSend);
    probe.delay.store(true, Ordering::SeqCst);
    let go = launch_frame(&mut a, &mut b);
    b.exchange(Some(go), || true).unwrap();
    poll(&mut b, |_| probe.calls.load(Ordering::SeqCst) == 1);
    let path = r.b.data.join(OFFLINE);
    write_private_atomic(&path, b"offline").unwrap();
    b.refresh_link(b.last_gate);
    b.refresh_delivery().unwrap();
    assert!(!b.connected() && receipt(&b).result.is_none());
    probe.delay.store(false, Ordering::SeqCst);
    finish(&mut b);
    let offline = receipt(&b).clone();
    assert!(offline.result.is_some() && offline.turn.is_some());
    assert_eq!(phase(&b), Some(Phase::Returned));
    assert_eq!(a.dispatch_status().unwrap()["pending"], 0);
    drop((a, b));
    std::fs::remove_file(path).unwrap();
    let (mut a, mut b) = r.start();
    install(&mut b, &probe, Reply::Good);
    sync(&mut a, &mut b, 5);
    assert_eq!(phase(&a), Some(Phase::Pending));
    assert_eq!(phase(&b), Some(Phase::Pending));
    assert_eq!(receipt(&b), &offline);
    assert_eq!(b.dispatch_status().unwrap()["runs_since_start"], 0);
    assert_eq!(
        a.dispatch_status().unwrap()["result"],
        json!(offline.result)
    );
    probe.check(1, 1);
}

// A real worker can be waiting on its subscription query while the manager
// changes the project. Check the actual admission object between two polls.
fn interrupt_preparation(change: Option<Action>) {
    use std::sync::mpsc::sync_channel;
    const LIMIT: Duration = Duration::from_secs(3);
    let r = model_rig();
    let (mut a, mut b) = r.start();
    let (entered, pending) = sync_channel(1);
    let (checked, result) = sync_channel(1);
    b.delivery.as_mut().unwrap().launch = Some(Arc::new(move |permit| {
        let (resume, wait) = sync_channel(1);
        entered.send((permit.active(), resume)).unwrap();
        wait.recv_timeout(LIMIT).unwrap();
        checked.send(permit.active()).unwrap();
        Err("stopped before thread creation")
    }));
    appoint(&mut a);
    tick(&mut a, &mut b);
    click(&mut a, "issue");
    tick(&mut a, &mut b);
    click(&mut b, "accept");
    let (valid, resume) = pending.recv_timeout(LIMIT).unwrap();
    assert!(valid);
    if let Some(action) = &change {
        let decision = select(&mut a, |x| x == action);
        a.save(decision, || true).unwrap();
    } else {
        click(&mut a, "cancel");
    }
    // The actual coordinator refreshes before it handles a received frame.
    b.refresh_delivery().unwrap();
    assert!(b.delivery.as_ref().unwrap().preparing());
    tick(&mut a, &mut b);
    match change {
        None => assert_eq!(phase(&b), Some(Phase::Cancelled)),
        Some(Action::Pause) => assert!(b.remote_leader().unwrap().paused),
        Some(Action::Revoke) => assert!(b.remote_leader().is_none()),
        _ => unreachable!(),
    }
    resume.send(()).unwrap();
    assert!(!result.recv_timeout(LIMIT).unwrap());
    b.refresh_delivery().unwrap();
    let d = b.delivery.as_ref().unwrap();
    assert!(!d.preparing() && !d.ready() && d.status().is_none());
    assert_eq!(d.calls(), 0);
}

#[test]
fn cancellation_closes_preparation_admission_in_the_same_exchange() {
    interrupt_preparation(None);
}

#[test]
fn pause_closes_preparation_admission_in_the_same_exchange() {
    interrupt_preparation(Some(Action::Pause));
}

#[test]
fn revocation_closes_preparation_admission_in_the_same_exchange() {
    interrupt_preparation(Some(Action::Revoke));
}

#[path = "delivery_recovery_tests.rs"]
mod delivery_recovery_tests;
