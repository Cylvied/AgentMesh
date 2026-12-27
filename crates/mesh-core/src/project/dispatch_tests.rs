//! Faults around the last permission, the one-use claim and completed return.
//! Two independent real journals. No CLI child, network or production profile.
use super::*;
use crate::project::dispatch::Decision;
use mesh_protocol::{
    checklist,
    dispatch::{self as tasks, Phase},
    handoff::Frame,
};
use std::cell::Cell;

fn rig() -> Rig {
    let mut r = Rig::new();
    r.grant.version = tasks::VERSION;
    r.grant.scope = tasks::SCOPE.into();
    for station in [&r.a, &r.b] {
        write(
            &station.data,
            checklist::FILE,
            json!({"version":1,"items":[8,3,8,0,21,3,13,5,13,8]}),
        );
        write(&station.data, FILE, json!(r.grant));
    }
    r
}
fn sync(a: &mut Actor, b: &mut Actor, n: usize) {
    for _ in 0..n {
        tick(a, b)
    }
}
fn choice(c: &mut Actor, label: &str) -> Choice {
    select(c, |action| {
        matches!(action,Action::Task(t) if matches!(
            (label,t), ("issue",Decision::Issue(_))|("accept",Decision::Accept(_))|
            ("permit",Decision::Permit(_))|("cancel",Decision::Cancel(_))
        ))
    })
}
fn click(c: &mut Actor, label: &str) -> String {
    let x = choice(c, label);
    let op = x.operation.clone();
    c.dispatch_click(x, &|| true).unwrap();
    op
}
fn phase(c: &Actor) -> Option<Phase> {
    c.control()
        .unwrap()
        .dispatch
        .as_ref()
        .unwrap()
        .work
        .as_ref()
        .map(|v| v.phase)
}
fn accepted() -> (Rig, Actor, Actor) {
    let r = rig();
    let (mut a, mut b) = r.start();
    appoint(&mut a);
    tick(&mut a, &mut b);
    click(&mut a, "issue");
    tick(&mut a, &mut b);
    click(&mut b, "accept");
    tick(&mut a, &mut b);
    assert_eq!(phase(&a), Some(Phase::Accepted));
    assert_eq!(phase(&b), Some(Phase::Accepted));
    (r, a, b)
}
fn launch_frame(a: &mut Actor, b: &mut Actor) -> Frame {
    click(a, "permit");
    let req = b.exchange(None, || true).unwrap().unwrap();
    let reply = a.exchange(Some(req), || true).unwrap().unwrap();
    assert!(reply.valid());
    assert!(reply.dispatch.as_ref().unwrap().go_for.is_some());
    reply
}
fn no_launch(c: &mut Actor) {
    c.render(c.last_gate, false).unwrap();
    assert!(!c.choices.iter().any(|x| matches!(
        x.action,
        Action::Task(Decision::Permit(_) | Decision::Accept(_) | Decision::Issue(_))
    )));
}

#[test]
fn lost_start_frame_and_delayed_copy_cannot_reopen_an_inflight_action() {
    let (r, mut a, mut b) = accepted();
    let delayed = launch_frame(&mut a, &mut b);
    sync(&mut a, &mut b, 5);
    assert_eq!(b.dispatch.runs, 0);
    assert_eq!(phase(&a), Some(Phase::Permitted));
    assert_eq!(phase(&b), Some(Phase::Accepted));
    assert!(!a.task_handoff_ready() && !b.can_prepare().unwrap());
    assert!(b.exchange(Some(delayed.clone()), || true).is_err());
    drop(a);
    drop(b);
    let (mut a, mut b) = r.start();
    assert!(b.exchange(Some(delayed), || true).is_err());
    sync(&mut a, &mut b, 4);
    no_launch(&mut a);
    no_launch(&mut b);
    assert_eq!(b.dispatch.runs, 0);
    assert_eq!(phase(&a), Some(Phase::Permitted));
    assert_eq!(phase(&b), Some(Phase::Accepted));
}

#[test]
fn late_copies_cannot_invoke_twice_or_duplicate_review_even_after_handoff() {
    let (_r, mut a, mut b) = accepted();
    let frame = launch_frame(&mut a, &mut b);
    b.exchange(Some(frame.clone()), || true).unwrap();
    assert_eq!(phase(&b), Some(Phase::Returned));
    assert_eq!(b.dispatch.runs, 1);
    assert!(b.exchange(Some(frame.clone()), || true).is_err());
    sync(&mut a, &mut b, 4);
    let revisions = (
        a.state().unwrap().version.clone(),
        b.state().unwrap().version.clone(),
    );
    sync(&mut a, &mut b, 12);
    assert_eq!(
        revisions,
        (
            a.state().unwrap().version.clone(),
            b.state().unwrap().version.clone()
        )
    );
    assert_eq!(phase(&a), Some(Phase::Pending));
    assert_eq!(phase(&b), Some(Phase::Pending));
    assert!(a.state().unwrap().reviews.is_empty());
    reserve(&mut a, &mut b);
    freeze(&mut a);
    sync(&mut a, &mut b, 5);
    assert_eq!(role(&b), "managing");
    assert!(b.exchange(Some(frame), || true).is_err());
    sync(&mut a, &mut b, 3);
    assert_eq!(b.dispatch.runs, 1);
    no_launch(&mut b);
    assert_eq!(a.dispatch_status().unwrap()["pending"], 1);
    assert_eq!(b.dispatch_status().unwrap()["pending"], 1);
    assert_eq!(b.dispatch_status().unwrap()["runs_since_start"], 1);
    assert_eq!(a.dispatch_status().unwrap()["runs_since_start"], 0);
}

#[test]
fn stale_acceptance_after_executor_restart_cannot_supply_a_fresh_start() {
    let (r, mut a, b) = accepted();
    let previous = choice(&mut a, "permit");
    drop(b);
    let mut b = open(&r.b).unwrap();
    sync(&mut a, &mut b, 4);
    assert!(a.dispatch_click(previous, &|| true).is_err());
    no_launch(&mut a);
    no_launch(&mut b);
    click(&mut a, "cancel");
    sync(&mut a, &mut b, 3);
    assert_eq!(phase(&b), Some(Phase::Cancelled));
    assert_eq!(b.dispatch.runs, 0);
    assert!(b.task_handoff_ready());
}

#[test]
fn cancellation_overtakes_a_lost_notice_and_old_acceptance_never_resurrects_it() {
    for seen in [false, true] {
        let r = rig();
        let (mut a, mut b) = r.start();
        appoint(&mut a);
        tick(&mut a, &mut b);
        click(&mut a, "issue");
        let delayed = if seen {
            tick(&mut a, &mut b);
            click(&mut b, "accept");
            b.exchange(None, || true).unwrap()
        } else {
            None
        };
        click(&mut a, "cancel");
        if let Some(d) = delayed {
            let answer = a.exchange(Some(d), || true).unwrap().unwrap();
            b.exchange(Some(answer), || true).unwrap();
        }
        sync(&mut a, &mut b, 3);
        assert_eq!(phase(&a), Some(Phase::Cancelled));
        assert_eq!(phase(&b), Some(Phase::Cancelled));
        assert_eq!(b.dispatch.runs, 0);
        assert!(a.task_handoff_ready());
        no_launch(&mut a);
    }
}

#[test]
fn local_pause_after_permission_prevents_unsent_start_even_if_resumed_immediately() {
    let (_r, mut a, mut b) = accepted();
    click(&mut a, "permit");
    for action in [Action::Pause, Action::Resume] {
        let c = select(&mut a, |k| k == &action);
        a.save(c, || true).unwrap();
    }
    sync(&mut a, &mut b, 5);
    assert_eq!(phase(&a), Some(Phase::Permitted));
    assert_eq!(b.dispatch.runs, 0);
    no_launch(&mut a);
}

#[test]
fn a_completed_return_survives_a_new_pause_and_the_loss_of_both_processes() {
    let (r, mut a, mut b) = accepted();
    let frame = launch_frame(&mut a, &mut b);
    b.exchange(Some(frame), || true).unwrap();
    assert_eq!(b.dispatch.runs, 1);
    let stop = select(&mut a, |k| matches!(k, Action::Pause));
    a.save(stop, || true).unwrap();
    drop(a);
    drop(b);
    let (mut a, mut b) = r.start();
    sync(&mut a, &mut b, 5);
    assert!(a.state().unwrap().paused);
    assert_eq!(phase(&a), Some(Phase::Pending));
    assert_eq!(phase(&b), Some(Phase::Pending));
    assert_eq!(b.dispatch.runs, 0);
    assert_eq!(b.dispatch_status().unwrap()["executions"], 1);
    assert_eq!(b.dispatch_status().unwrap()["runs_since_start"], 0);
    assert!(a.task_handoff_ready());
}

#[test]
fn a_stop_from_an_older_menu_revokes_the_unsent_one_shot_permit() {
    let (_r, mut a, mut b) = accepted();
    let (mut q, _stop) = queues();
    let panel = a.render(a.last_gate, false).unwrap();
    let earlier = token(&panel, "暂停此项目");
    q.port.publish(panel);
    click(&mut a, "permit");
    q.port.click(&earlier);
    let delayed = q.control.try_recv().unwrap();
    a.click(delayed, &q, &basic_launch(), &mut None).unwrap();
    assert!(a.state().unwrap().paused);
    let resume = select(&mut a, |k| matches!(k, Action::Resume));
    a.save(resume, || true).unwrap();
    sync(&mut a, &mut b, 4);
    assert_eq!(b.dispatch.runs, 0);
    assert_eq!(phase(&a), Some(Phase::Permitted));
}

#[test]
fn a_lost_guard_after_the_durable_claim_cannot_become_a_second_permission() {
    let (r, mut a, mut b) = accepted();
    let go = launch_frame(&mut a, &mut b);
    let count = Cell::new(0);
    // Receive, initial intent and last write check succeed. The host gate
    // closes before computation. A claim never asserts a completed execution.
    let failed = b.exchange(Some(go), || {
        let n = count.get() + 1;
        count.set(n);
        n <= 3
    });
    assert!(failed.is_err());
    assert_eq!(phase(&b), Some(Phase::Claimed));
    assert!(b.dispatch_status().unwrap()["executions"].is_null());
    assert_eq!(b.dispatch.runs, 0);
    drop(b);
    let mut b = open(&r.b).unwrap();
    sync(&mut a, &mut b, 5);
    no_launch(&mut a);
    no_launch(&mut b);
    assert!(!b.can_prepare().unwrap());
    assert_eq!(phase(&b), Some(Phase::Claimed));
    assert_eq!(b.dispatch.runs, 0);
}

#[test]
fn a_new_checklist_even_with_equal_logical_contents_is_not_the_enrolled_file() {
    let (r, mut a, mut b) = accepted();
    let go = launch_frame(&mut a, &mut b);
    write(
        &r.b.data,
        checklist::FILE,
        json!({"version":1,"items":[8,3,8,0,21,3,13,5,13,8]}),
    );
    assert_eq!(b.policy.gate(), None);
    assert!(b.exchange(Some(go), || true).is_err());
    assert_eq!(b.dispatch.runs, 0);
    drop(b);
    assert!(open(&r.b).is_err());
}

#[test]
fn wrong_summary_even_if_plausible_never_creates_pending_work() {
    let (_r, mut a, mut b) = accepted();
    let go = launch_frame(&mut a, &mut b);
    b.exchange(Some(go), || true).unwrap();
    let mut bad = b.exchange(None, || true).unwrap().unwrap();
    let report = bad.dispatch.as_mut().unwrap();
    let result = report
        .ledger
        .work
        .as_mut()
        .unwrap()
        .result
        .as_mut()
        .unwrap();
    result.sum_squares += 2;
    assert!(result.valid());
    assert!(bad.valid());
    assert!(a.exchange(Some(bad), || true).is_err());
    assert_eq!(phase(&a), Some(Phase::Permitted));
    assert_eq!(a.dispatch_status().unwrap()["pending"], 0);
    sync(&mut a, &mut b, 5);
    assert_eq!(phase(&a), Some(Phase::Pending));
    assert_eq!(b.dispatch.runs, 1);
}

#[test]
fn old_authority_or_a_changed_baseline_requires_cancellation_not_release() {
    for action in [Action::Revoke, Action::Submit("a".repeat(40))] {
        let (_r, mut a, mut b) = accepted();
        let stale = choice(&mut a, "permit");
        let edit = select(&mut a, |x| x == &action);
        a.save(edit, || true).unwrap();
        if matches!(action, Action::Revoke) {
            appoint(&mut a)
        }
        sync(&mut a, &mut b, 3);
        assert!(a.dispatch_click(stale, &|| true).is_err());
        no_launch(&mut a);
        click(&mut a, "cancel");
        sync(&mut a, &mut b, 3);
        assert!(a.task_handoff_ready());
        assert_eq!(b.dispatch.runs, 0);
    }
}

#[test]
fn v3_rejects_downgrade_and_an_old_pair_cannot_receive_task_reports() {
    let r = rig();
    let (mut a, mut b) = r.start();
    let mut req = b.exchange(None, || true).unwrap().unwrap();
    assert!(req.dispatch.take().is_some());
    assert_eq!(a.exchange(Some(req), || true), Err(Error::Denied));
    drop(a);
    drop(b);
    let mut old = r.grant;
    old.version = 1;
    old.scope = SCOPE.into();
    write(&r.a.data, FILE, json!(old));
    assert!(open(&r.a).is_err());
    let old_pair = Rig::new();
    let (mut a, mut b) = old_pair.start();
    let mut req = b.exchange(None, || true).unwrap().unwrap();
    req.dispatch = Some(Box::new(tasks::Report {
        instance: id(),
        ledger: tasks::Ledger {
            input: tasks::Input {
                digest: "e".repeat(64),
                count: 4,
                codex: false,
            },
            work: None,
        },
        restricted: false,
        go_for: None,
    }));
    assert!(req.valid());
    assert_eq!(a.exchange(Some(req), || true), Err(Error::Denied));
}

#[test]
fn a_late_peer_stop_keeps_a_real_result_but_closes_the_gate_even_after_restart() {
    let (r, mut a, mut b) = accepted();
    let old = b.state().unwrap().version.clone();
    let go = launch_frame(&mut a, &mut b);
    b.exchange(Some(go), || true).unwrap();
    b.journal.fence_stale_stop(id(), &old).unwrap();
    sync(&mut a, &mut b, 4);
    assert!(a.peer_restricted());
    assert!(a.state().unwrap().paused);
    assert!(!a.task_handoff_ready() && !b.can_prepare().unwrap());
    assert_eq!(phase(&a), Some(Phase::Pending));
    assert_eq!(phase(&b), Some(Phase::Pending));
    assert_eq!(b.dispatch.runs, 1);
    drop(a);
    drop(b);
    let (mut a, mut b) = r.start();
    sync(&mut a, &mut b, 2);
    assert!(!a.state().unwrap().manages());
    assert!(a.peer_restricted() && a.state().unwrap().paused);
    assert_eq!(phase(&b), Some(Phase::Pending));
    assert_eq!(b.dispatch.runs, 0);
}

#[test]
fn an_inflight_discrepancy_is_visible_on_both_sides() {
    let (_r, mut a, mut b) = accepted();
    let _lost = launch_frame(&mut a, &mut b);
    sync(&mut a, &mut b, 4);
    for site in [&mut a, &mut b] {
        let panel = site.render(site.last_gate, false).unwrap();
        assert!(panel.rows.iter().any(|r| r.text.contains("结果待核实")));
        assert_eq!(site.dispatch_status().unwrap()["uncertain"], true);
        assert!(!site.task_handoff_ready());
    }
}

#[test]
fn a_lost_start_stays_uncertain_offline_and_after_reopening_the_worker() {
    use mesh_platform::project_view::recovery::OFFLINE;
    let (r, mut a, mut b) = accepted();
    let late = launch_frame(&mut a, &mut b);
    sync(&mut a, &mut b, 3);
    fn unclaimed(worker: &mut Actor) {
        let panel = worker.render(worker.last_gate, false).unwrap();
        let status = worker.dispatch_status().unwrap();
        assert_eq!(status["uncertain"], true);
        assert!(worker.control().unwrap().permit_seen);
        assert_eq!(status["executions"], 0);
        assert_eq!(status["runs_since_start"], 0);
        assert_eq!(phase(worker), Some(Phase::Accepted));
        assert!(panel.rows.iter().any(|r| r.text.contains("结果待核实")));
        assert!(panel
            .rows
            .iter()
            .any(|r| r.text.contains("已放行") && r.text.contains("未领取")));
        for text in ["等主控端确认开工", "须由主控端取消"] {
            assert!(!panel.rows.iter().any(|r| r.text.contains(text)));
        }
        no_launch(worker);
        assert!(!worker.task_handoff_ready());
    }
    unclaimed(&mut b);
    let marker = r.b.data.join(OFFLINE);
    write_private_atomic(&marker, b"offline").unwrap();
    assert!(b.refresh_link(b.last_gate));
    assert!(!b.connected());
    unclaimed(&mut b);
    drop(b);
    let mut b = open(&r.b).unwrap();
    unclaimed(&mut b);
    std::fs::remove_file(marker).unwrap();
    assert!(b.exchange(Some(late), || true).is_err());
    sync(&mut a, &mut b, 4);
    unclaimed(&mut b);
    assert_eq!(phase(&a), Some(Phase::Permitted));
    no_launch(&mut a);
    assert!(!a
        .choices
        .iter()
        .any(|v| matches!(v.action, Action::Task(Decision::Cancel(_)))));
}

#[test]
fn a_plain_acceptance_remains_distinct_from_an_observed_permission() {
    let (_r, mut a, mut b) = accepted();
    let version = b.state().unwrap().version.clone();
    b.exchange.reset_ownership();
    b.dispatch.forget();
    assert_eq!(b.dispatch_status().unwrap()["uncertain"], false);
    assert_eq!(a.dispatch_status().unwrap()["uncertain"], false);
    sync(&mut a, &mut b, 4);
    assert_eq!(b.dispatch_status().unwrap()["uncertain"], false);
    assert_eq!(b.state().unwrap().version, version);
    assert_eq!(b.dispatch.runs, 0);
    let first = launch_frame(&mut a, &mut b);
    b.exchange(Some(first), || true).unwrap();
    sync(&mut a, &mut b, 5);
    assert_eq!(b.dispatch.runs, 1);
    assert_eq!(phase(&a), Some(Phase::Pending));
}

#[test]
fn a_permission_fact_may_precede_the_only_live_echo_in_the_reverse_direction() {
    let r = rig();
    let (mut a, mut b) = r.start();
    appoint(&mut a);
    reserve(&mut a, &mut b);
    freeze(&mut a);
    sync(&mut a, &mut b, 6);
    click(&mut b, "issue");
    tick(&mut a, &mut b);
    click(&mut a, "accept");
    tick(&mut a, &mut b);
    click(&mut b, "permit");
    let report = b.exchange(None, || true).unwrap().unwrap();
    assert!(report.dispatch.as_ref().unwrap().go_for.is_none());
    let request = a.exchange(Some(report), || true).unwrap().unwrap();
    assert_eq!(phase(&a), Some(Phase::Accepted));
    assert_eq!(a.state().unwrap().last.action, "permit_seen");
    assert_eq!(a.state().unwrap().operator_receipt().action, "accept");
    assert_eq!(a.dispatch_status().unwrap()["uncertain"], true);
    assert_eq!(a.dispatch.runs, 0);
    b.exchange(Some(request), || true).unwrap();
    let go = b.exchange(None, || true).unwrap().unwrap();
    assert!(go.dispatch.as_ref().unwrap().go_for.is_some());
    let returned = a.exchange(Some(go), || true).unwrap().unwrap();
    b.exchange(Some(returned), || true).unwrap();
    sync(&mut a, &mut b, 5);
    assert_eq!(a.dispatch.runs, 1);
    assert_eq!(a.dispatch_status().unwrap()["uncertain"], false);
    assert_eq!(phase(&a), Some(Phase::Pending));
    assert_eq!(phase(&b), Some(Phase::Pending));
}

#[test]
fn an_intervening_local_stop_records_the_permission_but_cannot_claim() {
    let (r, mut a, mut b) = accepted();
    let go = launch_frame(&mut a, &mut b);
    let mut old = b.state().unwrap().version.clone();
    old.revision -= 1;
    b.journal.fence_stale_stop(id(), &old).unwrap();
    b.exchange(Some(go), || true).unwrap();
    assert!(b.control().unwrap().pending_stop);
    assert!(b.control().unwrap().permit_seen);
    let version = b.state().unwrap().version.clone();
    sync(&mut a, &mut b, 4);
    assert_eq!(b.dispatch.runs, 0);
    assert_eq!(phase(&b), Some(Phase::Accepted));
    assert!(a.peer_restricted());
    // The only further change is the peer's matching restriction.
    assert!(b.peer_restricted());
    assert_eq!(b.state().unwrap().version.revision, version.revision + 1);
    sync(&mut a, &mut b, 3);
    assert_eq!(b.state().unwrap().version.revision, version.revision + 1);
    drop(b);
    let mut b = open(&r.b).unwrap();
    assert!(b.control().unwrap().permit_seen);
    assert_eq!(b.dispatch_status().unwrap()["uncertain"], true);
    no_launch(&mut b);
}

#[path = "codex_run_tests.rs"]
mod codex_run_tests;
