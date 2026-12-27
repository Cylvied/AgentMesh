//! Exercise both ends of an interrupted recovery with the real controller,
//! private receipt files and two independent journals. No network or vendor CLI.
use super::*;
use mesh_platform::project_view::recovery::{INBOX, OUTBOX};
use mesh_protocol::{
    handoff::{Frame, PAGE},
    recovery::{self, Report},
};

fn enable_recovery(mut rig: Rig) -> Rig {
    rig.grant.version = recovery::VERSION;
    rig.grant.scope = recovery::SCOPE.into();
    for f in [&rig.a, &rig.b] {
        write(&f.data, FILE, json!(rig.grant));
    }
    rig
}

fn sync(a: &mut Actor, b: &mut Actor, rounds: usize) {
    for _ in 0..rounds {
        tick(a, b);
    }
}

fn assert_checkpoint(manager: &Actor, replica: &Actor) {
    let leader = manager.state().unwrap().leader().unwrap();
    assert_eq!(
        manager.control().unwrap().checkpoint.as_ref(),
        Some(&leader)
    );
    assert_eq!(replica.control().unwrap().witnessed.as_ref(), Some(&leader));
}

fn active() -> (Rig, Actor, Actor) {
    let rig = enable_recovery(Rig::new());
    let (mut a, mut b) = rig.start();
    appoint(&mut a);
    sync(&mut a, &mut b, 4);
    assert_checkpoint(&a, &b);
    (rig, a, b)
}

fn set_link(a: &mut Actor, b: &mut Actor, verified: bool) {
    for c in [a, b] {
        c.policy.pair.as_ref().unwrap().set_verified(verified);
        c.refresh_link(c.last_gate);
        c.refresh_recovery();
    }
}

fn restricted(c: &mut Actor, expected: &str) {
    assert_eq!(role(c), expected);
    assert!(!c.state().unwrap().manages());
    let q = serde_json::from_value(lookup(Read::Status {})).unwrap();
    let status = c.read(q, c.last_gate, false).unwrap();
    assert_eq!(status["result"]["handoff"]["management"], false);
    c.render(c.last_gate, false).unwrap();
    assert!(!c.choices.iter().any(|v| matches!(
        v.action,
        Action::Pause
            | Action::Resume
            | Action::Revoke
            | Action::Retire
            | Action::Designate(_)
            | Action::Give(_)
            | Action::Submit(_)
            | Action::Seen(_)
    )));
}

fn retire(c: &mut Actor) {
    let previous = c.control().unwrap().tip.clone();
    let click = select(c, |x| *x == Action::Retire);
    c.recovery_click(click, || true).unwrap();
    c.refresh_recovery();
    restricted(c, "stopped");
    assert!(c.state().unwrap().paused && c.state().unwrap().owner.is_none());
    assert!(!c.current());
    assert_eq!(c.state().unwrap().operator_receipt().action, "retire");
    let control = c.control().unwrap();
    assert_ne!(control.tip, previous);
    assert_eq!(control.recovery_head.as_ref(), Some(&control.tip));
}

fn deliver(from: &Fixture, to: &Fixture, receiver: &mut Actor) {
    let bytes = std::fs::read(from.data.join(OUTBOX)).unwrap();
    write_private_atomic(&to.data.join(INBOX), &bytes).unwrap();
    receiver.refresh_recovery();
}

fn take(c: &mut Actor) -> Owner {
    assert!(c.can_prepare().unwrap());
    let owner = candidate(c);
    let click = select(c, |x| matches!(x, Action::Take(..)));
    c.recovery_click(click.clone(), || true).unwrap();
    assert!(c.recovery_click(click, || true).is_err());
    restricted(c, "recovering");
    assert!(c.state().unwrap().paused);
    assert_eq!(c.state().unwrap().operator_receipt().action, "take");
    owner
}

fn completed(old: &mut Actor, new: &Actor, owner: &Owner) {
    restricted(old, "follower");
    assert_eq!(role(new), "managing");
    let a = old.control().unwrap();
    let b = new.control().unwrap();
    assert!(a.recovery_head.is_some());
    assert_eq!(a.recovery_head, b.recovery_head);
    assert_eq!(a.tip, b.tip);
    assert_eq!(old.state().unwrap().operator_receipt().action, "retire");
    assert_eq!(new.state().unwrap().operator_receipt().action, "take");
    let old = old.state().unwrap();
    let new = new.state().unwrap();
    assert_eq!(old.version.term, new.version.term);
    assert_eq!(old.version.permissions, new.version.permissions);
    assert!(new.paused && old.paused);
    assert_eq!(new.owner.as_ref(), Some(owner));
    assert!(old.items().eq(new.items()));
}

#[test]
fn recovery_requires_new_enrollment_and_a_common_checkpoint() {
    let legacy = Rig::new();
    let (mut a, mut b) = legacy.start();
    appoint(&mut a);
    sync(&mut a, &mut b, 4);
    set_link(&mut a, &mut b, false);
    for c in [&mut a, &mut b] {
        c.render(c.last_gate, false).unwrap();
        assert!(!c
            .choices
            .iter()
            .any(|x| matches!(x.action, Action::Retire | Action::Take(..))));
    }
    drop((a, b));
    let replaced = enable_recovery(legacy);
    assert!(open(&replaced.a).is_err());
    assert!(open(&replaced.b).is_err());

    let rig = enable_recovery(Rig::new());
    let (mut a, mut b) = rig.start();
    appoint(&mut a);
    set_link(&mut a, &mut b, false);
    assert!(a.control().unwrap().checkpoint.is_none());
    a.render(a.last_gate, false).unwrap();
    assert!(!a.choices.iter().any(|v| v.action == Action::Retire));
    assert!(!b.can_prepare().unwrap());
    assert!(!rig.a.data.join(OUTBOX).exists());
}

#[test]
fn h08_loss_of_contact_and_a_previously_selected_candidate_do_not_stop_the_writer() {
    let (rig, mut a, mut b) = active();
    candidate(&mut b);
    let reserve = select(&mut b, |x| matches!(x, Action::Reserve(..)));
    set_link(&mut a, &mut b, false);
    assert!(b.handoff_click(reserve, || true).is_err());
    restricted(&mut b, "follower");
    assert!(!b.can_prepare().unwrap());
    assert!(!b
        .choices
        .iter()
        .any(|v| matches!(v.action, Action::Take(..))));
    assert!(!rig.a.data.join(OUTBOX).exists());

    let submit = select(&mut a, |x| matches!(x, Action::Submit(_)));
    a.save(submit, || true).unwrap();
    assert_eq!(a.state().unwrap().reviews.len(), 1);
    drop((a, b));
    let (mut a, mut b) = (open(&rig.a).unwrap(), open(&rig.b).unwrap());
    set_link(&mut a, &mut b, false);
    assert!(!a.reconciled() && !a.current());
    assert!(!a.can_prepare().unwrap() && !b.can_prepare().unwrap());
    restricted(&mut b, "follower");
    assert!(b.state().unwrap().reviews.is_empty());
}

#[test]
fn evidence_must_match_the_pair_and_the_selected_session_must_still_be_live() {
    let (rig, mut a, mut b) = active();
    let (other, mut x, mut y) = active();
    set_link(&mut x, &mut y, false);
    retire(&mut x);
    set_link(&mut a, &mut b, false);
    deliver(&other.a, &rig.b, &mut b);
    assert!(!b.can_prepare().unwrap());
    restricted(&mut b, "follower");

    retire(&mut a);
    drop(a);
    let mut a = open(&rig.a).unwrap();
    set_link(&mut a, &mut b, false);
    restricted(&mut a, "stopped");
    deliver(&rig.a, &rig.b, &mut b);
    assert!(b.can_prepare().unwrap());
    candidate(&mut b);
    let old = select(&mut b, |x| matches!(x, Action::Take(..)));
    let replacement = Fake::new();
    let alive = replacement.ok.clone();
    b.live = Some(Box::new(replacement));
    assert!(b.recovery_click(old, || true).is_err());
    let stale = select(&mut b, |x| matches!(x, Action::Take(..)));
    alive.store(false, Ordering::SeqCst);
    assert!(b.recovery_click(stale, || true).is_err());
    restricted(&mut b, "follower");
    assert!(b.state().unwrap().owner.is_none());
    take(&mut b);
}

#[test]
fn stopped_writer_republishes_missing_receipt_and_removed_inbox_invalidates_choice() {
    let (rig, mut a, mut b) = active();
    set_link(&mut a, &mut b, false);
    retire(&mut a);
    let receipt = a.state().unwrap().operator_receipt().clone();
    let out = rig.a.data.join(OUTBOX);
    let evidence = std::fs::read(&out).unwrap();
    drop(a);
    std::fs::remove_file(&out).unwrap();
    let mut a = open(&rig.a).unwrap();
    set_link(&mut a, &mut b, false);
    assert!(std::fs::read(&out).unwrap() == evidence);
    assert_eq!(a.state().unwrap().operator_receipt(), &receipt);
    deliver(&rig.a, &rig.b, &mut b);
    candidate(&mut b);
    let stale = select(&mut b, |x| matches!(x, Action::Take(..)));
    std::fs::remove_file(rig.b.data.join(INBOX)).unwrap();
    b.refresh_recovery();
    assert!(b.recovery_click(stale, || true).is_err());
    assert!(!b.can_prepare().unwrap());
    restricted(&mut b, "follower");
    deliver(&rig.a, &rig.b, &mut b);
    let owner = take(&mut b);
    set_link(&mut a, &mut b, true);
    sync(&mut a, &mut b, 7);
    completed(&mut a, &b, &owner);
    assert!(b.state().unwrap().reviews.is_empty());
}

#[test]
fn final_check_fences_interrupted_retirement_and_rechecks_evidence_before_appointment() {
    let (rig, mut a, mut b) = active();
    set_link(&mut a, &mut b, false);
    // The real journal publishes the pending intent before its final check.
    let pending = |f: &Fixture| {
        let pin = std::fs::read(f.root.join("pin")).unwrap();
        serde_json::from_slice::<Value>(&pin).unwrap()["pending"].is_object()
    };
    let stop = select(&mut a, |x| *x == Action::Retire);
    assert_eq!(
        a.recovery_click(stop, || !pending(&rig.a)),
        Err(Error::Changed)
    );
    a.refresh_recovery();
    assert_eq!(role(&a), "managing");
    assert!(a.state().unwrap().paused);
    assert_eq!(a.state().unwrap().last.action, "cancelled");
    assert!(!rig.a.data.join(OUTBOX).exists());

    retire(&mut a);
    deliver(&rig.a, &rig.b, &mut b);
    candidate(&mut b);
    let click = select(&mut b, |x| matches!(x, Action::Take(..)));
    let result = b.recovery_click(click, || {
        if pending(&rig.b) {
            std::fs::remove_file(rig.b.data.join(INBOX)).unwrap();
        }
        true
    });
    assert_eq!(result, Err(Error::Changed));
    drop(b);
    let mut b = open(&rig.b).unwrap();
    restricted(&mut b, "follower");
    assert_eq!(b.state().unwrap().last.action, "cancelled");
    assert!(b.state().unwrap().owner.is_none());
    assert!(b.control().unwrap().recovery_head.is_none());
}

#[test]
fn unfinished_planned_transfer_cannot_be_overridden_by_offline_recovery() {
    let (rig, mut a, mut b) = active();
    reserve(&mut a, &mut b);
    freeze(&mut a);
    tick(&mut a, &mut b);
    set_link(&mut a, &mut b, false);
    assert_eq!(role(&a), "frozen");
    assert_eq!(role(&b), "ready");
    for c in [&mut a, &mut b] {
        c.render(c.last_gate, false).unwrap();
        assert!(!c.choices.iter().any(|x| matches!(
            x.action,
            Action::Retire | Action::Take(..) | Action::Designate(_)
        )));
    }
    assert!(!rig.a.data.join(OUTBOX).exists());
    let abort = select(&mut a, |x| *x == Action::Abort);
    a.handoff_click(abort, || true).unwrap();
    // B is still Ready and cannot consume a stop file or withdraw. Advancing
    // the tip here would strand the cancelled transfer on B permanently.
    assert_eq!(role(&b), "ready");
    a.render(a.last_gate, false).unwrap();
    assert!(!a.choices.iter().any(|v| v.action == Action::Retire));
    set_link(&mut a, &mut b, true);
    sync(&mut a, &mut b, 4);
    assert_eq!(role(&a), "managing");
    assert_eq!(role(&b), "follower");
    assert_checkpoint(&a, &b);
}

// Return the reply before the receiving actor sees it. A dropped reply or a
// process restart can require a fresh challenge before the next request.
fn supply(a: &mut Actor, b: &mut Actor, expected: usize) -> Frame {
    for _ in 0..5 {
        let request = b.exchange(None, || true).unwrap().unwrap();
        let reply = a.exchange(Some(request), || true).unwrap().unwrap();
        if let Statement::Recovery { report } = &reply.state {
            if let Report::Supply { offset, .. } = report.as_ref() {
                assert_eq!(*offset, expected);
                return reply;
            }
        }
        b.exchange(Some(reply), || true).unwrap();
    }
    panic!("missing recovery page at {expected}");
}

fn staged(c: &mut Actor, count: usize) {
    restricted(c, "recovering");
    let Role::Recovering(r) = &c.control().unwrap().role else {
        unreachable!()
    };
    assert_eq!(r.items.len(), count);
    assert!(c.state().unwrap().reviews.is_empty());
}

#[test]
fn h09_h11_resume_at_the_durable_prefix_and_reconcile_a_lost_final_reply_after_restart() {
    let (rig, mut a, mut b) = active();
    set_link(&mut a, &mut b, false);
    for i in 1..=PAGE * 2 + 3 {
        let record = Record {
            operation: id(),
            expected: a.state().unwrap().version.clone(),
            change: Change::Submit {
                commit: format!("{i:064x}"),
            },
        };
        a.journal.commit(record, || true).unwrap();
    }
    let seen = select(&mut a, |x| matches!(x, Action::Seen(_)));
    a.save(seen, || true).unwrap();
    let pause = select(&mut a, |x| *x == Action::Pause);
    a.save(pause, || true).unwrap();
    retire(&mut a);
    deliver(&rig.a, &rig.b, &mut b);
    let owner = take(&mut b);
    let head = b.control().unwrap().recovery_head.clone();
    assert!(head.is_some() && head == a.control().unwrap().recovery_head);
    let Role::Recovering(r) = &b.control().unwrap().role else {
        unreachable!()
    };
    assert_eq!(r.stop.checkpoint.reviews, 0);
    assert!(!r.stop.checkpoint.paused && r.stop.leader.paused);
    assert_eq!(r.stop.leader.reviews, PAGE * 2 + 3);
    staged(&mut b, 0);
    set_link(&mut a, &mut b, true);

    let first = supply(&mut a, &mut b, 0);
    b.exchange(Some(first), || true).unwrap();
    staged(&mut b, PAGE);
    let lost = supply(&mut a, &mut b, PAGE);
    drop((a, b));
    let (mut a, mut b) = (open(&rig.a).unwrap(), open(&rig.b).unwrap());
    restricted(&mut a, "stopped");
    staged(&mut b, PAGE);
    assert!(b.exchange(Some(lost), || true).is_err());

    // A later page with a fresh echo cannot advance past the missing middle.
    let mut gap = supply(&mut a, &mut b, PAGE);
    let Statement::Recovery { report } = &mut gap.state else {
        unreachable!()
    };
    let Report::Supply { offset, items, .. } = report.as_mut() else {
        unreachable!()
    };
    *offset = PAGE * 2;
    *items = a.state().unwrap().items().skip(*offset).collect();
    assert!(gap.valid());
    assert_eq!(b.exchange(Some(gap), || true), Err(Error::Changed));
    staged(&mut b, PAGE);
    let middle = supply(&mut a, &mut b, PAGE);
    b.exchange(Some(middle), || true).unwrap();
    staged(&mut b, PAGE * 2);
    let last = supply(&mut a, &mut b, PAGE * 2);
    b.exchange(Some(last), || true).unwrap();
    restricted(&mut a, "stopped");
    restricted(&mut b, "restored");
    assert!(a.state().unwrap().items().eq(b.state().unwrap().items()));
    let request = b.exchange(None, || true).unwrap();
    let ack = a.exchange(request, || true).unwrap().unwrap();
    restricted(&mut a, "follower");
    restricted(&mut b, "restored");
    drop((a, b));

    let (mut a, mut b) = (open(&rig.a).unwrap(), open(&rig.b).unwrap());
    restricted(&mut a, "follower");
    restricted(&mut b, "restored");
    assert!(b.exchange(Some(ack), || true).is_err());
    sync(&mut a, &mut b, 5);
    completed(&mut a, &b, &owner);
    assert_eq!(b.control().unwrap().recovery_head, head);
    assert_eq!(b.state().unwrap().version.term, 2);
    assert!(!b.current());
    assert_eq!(b.state().unwrap().items().filter(|v| v.seen).count(), 1);
    let version = b.state().unwrap().version.clone();
    sync(&mut a, &mut b, 4);
    assert_eq!(b.state().unwrap().version, version);

    // The selected process did not survive either restart. Replacing it must
    // not require resuming work under the stale appointment first.
    let revoke = select(&mut b, |x| *x == Action::Revoke);
    b.save(revoke, || true).unwrap();
    appoint(&mut b);
    assert!(b.current() && b.state().unwrap().paused);
    assert_ne!(b.state().unwrap().owner.as_ref(), Some(&owner));
}

#[test]
fn planned_transfer_then_reverse_recovery_rejects_late_release_and_consumed_evidence() {
    let (rig, mut a, mut b) = active();
    reserve(&mut a, &mut b);
    freeze(&mut a);
    tick(&mut a, &mut b);
    assert_eq!(role(&b), "ready");
    let request = b.exchange(None, || true).unwrap();
    let release = a.exchange(request, || true).unwrap().unwrap();
    assert!(matches!(release.state, Statement::Released { .. }));
    b.exchange(Some(release.clone()), || true).unwrap();
    sync(&mut a, &mut b, 5);
    assert_checkpoint(&b, &a);
    set_link(&mut a, &mut b, false);
    let submit = select(&mut b, |x| matches!(x, Action::Submit(_)));
    b.save(submit, || true).unwrap();
    assert!(!b.state().unwrap().paused);
    retire(&mut b);
    deliver(&rig.b, &rig.a, &mut a);
    let owner = take(&mut a);
    set_link(&mut a, &mut b, true);
    // Even with a fresh echo, an old release belongs to a different history.
    let request = b.exchange(None, || true).unwrap();
    let mut late = release;
    late.echo = a.exchange(request, || true).unwrap().unwrap().echo;
    assert!(late.valid() && late.tip != b.control().unwrap().tip);
    assert!(b.exchange(Some(late), || true).is_err());
    restricted(&mut b, "stopped");
    sync(&mut a, &mut b, 8);
    completed(&mut b, &a, &owner);
    assert!(a.current());
    assert_eq!(a.state().unwrap().version.term, 3);
    assert_eq!(a.state().unwrap().reviews.len(), 1);

    // Only a new local decision can lift the recovery pause. An ordinary
    // handoff can still run afterwards, without reviving the prior incident.
    let resume = select(&mut a, |x| *x == Action::Resume);
    a.save(resume, || true).unwrap();
    sync(&mut a, &mut b, 4);
    reserve(&mut a, &mut b);
    freeze(&mut a);
    sync(&mut a, &mut b, 7);
    assert_eq!(b.state().unwrap().version.term, 4);
    assert_checkpoint(&b, &a);
    set_link(&mut a, &mut b, false);
    deliver(&rig.b, &rig.a, &mut a);
    assert!(!a.can_prepare().unwrap());
    restricted(&mut a, "follower");
}

#[test]
fn a_late_local_restriction_on_the_old_side_is_not_a_clearance() {
    let (rig, mut a, mut b) = active();
    set_link(&mut a, &mut b, false);
    let old = a.state().unwrap().version.clone();
    retire(&mut a);
    deliver(&rig.a, &rig.b, &mut b);
    take(&mut b);
    a.journal.fence_stale_stop(id(), &old).unwrap();
    assert!(a.control().unwrap().pending_stop);
    set_link(&mut a, &mut b, true);
    sync(&mut a, &mut b, 7);
    restricted(&mut a, "stopped");
    assert!(!b.state().unwrap().manages());
    let panel = b.render(b.last_gate, false).unwrap();
    assert!(panel.rows.iter().any(|r| r.text.contains("对端另有限制")));
    drop((a, b));
    let (mut a, mut b) = (open(&rig.a).unwrap(), open(&rig.b).unwrap());
    sync(&mut a, &mut b, 5);
    assert!(a.control().unwrap().pending_stop);
    assert!(b.state().unwrap().paused && !b.state().unwrap().manages());
}

#[test]
fn a_conflicting_final_image_is_not_latched_as_the_received_prefix() {
    let (rig, mut a, mut b) = active();
    set_link(&mut a, &mut b, false);
    let submit = select(&mut a, |x| matches!(x, Action::Submit(_)));
    a.save(submit, || true).unwrap();
    retire(&mut a);
    deliver(&rig.a, &rig.b, &mut b);
    let owner = take(&mut b);
    set_link(&mut a, &mut b, true);
    let mut page = supply(&mut a, &mut b, 0);
    let Statement::Recovery { report } = &mut page.state else {
        unreachable!()
    };
    let Report::Supply { items, .. } = report.as_mut() else {
        unreachable!()
    };
    items[0].seen = true;
    assert!(b.exchange(Some(page), || true).is_err());
    staged(&mut b, 0);
    assert!(b
        .render(b.last_gate, false)
        .unwrap()
        .rows
        .iter()
        .any(|r| r.text.contains("资料不符")));
    sync(&mut a, &mut b, 6);
    completed(&mut a, &b, &owner);
    assert!(!b.state().unwrap().reviews[0].seen);
}

#[test]
fn a_missing_successor_can_be_replaced_without_lifting_the_recovery_pause() {
    let (rig, mut a, mut b) = active();
    set_link(&mut a, &mut b, false);
    retire(&mut a);
    deliver(&rig.a, &rig.b, &mut b);
    let old = take(&mut b);
    drop(b);
    let mut b = open(&rig.b).unwrap();
    assert!(!b.can_prepare().unwrap());
    set_link(&mut a, &mut b, true);
    sync(&mut a, &mut b, 6);
    completed(&mut a, &b, &old);
    assert!(!b.current());
    let revoke = select(&mut b, |x| *x == Action::Revoke);
    b.save(revoke, || true).unwrap();
    set_link(&mut a, &mut b, false);
    assert!(!b.can_prepare().unwrap());
    set_link(&mut a, &mut b, true);
    sync(&mut a, &mut b, 3);
    assert!(b.can_prepare().unwrap());
    let new = candidate(&mut b);
    let click = select(&mut b, |x| matches!(x, Action::Designate(_)));
    b.save(click, || true).unwrap();
    assert!(b.current() && b.state().unwrap().paused && old != new);
    sync(&mut a, &mut b, 4);
    assert_checkpoint(&b, &a);
    assert!(b.state().unwrap().paused && !a.state().unwrap().manages());
    assert_eq!(b.state().unwrap().version.term, 4);
}

#[test]
fn peer_hold_survives_disconnect_reopen_and_new_heartbeats_in_both_modes() {
    for planned in [false, true] {
        let (rig, mut a, mut b) = active();
        let old = a.state().unwrap().version.clone();
        if planned {
            reserve(&mut a, &mut b);
            freeze(&mut a);
        } else {
            set_link(&mut a, &mut b, false);
            retire(&mut a);
            deliver(&rig.a, &rig.b, &mut b);
            take(&mut b);
            set_link(&mut a, &mut b, true);
        }
        sync(&mut a, &mut b, 8);
        assert_checkpoint(&b, &a);
        let last = b.state().unwrap().operator_receipt().clone();
        a.journal.fence_stale_stop(id(), &old).unwrap();
        sync(&mut a, &mut b, 2);
        let version = b.state().unwrap().version.clone();
        assert!(b.control().unwrap().peer_restricted);
        for back_online in [false, true, false] {
            drop(b);
            b = open(&rig.b).unwrap();
            set_link(&mut a, &mut b, back_online);
            if back_online {
                sync(&mut a, &mut b, 5);
            }
            let s = b
                .read(
                    serde_json::from_value(lookup(Read::Status {})).unwrap(),
                    b.last_gate,
                    false,
                )
                .unwrap();
            let r = &s["result"];
            assert_eq!(r["recovery"]["gap"], true);
            assert_eq!(r["recovery"]["peer_restricted"], true);
            assert_eq!(r["recovery"]["retire_allowed"], false);
            assert_eq!(r["handoff"]["management"], false);
            assert!(b.state().unwrap().paused && b.control().unwrap().checkpoint.is_none());
            assert_eq!(b.state().unwrap().version, version);
            assert_eq!(b.state().unwrap().operator_receipt(), &last);
            restricted(&mut b, "managing");
        }
        assert!(!rig.b.data.join(OUTBOX).exists());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removal_before_and_during_preparation_cancels_the_exact_candidate() {
    let (rig, mut a, mut b) = active();
    set_link(&mut a, &mut b, false);
    let submit = select(&mut a, |x| matches!(x, Action::Submit(_)));
    a.save(submit, || true).unwrap();
    let pause = select(&mut a, |x| *x == Action::Pause);
    a.save(pause, || true).unwrap();
    retire(&mut a);
    deliver(&rig.a, &rig.b, &mut b);
    let state = b
        .read(
            serde_json::from_value(lookup(Read::Status {})).unwrap(),
            b.last_gate,
            false,
        )
        .unwrap();
    let s = &state["result"];
    assert_eq!(s["pending"], 0);
    assert_eq!(s["recovery"]["proof_ready"], true);
    assert_eq!(s["recovery"]["gap"], true);
    assert_eq!(s["recovery"]["expected"], 1);
    assert_eq!(s["recovery"]["source_paused"], true);
    let (mut q, _stop) = queues();
    let panel = b.render(b.last_gate, false).unwrap();
    assert!(panel.rows.iter().any(|r| r.text.contains("接任后强制暂停")));
    assert!(!panel
        .rows
        .iter()
        .any(|r| r.text.contains("当前强制暂停") || r.text.contains("本机记录未暂停")));
    let prepare = token(&panel, "准备专属");
    q.port.publish(panel);
    let inbox = rig.b.data.join(INBOX);
    std::fs::remove_file(&inbox).unwrap();
    q.port.click(&prepare);
    let click = q.control.recv().await.unwrap();
    let mut pending = None;
    let forbidden: Launch = Arc::new(|_, _, _| panic!("old menu must not start a process"));
    assert_eq!(
        b.click(click, &q, &forbidden, &mut pending),
        Err(Error::Denied)
    );
    assert!(pending.is_none());
    deliver(&rig.a, &rig.b, &mut b);
    let panel = b.render(b.last_gate, false).unwrap();
    let fresh = token(&panel, "准备专属");
    q.port.publish(panel);
    let (tx, rx) = std::sync::mpsc::channel();
    let probe: Launch = Arc::new(move |_, _, permit| {
        std::fs::remove_file(&inbox).unwrap();
        tx.send(permit.active()).unwrap();
        Ok(Box::new(Fake::new()))
    });
    q.port.click(&fresh);
    let click = q.control.recv().await.unwrap();
    b.click(click, &q, &probe, &mut pending).unwrap();
    assert!(!rx.recv_timeout(Duration::from_secs(3)).unwrap());
    pending
        .as_mut()
        .unwrap()
        .worker
        .take()
        .unwrap()
        .join()
        .unwrap();
    assert!(b.finish_prepare(&mut pending, b.last_gate, false).unwrap());
    assert!(b.live.is_none() && b.candidate_until.is_none());
    b.refresh_recovery();
    assert!(!b.can_prepare().unwrap());
}

#[test]
fn equal_counts_never_hide_an_unreconciled_read_marker_or_empty_image() {
    for nonempty in [false, true] {
        let (rig, mut a, mut b) = active();
        if nonempty {
            let submit = select(&mut a, |x| matches!(x, Action::Submit(_)));
            a.save(submit, || true).unwrap();
            sync(&mut a, &mut b, 4);
        }
        reserve(&mut a, &mut b);
        freeze(&mut a);
        sync(&mut a, &mut b, 8);
        assert_checkpoint(&b, &a);
        set_link(&mut a, &mut b, false);
        if nonempty {
            let seen = select(&mut b, |x| matches!(x, Action::Seen(_)));
            b.save(seen, || true).unwrap();
        }
        retire(&mut b);
        deliver(&rig.b, &rig.a, &mut a);
        let status = a
            .read(
                serde_json::from_value(lookup(Read::Status {})).unwrap(),
                a.last_gate,
                false,
            )
            .unwrap();
        let local = &status["result"];
        assert_eq!(local["recovery"]["expected"], local["pending"]);
        assert_eq!(local["recovery"]["gap"], true);
        assert_eq!(local["unread"], usize::from(nonempty));
        let owner = take(&mut a);
        set_link(&mut a, &mut b, true);
        sync(&mut a, &mut b, 8);
        completed(&mut b, &a, &owner);
        assert!(a.state().unwrap().items().all(|i| i.seen));
    }
}
