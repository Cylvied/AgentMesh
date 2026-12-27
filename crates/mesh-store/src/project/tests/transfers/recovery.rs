use super::*;
use mesh_protocol::{
    handoff::Leader,
    project_view::Review as Item,
    recovery::{Event, Stop},
};
use mesh_store_role::Control;

fn pair() -> (Endpoint, Endpoint) {
    let project = id();
    let mut a = Endpoint::enroll(&project, Side::Origin, true);
    let b = Endpoint::enroll(&project, Side::Partner, true);
    a.act(appoint(1)).unwrap();
    (a, b)
}
fn change(event: Event) -> Change {
    Change::Recovery {
        event: Box::new(event),
    }
}
fn retire(stop: &Stop) -> Event {
    Event::Retire {
        stop: Box::new(stop.clone()),
    }
}
fn take(stop: &Stop, n: u8) -> Event {
    Event::Take {
        stop: Box::new(stop.clone()),
        owner: owner(n),
    }
}
fn page(stop: &Stop, offset: usize, items: &[Item]) -> Event {
    Event::Append {
        tag: stop.tag(),
        offset,
        items: items.to_vec(),
    }
}

impl Endpoint {
    fn control(&self) -> &Control {
        self.state().control.as_ref().unwrap()
    }
    fn record(&mut self, e: Event) -> Receipt {
        let label = e.label();
        let receipt = self.act(change(e)).unwrap();
        assert_eq!(receipt.action, label);
        receipt
    }
    fn reject(&mut self, e: Event) {
        let v = self.state().version.clone();
        assert_eq!(self.act(change(e)), Err(Error::Denied));
        assert_eq!(self.state().version, v);
    }
    fn sync_head(&mut self, follower: &mut Self) -> Leader {
        let leader = self.state().leader().unwrap();
        follower.record(Event::Remember {
            leader: leader.clone(),
        });
        self.record(Event::Checkpoint {
            leader: leader.clone(),
        });
        leader
    }
    fn stop(&self) -> Stop {
        let c = self.control();
        let leader = self.state().leader().unwrap();
        Stop {
            history: c.history.clone(),
            previous: c.tip.clone(),
            from: c.side,
            round: c.round + 1,
            incident: id(),
            checkpoint: c.checkpoint.clone().unwrap_or_else(|| leader.clone()),
            leader,
        }
    }
    fn restricted(&mut self, stop: &Stop, role: &str) {
        self.reopen();
        let c = self.control();
        assert_eq!(c.role.name(), role);
        assert!(c.recovery && c.witnessed.is_none() && c.checkpoint.is_none());
        assert_eq!(c.tip, stop.tag());
        assert_eq!(c.recovery_head.as_ref(), Some(&c.tip));
        assert_eq!(c.round, stop.round);
        assert!(self.state().paused && self.state().leader().is_none());
        assert_eq!(self.state().version.term, stop.leader.term + 1);
        assert_eq!(
            self.state().version.permissions,
            stop.leader.permissions + 1
        );
        self.no_write();
        assert_eq!(self.act(Change::Revoke), Err(Error::Denied));
        assert_eq!(
            self.step(Step::Confirm { tag: stop.tag() }),
            Err(Error::Denied)
        );
        assert_eq!(
            self.step(Step::Activate {
                tag: stop.tag(),
                release_id: release_id(),
                vacant: false,
            }),
            Err(Error::Denied)
        );
        self.reject(retire(stop));
        self.reject(take(stop, 90));
    }
}

#[test]
fn offline_gap_and_return_trip_install_only_verified_reviews_and_keep_manual_receipts() {
    let (mut a, mut b) = pair();
    for n in [2, 3] {
        let before = b.state().reviews.clone();
        let manual = a.state().operator_receipt().clone();
        a.sync_head(&mut b);
        assert_eq!(a.state().operator_receipt(), &manual);
        if a.state().paused {
            a.act(Change::Resume).unwrap();
        }
        for i in 1..=ROW + 1 {
            a.act(Change::Submit {
                commit: format!("{n:02x}{i:062x}"),
            })
            .unwrap();
            if i == 1 {
                // Its acknowledgment was lost. The peer knows more than the checkpoint.
                b.record(Event::Remember {
                    leader: a.state().leader().unwrap(),
                });
            }
        }
        a.act(Change::Seen {
            notice: a.state().reviews.len() as u64,
        })
        .unwrap();
        let stop = a.stop();
        let retired = a.record(retire(&stop));
        a.restricted(&stop, "stopped");
        assert!(a.state().owner.is_none());
        b.no_write();
        if n == 3 {
            b.reject(take(&stop, 1));
        }
        let taken = b.record(take(&stop, n));
        b.restricted(&stop, "recovering");
        assert_eq!(b.state().owner, Some(owner(n)));
        b.reject(Event::Finish { tag: stop.tag() });
        a.reject(Event::Witness {
            tag: sha256_hex(b"wrong stop"),
        });
        let items = a.state().items().collect::<Vec<_>>();
        for (i, part) in items.chunks(ROW).enumerate() {
            b.reject(Event::Restored { tag: stop.tag() });
            let event = page(&stop, i * ROW, part);
            b.record(event.clone());
            b.reopen();
            b.reject(event);
            assert_eq!(b.state().reviews, before);
        }
        b.record(Event::Restored { tag: stop.tag() });
        b.restricted(&stop, "restored");
        assert_eq!(b.state().items().collect::<Vec<_>>(), items);
        assert_eq!(&b.state().reviews[..before.len()], before);
        b.reject(Event::Finish {
            tag: sha256_hex(b"wrong stop"),
        });
        a.record(Event::Witness { tag: stop.tag() });
        a.restricted(&stop, "follower");
        b.record(Event::Finish { tag: stop.tag() });
        b.reopen();
        assert!(b.state().manages() && b.state().paused);
        b.reject(Event::Finish { tag: stop.tag() });
        assert_eq!(b.act(submit()), Err(Error::Denied));
        assert_eq!(a.state().operator_receipt(), &retired);
        assert_eq!(b.state().operator_receipt(), &taken);
        assert!(a.state().visible.is_empty() && b.state().visible.is_empty());
        std::mem::swap(&mut a, &mut b);
    }
}

#[test]
fn new_authorization_and_a_shared_current_owner_are_required_before_retirement() {
    let (mut a, mut b) = pair();
    let leader = a.state().leader().unwrap();
    let stop = a.stop();
    let (mut old_a, mut old_b) = endpoints();
    old_a.reject(Event::Checkpoint {
        leader: old_a.state().leader().unwrap(),
    });
    old_a.reject(retire(&old_a.stop()));
    old_b.reject(Event::Remember {
        leader: leader.clone(),
    });
    old_b.reject(take(&stop, 2));
    let (_d, db, seal) = test_dir();
    let mut local = Journal::open(&db, seal).unwrap();
    local.register(binding(1)).unwrap();
    assert_eq!(
        apply(&mut local, 1, change(take(&stop, 2))),
        Err(Error::Denied)
    );
    let upgrade = Change::EnrollRecovery {
        binding: binding(1),
        history: stop.history.clone(),
        permission: sha256_hex(b"installation"),
        side: Side::Partner,
    };
    assert_eq!(apply(&mut local, 1, upgrade.clone()), Err(Error::Denied));
    assert_eq!(old_b.act(upgrade), Err(Error::Denied));

    a.reject(retire(&stop));
    b.reject(take(&stop, 2));
    b.no_write();
    a.reject(Event::Remember {
        leader: leader.clone(),
    });
    b.reject(Event::Checkpoint {
        leader: leader.clone(),
    });
    a.sync_head(&mut b);
    b.reject(Event::Remember {
        leader: leader.clone(),
    });
    a.reject(Event::Checkpoint {
        leader: leader.clone(),
    });
    let mut wrong = leader.clone();
    wrong.primary = "bad00bad".into();
    b.reject(Event::Remember {
        leader: wrong.clone(),
    });
    a.reject(Event::Checkpoint { leader: wrong });
    a.act(submit()).unwrap();
    a.reject(retire(&stop));
    a.sync_head(&mut b);
    b.reject(Event::Remember {
        leader: leader.clone(),
    });
    a.act(Change::Revoke).unwrap();
    a.act(appoint(3)).unwrap();
    a.reopen();
    assert!(a.control().checkpoint.is_none());
    a.reject(retire(&a.stop()));
    b.reject(take(&a.stop(), 2));
    a.sync_head(&mut b);
    b.reject(Event::Remember { leader });
    let stop = a.stop();
    for idx in 0..9 {
        let mut bad = stop.clone();
        match idx {
            0 => bad.history = sha256_hex(b"old grant"),
            1 => bad.previous = sha256_hex(b"old tip"),
            2 => bad.from = bad.from.peer(),
            3 => bad.round = 0,
            4 => bad.incident = String::new(),
            5 => bad.checkpoint.primary = "bad00bad".into(),
            6 => {
                bad.leader.primary = "bad00bad".into();
                bad.checkpoint.primary = bad.leader.primary.clone();
            }
            7 => {
                bad.leader.reviews = 0;
                bad.checkpoint.reviews = 0;
            }
            _ => {
                bad.leader.reviews += 1;
                bad.checkpoint.reviews += 1;
            }
        }
        a.reject(retire(&bad));
        b.reject(take(&bad, 2));
    }
    let mut skipped = stop.clone();
    skipped.round += 1;
    a.reject(retire(&skipped));
    let mut other = stop.clone();
    other.checkpoint.view = sha256_hex(b"unconfirmed");
    a.reject(retire(&other));
    a.record(retire(&stop));
    b.reject(Event::Take {
        stop: Box::new(stop.clone()),
        owner: Owner {
            thread: "raw".into(),
            instance: owner(2).instance,
        },
    });
    b.record(take(&stop, 2));
}

#[test]
fn invalid_pages_and_incomplete_or_conflicting_images_never_publish() {
    let (mut a, mut b) = pair();
    a.sync_head(&mut b);
    for i in 1..=ROW + 2 {
        a.act(Change::Submit {
            commit: format!("{i:064x}"),
        })
        .unwrap();
    }
    let stop = a.stop();
    a.record(retire(&stop));
    b.record(take(&stop, 2));
    let mut items = a.state().items().collect::<Vec<_>>();
    b.reject(page(&stop, 0, &[]));
    b.reject(page(&stop, 0, &items));
    b.reject(page(&stop, usize::MAX, &items[..1]));
    b.reject(page(&stop, 0, &[items[0].clone(), items[0].clone()]));
    b.reject(page(
        &stop,
        0,
        &[Item {
            commit: "bad".into(),
            seen: false,
        }],
    ));
    b.reject(Event::Append {
        tag: sha256_hex(b"other"),
        offset: 0,
        items: items[..1].to_vec(),
    });
    b.record(page(&stop, 0, &items[..ROW]));
    b.reopen();
    b.reject(page(&stop, ROW, &items[..1]));
    b.reject(page(&stop, ROW, &items[..3]));
    b.reject(Event::Restored { tag: stop.tag() });
    items[ROW].seen = true;
    b.record(page(&stop, ROW, &items[ROW..]));
    b.reject(Event::Restored { tag: stop.tag() });
    b.restricted(&stop, "recovering");
    assert!(b.state().reviews.is_empty());
}

impl Endpoint {
    fn interrupt(&mut self, event: Event, fault: u8) {
        let before = self.state().operator_receipt().clone();
        let req = command(self.j.as_ref().unwrap(), 1, change(event.clone()));
        self.seal.stop.set(fault);
        assert_eq!(
            self.j.as_mut().unwrap().commit(req.clone(), || true),
            Err(Error::Uncertain)
        );
        assert!(self.j.as_ref().unwrap().check().is_err());
        self.reopen();
        let r = self
            .j
            .as_ref()
            .unwrap()
            .receipt(&req.expected.project, &req.operation)
            .unwrap();
        assert_eq!(
            r.action,
            if fault == 1 {
                "cancelled"
            } else {
                event.label()
            }
        );
        assert_eq!(r.effective, self.state().version);
        assert_eq!(
            self.state().operator_receipt(),
            if event.background() { &before } else { r }
        );
        assert_eq!(
            self.j.as_mut().unwrap().commit(req, || true),
            Err(Error::Denied)
        );
    }
}

#[test]
fn every_recovery_boundary_uses_the_original_operation_and_fences_interrupted_retirement() {
    let (mut a, mut b) = pair();
    a.sync_head(&mut b);
    a.act(submit()).unwrap();
    a.interrupt(retire(&a.stop()), 1);
    assert!(a.state().paused && a.state().manages());
    assert!(a.control().recovery_head.is_none());
    assert_eq!(a.act(submit()), Err(Error::Denied));
    b.no_write();
    let stop = a.stop();
    a.interrupt(retire(&stop), 2);
    a.restricted(&stop, "stopped");
    let items = a.state().items().collect::<Vec<_>>();
    for (event, before, after) in [
        (take(&stop, 2), "follower", "recovering"),
        (page(&stop, 0, &items), "recovering", "recovering"),
        (
            Event::Restored { tag: stop.tag() },
            "recovering",
            "restored",
        ),
        (Event::Witness { tag: stop.tag() }, "stopped", "follower"),
        (Event::Finish { tag: stop.tag() }, "restored", "managing"),
    ] {
        let target = if matches!(event, Event::Witness { .. }) {
            &mut a
        } else {
            &mut b
        };
        target.interrupt(event.clone(), 1);
        assert_eq!(target.role().name(), before);
        target.no_write();
        target.interrupt(event, 2);
        assert_eq!(target.role().name(), after);
        a.no_write();
    }
    assert!(b.state().manages() && b.state().paused);
    assert_eq!(b.state().items().collect::<Vec<_>>(), items);
}

#[test]
fn recovery_history_survives_planned_handoff_and_blocks_old_or_conflicting_work() {
    let (mut a, mut b) = pair();
    a.act(submit()).unwrap();
    a.act(Change::Seen { notice: 1 }).unwrap();
    a.sync_head(&mut b);
    let stop = a.stop();
    a.record(retire(&stop));
    b.record(take(&stop, 2));
    let items = a.state().items().collect::<Vec<_>>();
    b.record(page(&stop, 0, &items));
    b.record(Event::Restored { tag: stop.tag() });
    a.record(Event::Witness { tag: stop.tag() });
    b.record(Event::Finish { tag: stop.tag() });

    b.sync_head(&mut a);
    let cut = a.reserve(&b, 3);
    b.freeze(&cut);
    a.stage(&b, &cut);
    b.step(Step::Release { tag: cut.tag() }).unwrap();
    a.step(Step::Activate {
        tag: cut.tag(),
        release_id: release_id(),
        vacant: false,
    })
    .unwrap();
    b.step(Step::Confirm { tag: cut.tag() }).unwrap();
    for end in [&mut a, &mut b] {
        end.reopen();
        let c = end.control();
        assert_eq!(c.tip, cut.tag());
        assert_eq!(c.recovery_head, Some(stop.tag()));
        assert!(c.witnessed.is_none() && c.checkpoint.is_none());
    }
    a.sync_head(&mut b);
    b.reject(take(&stop, 4));
    let next = a.stop();
    for (previous, incident) in [
        (stop.previous.clone(), id()),
        (next.previous.clone(), stop.incident.clone()),
        (next.previous.clone(), cut.transfer.clone()),
    ] {
        let bad = Stop {
            previous,
            incident,
            ..next.clone()
        };
        a.reject(retire(&bad));
        b.reject(take(&bad, 4));
    }
    a.record(retire(&next));
    b.reject(take(&next, 2));
    b.record(take(&next, 4));
    b.reject(page(
        &next,
        0,
        &[Item {
            seen: false,
            ..items[0].clone()
        }],
    ));
    b.reject(page(
        &next,
        0,
        &[Item {
            commit: "b".repeat(40),
            seen: true,
        }],
    ));
    b.record(page(&next, 0, &items));
    b.record(Event::Restored { tag: next.tag() });
    assert_eq!(b.state().items().collect::<Vec<_>>(), items);
}

#[test]
fn stale_restrictions_survive_both_recovery_and_in_flight_planned_activation() {
    for planned in [false, true] {
        let (mut a, mut b) = pair();
        let stale = b.state().version.clone();
        a.sync_head(&mut b);
        let fence = |b: &mut Endpoint| {
            b.j.as_mut()
                .unwrap()
                .fence_stale_stop(id(), &stale)
                .unwrap();
            assert!(b.control().pending_stop);
        };
        if planned {
            let cut = b.reserve(&a, 2);
            a.freeze(&cut);
            b.stage(&a, &cut);
            a.step(Step::Release { tag: cut.tag() }).unwrap();
            fence(&mut b);
            b.step(Step::Activate {
                tag: cut.tag(),
                release_id: release_id(),
                vacant: false,
            })
            .unwrap();
            a.step(Step::Confirm { tag: cut.tag() }).unwrap();
        } else {
            let stop = a.stop();
            a.record(retire(&stop));
            b.record(take(&stop, 2));
            fence(&mut b);
            b.record(Event::Restored { tag: stop.tag() });
            a.record(Event::Witness { tag: stop.tag() });
            b.record(Event::Finish { tag: stop.tag() });
        }
        b.reopen();
        assert!(b.control().pending_stop && b.state().paused);
        assert_eq!(b.act(Change::Resume), Err(Error::Denied));
        b.sync_head(&mut a);
        b.reject(retire(&b.stop()));
        let cut = a.reserve(&b, 3);
        assert_eq!(
            b.step(Step::Freeze {
                cut: Box::new(cut),
                release_id: release_id(),
            }),
            Err(Error::Denied)
        );
        b.act(Change::Revoke).unwrap();
        assert!(!b.state().can_prepare());
        assert_eq!(b.act(appoint(4)), Err(Error::Denied));
        assert_eq!(b.act(Change::Resume), Err(Error::Denied));
        a.no_write();
    }
}

#[test]
fn local_pause_permits_retirement_and_replacement_under_the_recovery_grant_only() {
    let (mut a, mut b) = pair();
    a.sync_head(&mut b);
    a.act(Change::Pause).unwrap();
    let stop = a.stop();
    assert!(stop.leader.paused && !stop.checkpoint.paused);
    a.record(retire(&stop));
    a.restricted(&stop, "stopped");
    assert!(!a.state().can_prepare());
    b.record(take(&stop, 2));
    b.record(Event::Restored { tag: stop.tag() });
    b.restricted(&stop, "restored");
    a.record(Event::Witness { tag: stop.tag() });
    b.record(Event::Finish { tag: stop.tag() });
    b.reopen();
    assert!(!b.state().can_prepare());
    b.act(Change::Revoke).unwrap();
    assert!(b.state().paused && b.state().can_prepare());
    assert_eq!(b.act(appoint(2)), Err(Error::Denied));
    b.act(appoint(3)).unwrap();
    b.reopen();
    assert!(b.state().paused && b.state().manages());
    assert_eq!(b.state().owner, Some(owner(3)));
    assert_eq!(b.act(submit()), Err(Error::Denied));
    b.reject(retire(&b.stop()));
    b.act(Change::Resume).unwrap();
    b.act(submit()).unwrap();

    let mut old = Endpoint::new(&id(), Side::Origin);
    old.act(Change::Pause).unwrap();
    assert!(!old.state().can_prepare());
    assert_eq!(old.act(appoint(1)), Err(Error::Denied));
    let (_d, db, seal) = test_dir();
    let mut local = Journal::open(&db, seal).unwrap();
    local.register(binding(1)).unwrap();
    apply(&mut local, 1, Change::Pause).unwrap();
    assert!(!local.find(&binding(1)).unwrap().unwrap().can_prepare());
    assert_eq!(apply(&mut local, 1, appoint(1)), Err(Error::Denied));
}

#[test]
fn a_verified_peer_restriction_survives_interrupted_recording() {
    for fault in [1, 2] {
        let (mut a, mut b) = pair();
        a.sync_head(&mut b);
        let stop = a.stop();
        a.reject(Event::PeerRestricted {
            tag: sha256_hex(b"different project position"),
        });
        let fence = Event::PeerRestricted {
            tag: a.control().tip.clone(),
        };
        a.interrupt(fence.clone(), fault);
        a.reopen();
        assert!(a.control().peer_restricted);
        assert!(!a.control().pending_stop);
        assert!(a.state().paused && !a.state().can_prepare());
        assert!(a.control().checkpoint.is_none());
        a.no_write();
        a.reject(retire(&stop));
        a.reject(fence);
        a.reject(Event::Checkpoint {
            leader: stop.leader,
        });
    }
}
