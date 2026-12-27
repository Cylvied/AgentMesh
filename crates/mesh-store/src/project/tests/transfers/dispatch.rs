use super::*;
use mesh_protocol::{
    checklist::{Checklist, Summary},
    dispatch::{Event, Input, Ledger, Order, Phase},
};

fn checklist() -> Checklist {
    Checklist::parse(br#"{"version":1,"items":[9,3,1,3]}"#).unwrap()
}
fn enroll(side: Side) -> Change {
    Change::EnrollDispatch {
        binding: binding(1),
        history: sha256_hex(b"test history"),
        permission: sha256_hex(b"installation"),
        side,
        input: Input::new(&checklist()),
    }
}
fn dispatch(event: Event) -> Change {
    Change::Dispatch {
        event: Box::new(event),
    }
}
fn pair() -> (Endpoint, Endpoint) {
    let project = id();
    let mut a = Endpoint::enroll_with(&project, enroll(Side::Origin));
    let b = Endpoint::enroll_with(&project, enroll(Side::Partner));
    a.act(appoint(1)).unwrap();
    (a, b)
}
impl Endpoint {
    fn ledger(&self) -> &Ledger {
        self.state()
            .control
            .as_ref()
            .unwrap()
            .dispatch
            .as_ref()
            .unwrap()
    }
    fn phase(&self) -> Option<Phase> {
        self.ledger().work.as_ref().map(|w| w.phase)
    }
    fn order(&self) -> Order {
        let c = self.state().control.as_ref().unwrap();
        Order {
            history: c.history.clone(),
            tip: c.tip.clone(),
            from: c.side,
            leader: self.state().leader().unwrap(),
            task: id(),
            run: id(),
            action: id(),
            worker: id(),
            input: Input::new(&checklist()),
        }
    }
    fn post(&mut self, event: Event) -> Receipt {
        self.act(dispatch(event)).unwrap()
    }
    fn denied(&mut self, event: Event) {
        let before = self.state().version.clone();
        assert_eq!(self.act(dispatch(event)), Err(Error::Denied));
        assert_eq!(self.state().version, before);
    }
    fn peer_hold(&mut self) {
        let tip = self.state().control.as_ref().unwrap().tip.clone();
        self.post(Event::PeerRestricted { tag: tip });
        assert!(self.state().paused && !self.state().manages());
    }
    fn transfer_to(&mut self, b: &mut Self, n: u8) {
        assert_eq!(self.ledger(), b.ledger());
        let mut cut = b.reserve(self, n);
        cut.coverage = Coverage::WithChecklist {
            ledger: self.ledger().tag(),
        };
        let tag = cut.tag();
        self.freeze(&cut);
        b.stage(self, &cut);
        self.step(Step::Release { tag: tag.clone() }).unwrap();
        b.step(Step::Activate {
            tag: tag.clone(),
            release_id: release_id(),
            vacant: false,
        })
        .unwrap();
        self.step(Step::Confirm { tag }).unwrap();
        self.reopen();
        b.reopen();
        assert!(!self.state().manages() && b.state().manages());
        assert_eq!(self.ledger(), b.ledger());
    }
}

fn start_pair() -> (Endpoint, Endpoint, Order) {
    let (mut a, mut b) = pair();
    let order = a.order();
    a.post(Event::Issue {
        order: order.clone(),
    });
    b.post(Event::Receive {
        order: order.clone(),
    });
    (a, b, order)
}

#[test]
fn fresh_enrollment_only_and_coverage_is_never_downgraded() {
    let (mut a, mut b) = pair();
    let project = a.state().version.project.clone();
    let order = a.order();
    let mut invalid = enroll(Side::Origin);
    if let Change::EnrollDispatch { input, .. } = &mut invalid {
        input.count = 0;
    }
    let (_dir, db, seal) = test_dir();
    let mut j = Journal::open(&db, seal).unwrap();
    let first = Record {
        operation: id(),
        expected: Version {
            project: project.clone(),
            revision: 0,
            term: 0,
            permissions: 0,
        },
        change: invalid,
    };
    assert_eq!(j.commit(first, || true), Err(Error::Denied));
    assert!(j.find(&binding(1)).unwrap().is_none());
    for recovery in [false, true] {
        let mut old = Endpoint::enroll(&project, Side::Origin, recovery);
        old.act(appoint(1)).unwrap();
        old.denied(Event::Issue {
            order: order.clone(),
        });
        assert_eq!(old.act(enroll(Side::Origin)), Err(Error::Denied));
        let mut cut = b.reserve(&old, 8 + u8::from(recovery));
        cut.coverage = Coverage::WithChecklist {
            ledger: b.ledger().tag(),
        };
        assert_eq!(
            old.step(Step::Freeze {
                cut: Box::new(cut),
                release_id: release_id()
            }),
            Err(Error::Denied)
        );
        b.step(Step::Withdraw {}).unwrap();
    }
    assert_eq!(
        a.act(Change::Recovery {
            event: Box::new(mesh_protocol::recovery::Event::Checkpoint {
                leader: order.leader
            })
        }),
        Err(Error::Denied)
    );
    let mut cut = b.reserve(&a, 3);
    for coverage in [
        Coverage::ManagementPauseReviewsOnly,
        Coverage::WithChecklist {
            ledger: sha256_hex(b"stale"),
        },
    ] {
        cut.coverage = coverage;
        assert_eq!(
            a.step(Step::Freeze {
                cut: Box::new(cut.clone()),
                release_id: release_id()
            }),
            Err(Error::Denied)
        );
        assert_eq!(
            b.step(Step::Stage {
                cut: Box::new(cut.clone())
            }),
            Err(Error::Denied)
        );
    }
    b.step(Step::Withdraw {}).unwrap();
    a.transfer_to(&mut b, 4);
    assert!(b.ledger().work.is_none());
    let reverse = b.order();
    b.post(Event::Issue {
        order: reverse.clone(),
    });
    a.post(Event::Receive { order: reverse });
}

#[test]
fn one_order_is_bound_to_the_project_leader_input_and_exact_role() {
    let (mut a, mut b) = pair();
    let o = a.order();
    for other in [
        Order {
            history: sha256_hex(b"other"),
            ..o.clone()
        },
        Order {
            tip: sha256_hex(b"other"),
            ..o.clone()
        },
        Order {
            from: Side::Partner,
            ..o.clone()
        },
        Order {
            input: Input {
                digest: sha256_hex(b"other"),
                count: 4,
                codex: false,
            },
            ..o.clone()
        },
        Order {
            action: o.run.clone(),
            ..o.clone()
        },
        Order {
            worker: String::new(),
            ..o.clone()
        },
    ] {
        a.denied(Event::Issue {
            order: other.clone(),
        });
        b.denied(Event::Receive { order: other });
    }
    b.denied(Event::Issue { order: o.clone() });
    a.denied(Event::Receive { order: o.clone() });
    a.act(Change::Pause).unwrap();
    a.denied(Event::Issue { order: o.clone() });
    a.act(Change::Resume).unwrap();
    a.act(Change::Revoke).unwrap();
    a.act(appoint(2)).unwrap();
    a.denied(Event::Issue { order: o });
    let order = a.order();
    let tag = order.tag();
    a.post(Event::Issue {
        order: order.clone(),
    });
    b.post(Event::Receive {
        order: order.clone(),
    });
    a.denied(Event::Issue { order: a.order() });
    b.denied(Event::Receive {
        order: order.clone(),
    });
    a.denied(Event::Accept { tag: tag.clone() });
    b.denied(Event::Acknowledged { tag: tag.clone() });
    b.denied(Event::Accept {
        tag: sha256_hex(b"wrong"),
    });
    a.denied(Event::Permit { tag: tag.clone() });
    b.denied(Event::Claim { tag: tag.clone() });
    assert!(!b.state().can_prepare());
    let candidate = owner(3);
    let offer = Offer::new(id(), &order.leader, &candidate);
    assert_eq!(
        b.step(Step::Reserve {
            owner: candidate,
            leader: order.leader.clone(),
            offer
        }),
        Err(Error::Denied)
    );
    b.post(Event::Accept { tag: tag.clone() });
    b.denied(Event::Accept { tag: tag.clone() });
    a.post(Event::Acknowledged { tag: tag.clone() });
    a.denied(Event::Acknowledged { tag: tag.clone() });
    b.denied(Event::Permit { tag: tag.clone() });
    a.denied(Event::Claim { tag: tag.clone() });
    a.act(Change::Pause).unwrap();
    a.denied(Event::Permit { tag: tag.clone() });
    a.act(Change::Resume).unwrap();
    a.act(Change::Revoke).unwrap();
    a.act(appoint(4)).unwrap();
    a.denied(Event::Permit { tag: tag.clone() });
    a.post(Event::Cancel { tag });
    b.post(Event::Cancelled { order });
    assert_eq!(a.ledger(), b.ledger());
}

#[test]
fn one_claim_one_review_and_two_handoffs_keep_the_same_action() {
    let (mut a, mut b, o) = start_pair();
    let tag = o.tag();
    let accepted = b.post(Event::Accept { tag: tag.clone() });
    a.post(Event::Acknowledged { tag: tag.clone() });
    let permitted = a.post(Event::Permit { tag: tag.clone() });
    let result = checklist().run();
    let wrong = Summary {
        count: 1,
        distinct: 1,
        sum: 1,
        sum_squares: 1,
    };
    b.denied(Event::Return {
        tag: tag.clone(),
        result,
    });
    a.denied(Event::Cancel { tag: tag.clone() });
    a.denied(Event::Permit { tag: tag.clone() });
    b.post(Event::Claim { tag: tag.clone() });
    b.reopen();
    b.denied(Event::Claim { tag: tag.clone() });
    b.denied(Event::Cancelled { order: o.clone() });
    b.denied(Event::Return {
        tag: tag.clone(),
        result: wrong,
    });
    b.denied(Event::Return {
        tag: tag.clone(),
        result: Summary {
            sum_squares: u64::MAX,
            ..result
        },
    });
    b.post(Event::Return {
        tag: tag.clone(),
        result,
    });
    b.denied(Event::Return {
        tag: tag.clone(),
        result,
    });
    a.act(Change::Pause).unwrap();
    a.denied(Event::Review {
        tag: tag.clone(),
        result: wrong,
    });
    a.denied(Event::Review {
        tag: sha256_hex(b"other"),
        result,
    });
    a.post(Event::Review {
        tag: tag.clone(),
        result,
    });
    a.denied(Event::Review {
        tag: tag.clone(),
        result,
    });
    b.post(Event::Mirror { tag: tag.clone() });
    b.denied(Event::Mirror { tag: tag.clone() });
    assert_eq!(a.ledger(), b.ledger());
    assert_eq!(b.state().operator_receipt(), &accepted);
    assert!(b.state().reviews.is_empty() && a.state().reviews.is_empty());
    let before = a.ledger().clone();
    assert_eq!(before.work.as_ref().unwrap().result, Some(result));
    assert_eq!(a.phase(), Some(Phase::Pending));
    a.transfer_to(&mut b, 2);
    b.transfer_to(&mut a, 3);
    assert_eq!(a.ledger(), &before);
    assert!(a.state().paused);
    a.act(Change::Resume).unwrap();
    a.denied(Event::Issue { order: a.order() });
    b.denied(Event::Claim { tag: tag.clone() });
    a.denied(Event::Review { tag, result });
    let j = a.j.as_ref().unwrap();
    assert_eq!(
        j.receipt(&permitted.effective.project, &permitted.operation),
        Some(&permitted)
    );
    assert!(j.receipt(&id(), &permitted.operation).is_none());
}

#[test]
fn an_unsettled_order_or_divergent_terminal_digest_prevents_a_cut() {
    let (mut a, mut b) = pair();
    // A stale reservation may cross a just-issued order in transit.
    let mut cut = b.reserve(&a, 2);
    let order = a.order();
    let tag = order.tag();
    a.post(Event::Issue {
        order: order.clone(),
    });
    cut.coverage = Coverage::WithChecklist {
        ledger: a.ledger().tag(),
    };
    assert_eq!(
        a.step(Step::Freeze {
            cut: Box::new(cut),
            release_id: release_id()
        }),
        Err(Error::Denied)
    );
    b.step(Step::Withdraw {}).unwrap();
    b.post(Event::Receive { order });
    b.post(Event::Accept { tag: tag.clone() });
    a.post(Event::Acknowledged { tag: tag.clone() });
    a.post(Event::Permit { tag: tag.clone() });
    b.post(Event::Claim { tag: tag.clone() });
    let result = checklist().run();
    b.post(Event::Return {
        tag: tag.clone(),
        result,
    });
    // Exercise the ledger independently of the controller's report checks.
    let conflicting = Summary {
        count: 4,
        distinct: 1,
        sum: 4,
        sum_squares: 4,
    };
    a.post(Event::Review {
        tag: tag.clone(),
        result: conflicting,
    });
    b.post(Event::Mirror { tag });
    assert_ne!(a.ledger().tag(), b.ledger().tag());
    let mut cut = b.reserve(&a, 3);
    cut.coverage = Coverage::WithChecklist {
        ledger: b.ledger().tag(),
    };
    assert_eq!(
        a.step(Step::Freeze {
            cut: Box::new(cut.clone()),
            release_id: release_id()
        }),
        Err(Error::Denied)
    );
    cut.coverage = Coverage::WithChecklist {
        ledger: a.ledger().tag(),
    };
    a.freeze(&cut);
    assert_eq!(
        b.step(Step::Stage { cut: Box::new(cut) }),
        Err(Error::Denied)
    );
    a.reopen();
    b.reopen();
    assert!(!a.state().manages() && !b.state().manages());
}

#[test]
fn cancellation_can_arrive_first_and_cannot_erase_a_prior_claim() {
    for received in 0..=2 {
        let (mut a, mut b) = pair();
        let order = a.order();
        let tag = order.tag();
        a.post(Event::Issue {
            order: order.clone(),
        });
        if received > 0 {
            b.post(Event::Receive {
                order: order.clone(),
            });
            b.denied(Event::Cancelled { order: a.order() });
        }
        if received == 2 {
            b.post(Event::Accept { tag: tag.clone() });
        }
        // The acceptance reply may still be in flight when cancelled.
        a.post(Event::Cancel { tag: tag.clone() });
        a.denied(Event::Acknowledged { tag: tag.clone() });
        b.post(Event::Cancelled {
            order: order.clone(),
        });
        b.reopen();
        b.denied(Event::Accept { tag: tag.clone() });
        b.denied(Event::Claim { tag: tag.clone() });
        b.denied(Event::Receive {
            order: order.clone(),
        });
        assert_eq!(a.ledger(), b.ledger());
        assert_eq!(b.phase(), Some(Phase::Cancelled));
        a.transfer_to(&mut b, 2);
        b.denied(Event::Issue { order: b.order() });
        a.denied(Event::Receive { order });
    }
}

#[test]
fn a_late_restriction_blocks_new_claims_but_prior_results_are_recordable() {
    for accepted in [false, true] {
        let (mut a, mut b, order) = start_pair();
        let tag = order.tag();
        let stale = b.state().version.clone();
        if accepted {
            b.post(Event::Accept { tag: tag.clone() });
        }
        let mut stale_intent = stale;
        stale_intent.revision -= 1;
        b.j.as_mut()
            .unwrap()
            .fence_stale_stop(id(), &stale_intent)
            .unwrap();
        b.reopen();
        assert!(b.state().control.as_ref().unwrap().pending_stop);
        b.denied(Event::Accept { tag: tag.clone() });
        b.denied(Event::Claim { tag: tag.clone() });
        a.peer_hold();
        a.reopen();
        a.denied(Event::Permit { tag: tag.clone() });
        a.post(Event::Cancel { tag: tag.clone() });
        b.post(Event::Cancelled { order });
        assert_eq!(b.ledger(), a.ledger());
        assert!(!b.state().can_prepare());
        assert_eq!(a.act(Change::Resume), Err(Error::Denied));
    }
    let (mut a, mut b, order) = start_pair();
    let tag = order.tag();
    b.post(Event::Accept { tag: tag.clone() });
    a.post(Event::Acknowledged { tag: tag.clone() });
    a.post(Event::Permit { tag: tag.clone() });
    b.post(Event::Claim { tag: tag.clone() });
    a.act(Change::Revoke).unwrap();
    b.peer_hold();
    a.peer_hold();
    a.reopen();
    b.reopen();
    let result = checklist().run();
    b.post(Event::Return {
        tag: tag.clone(),
        result,
    });
    a.post(Event::Review {
        tag: tag.clone(),
        result,
    });
    b.post(Event::Mirror { tag: tag.clone() });
    assert_eq!(a.ledger(), b.ledger());
    b.denied(Event::Claim { tag });
    assert!(!a.state().manages() && !b.state().manages());
}

#[test]
fn an_older_follower_image_cannot_overrule_the_new_manager() {
    let (mut a, mut b) = pair();
    a.act(Change::Pause).unwrap();
    a.transfer_to(&mut b, 2);
    let mut order = b.order();
    assert!(order.leader.paused);
    b.denied(Event::Issue {
        order: order.clone(),
    });
    b.act(Change::Resume).unwrap();
    order = b.order();
    assert!(a.state().paused && !order.leader.paused);
    let mut prior = order.clone();
    prior.leader.term -= 1;
    prior.leader.permissions -= 1;
    a.denied(Event::Receive {
        order: prior.clone(),
    });
    a.denied(Event::Cancelled { order: prior });
    b.post(Event::Issue {
        order: order.clone(),
    });
    a.post(Event::Receive {
        order: order.clone(),
    });
    a.post(Event::Accept { tag: order.tag() });
    b.post(Event::Acknowledged { tag: order.tag() });
    b.post(Event::Permit { tag: order.tag() });
    a.post(Event::Claim { tag: order.tag() });
}

#[test]
fn every_journal_boundary_reconciles_by_operation_and_never_releases_a_claim_twice() {
    for fault in [1, 2] {
        for at in 0..13 {
            let (mut a, mut b) = pair();
            let o = a.order();
            let tag = o.tag();
            let result = checklist().run();
            let events = [
                (true, Event::Issue { order: o.clone() }),
                (false, Event::Receive { order: o.clone() }),
                (false, Event::Accept { tag: tag.clone() }),
                (true, Event::Acknowledged { tag: tag.clone() }),
                (true, Event::Permit { tag: tag.clone() }),
                (false, Event::Claim { tag: tag.clone() }),
                (
                    false,
                    Event::Return {
                        tag: tag.clone(),
                        result,
                    },
                ),
                (
                    true,
                    Event::Review {
                        tag: tag.clone(),
                        result,
                    },
                ),
                (false, Event::Mirror { tag: tag.clone() }),
                (true, Event::Cancel { tag: tag.clone() }),
                (false, Event::Cancelled { order: o.clone() }),
                (true, Event::PeerRestricted { tag: o.tip.clone() }),
                (false, Event::PermitSeen { tag: tag.clone() }),
            ];
            let end = match at {
                0..=8 => at,
                12 => 5,
                _ => 4,
            };
            for (source, event) in &events[..end] {
                let endpoint = if *source { &mut a } else { &mut b };
                endpoint.post(event.clone());
            }
            let (source, event) = events[at].clone();
            let endpoint = if source { &mut a } else { &mut b };
            let prior = endpoint.ledger().clone();
            let op = command(endpoint.j.as_ref().unwrap(), 1, dispatch(event.clone()));
            assert!(body(&op).unwrap().len() <= 2048);
            endpoint.seal.stop.set(fault);
            let j = endpoint.j.as_mut().unwrap();
            assert_eq!(j.commit(op.clone(), || true), Err(Error::Uncertain));
            assert_eq!(j.commit(op.clone(), || true), Err(Error::Uncertain));
            for _ in 0..2 {
                endpoint.reopen();
                let j = endpoint.j.as_mut().unwrap();
                let receipt = j.receipt(&op.expected.project, &op.operation).unwrap();
                assert_eq!(
                    receipt.action,
                    if fault == 1 {
                        "cancelled"
                    } else {
                        event.label()
                    }
                );
                assert_eq!(j.commit(op.clone(), || true), Err(Error::Denied));
                assert!(endpoint.ledger().valid());
                if fault == 1 {
                    assert_eq!(endpoint.ledger(), &prior);
                    if op.change.restricts() {
                        assert!(endpoint.state().paused);
                    }
                } else {
                    endpoint.denied(event.clone());
                }
                if at == 12 {
                    assert_eq!(
                        endpoint.state().control.as_ref().unwrap().permit_seen,
                        fault == 2
                    );
                    assert_eq!(endpoint.phase(), Some(Phase::Accepted));
                }
                if at == 11 {
                    assert!(endpoint.state().control.as_ref().unwrap().peer_restricted);
                    endpoint.denied(Event::Permit { tag: tag.clone() });
                }
            }
        }
    }
}

#[test]
fn permit_seen_is_a_single_local_fact_not_a_claim_or_a_cancellable_order() {
    let (mut a, mut b, order) = start_pair();
    let tag = order.tag();
    let seen = Event::PermitSeen { tag: tag.clone() };
    b.denied(seen.clone());
    let accept = b.post(Event::Accept { tag: tag.clone() });
    a.post(Event::Acknowledged { tag: tag.clone() });
    a.denied(seen.clone());
    b.denied(Event::PermitSeen {
        tag: a.order().tag(),
    });
    a.post(Event::Permit { tag: tag.clone() });
    let agreed = b.ledger().clone();
    b.post(seen.clone());
    b.reopen();
    let ctrl = b.state().control.as_ref().unwrap();
    assert!(ctrl.permit_seen);
    assert_eq!(ctrl.last_user.as_ref(), Some(&accept));
    assert_eq!(b.ledger(), &agreed);
    assert_eq!(b.phase(), Some(Phase::Accepted));
    b.denied(seen.clone());
    b.denied(Event::Cancelled { order });
    b.denied(Event::Return {
        tag: tag.clone(),
        result: checklist().run(),
    });
    b.post(Event::Claim { tag: tag.clone() });
    b.denied(seen);
    b.denied(Event::Claim { tag });
}

#[test]
fn only_the_separately_enrolled_partner_can_bind_a_host_to_this_action() {
    let (_, mut b, o) = start_pair();
    let tag = o.tag();
    b.denied(Event::Engage { tag: tag.clone() });
    b.denied(Event::Bound {
        tag,
        receipt: sha256_hex(b"worker"),
    });

    let project = id();
    let input = Input::codex(&checklist()).unwrap();
    let enroll_v4 = |side| Change::EnrollDispatch {
        binding: binding(1),
        history: sha256_hex(b"codex history"),
        permission: sha256_hex(b"installation"),
        side,
        input: input.clone(),
    };
    let mut a = Endpoint::enroll_with(&project, enroll_v4(Side::Origin));
    let mut b = Endpoint::enroll_with(&project, enroll_v4(Side::Partner));
    a.act(appoint(1)).unwrap();
    let mut order = a.order();
    a.denied(Event::Issue {
        order: order.clone(),
    });
    order.input = input;
    let tag = order.tag();
    a.post(Event::Issue {
        order: order.clone(),
    });
    b.post(Event::Receive { order });
    let engage = Event::Engage { tag: tag.clone() };
    let bound = Event::Bound {
        tag: tag.clone(),
        receipt: sha256_hex(b"message and host"),
    };
    let claim = Event::Claim { tag: tag.clone() };
    a.denied(engage.clone());
    b.denied(Event::Accept { tag: tag.clone() });
    b.denied(bound.clone());
    b.post(engage.clone());
    b.reopen();
    b.denied(engage);
    b.denied(claim.clone());
    b.denied(Event::Bound {
        tag,
        receipt: "bad".into(),
    });
    b.post(bound.clone());
    b.reopen();
    assert!(b.state().control.as_ref().unwrap().delivery.is_some());
    b.denied(bound);
    b.post(claim.clone());
    b.reopen();
    b.denied(claim);
}
