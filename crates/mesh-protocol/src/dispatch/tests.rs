use super::*;
use crate::{
    checklist::MAX_ITEMS,
    handoff::{
        self, Coverage, Cut, Frame, Grant, Offer, Statement, Station, Step, MAX_FRAME, MAX_REVIEWS,
        PAGE, ROW,
    },
    project::{id, Binding, Change, Owner, Query, Record, Version},
    project_view::{Image, Review},
    recovery,
};
use serde_json::json;
use std::collections::BTreeSet;

fn grant() -> Grant {
    let station = |host: &str| Station {
        host: host.into(),
        node: format!("node-{host}"),
        pin: hash(host),
    };
    Grant {
        version: VERSION,
        scope: SCOPE.into(),
        epoch: 1,
        origin: station("mac"),
        partner: station("win"),
    }
}

fn frame(phase: Phase) -> Frame {
    // The count, distinct count and totals each need their maximum digit width.
    let high = (0..MAX_ITEMS).map(|i| 1_000_000 - i).collect::<Vec<_>>();
    let raw = json!({"version":1,"items":high});
    let list = Checklist::parse(&serde_json::to_vec(&raw).unwrap()).unwrap();
    let input = Input::new(&list);
    let history = grant().history();
    let leader = Leader::new(
        u64::MAX - 2,
        u64::MAX - 1,
        &Image {
            primary: Some("abcdef12".into()),
            ..Image::default()
        },
    )
    .unwrap();
    let order = Order {
        history: history.clone(),
        tip: hash("current"),
        from: Side::Partner,
        leader: leader.clone(),
        task: id(),
        run: id(),
        action: id(),
        worker: id(),
        input: input.clone(),
    };
    let manager = !matches!(phase, Phase::Claimed | Phase::Returned);
    let work = Work {
        order: order.clone(),
        phase,
        result: matches!(phase, Phase::Returned | Phase::Pending).then(|| list.run()),
    };
    Frame {
        history,
        tip: order.tip,
        challenge: id(),
        echo: Some(id()),
        side: if manager {
            order.from
        } else {
            order.from.peer()
        },
        state: if manager {
            Statement::Managing {
                leader: Some(leader),
                cancelled: None,
            }
        } else {
            Statement::Follower {}
        },
        dispatch: Some(Box::new(Report {
            instance: if manager { id() } else { order.worker },
            ledger: Ledger {
                input,
                work: Some(work),
            },
            restricted: false,
            go_for: None,
        })),
    }
}

#[test]
fn only_the_exact_grant_can_select_dispatch_and_its_new_history() {
    let variants = [
        (handoff::VERSION, handoff::SCOPE),
        (recovery::VERSION, recovery::SCOPE),
        (VERSION, SCOPE),
        (CODEX_VERSION, CODEX_SCOPE),
    ];
    let mut projects = BTreeSet::new();
    let mut histories = BTreeSet::new();
    for (version, _) in variants {
        for (required, scope) in variants {
            let mut g = Grant {
                version,
                scope: scope.into(),
                ..grant()
            };
            assert_eq!(g.valid(), version == required);
            assert_eq!(
                g.dispatch(),
                g.valid() && matches!(version, VERSION | CODEX_VERSION)
            );
            assert_eq!(
                g.codex(),
                version == CODEX_VERSION && required == CODEX_VERSION
            );
            assert_eq!(
                g.recovery(),
                version == recovery::VERSION && required == recovery::VERSION
            );
            if g.valid() {
                assert!(projects.insert(g.project()) && histories.insert(g.history()));
                let project = g.project();
                let history = g.history();
                g.epoch += 1;
                assert_eq!(g.project(), project);
                assert_ne!(g.history(), history);
            }
        }
    }
    for g in [
        Grant {
            version: 4,
            ..grant()
        },
        Grant {
            epoch: 0,
            ..grant()
        },
        Grant {
            scope: crate::project_view::SCOPE.into(),
            ..grant()
        },
    ] {
        assert!(!g.valid());
    }
    let mut extra = json!(grant());
    extra["task"] = json!(id());
    assert!(serde_json::from_value::<Grant>(extra).is_err());
}

#[test]
fn order_identity_binds_each_id_the_input_and_the_management_position() {
    let mut d = frame(Phase::Offered).dispatch.unwrap().ledger;
    let order = &d.work.as_ref().unwrap().order;
    let ids = ["task", "run", "action", "worker"];
    for (n, field) in ids.iter().copied().enumerate() {
        let mut value = json!(order);
        value[field] = json!(id());
        let other: Order = serde_json::from_value(value.clone()).unwrap();
        assert!(other.valid());
        assert_ne!(other.tag(), order.tag());
        for bad in [String::new(), uuid::Uuid::nil().to_string(), "A".repeat(36)] {
            value[field] = json!(bad);
            assert!(!serde_json::from_value::<Order>(value.clone())
                .unwrap()
                .valid());
        }
        for earlier in &ids[..n] {
            value[field] = value[*earlier].clone();
            assert!(!serde_json::from_value::<Order>(value.clone())
                .unwrap()
                .valid());
        }
    }
    for field in ["tip", "history"] {
        let mut value = json!(order);
        value[field] = json!(hash(field));
        assert_ne!(
            serde_json::from_value::<Order>(value.clone())
                .unwrap()
                .tag(),
            order.tag()
        );
        value[field] = json!(id());
        assert!(!serde_json::from_value::<Order>(value).unwrap().valid());
    }
    for count in [0, MAX_ITEMS + 1, usize::MAX] {
        assert!(!Input {
            count,
            ..d.input.clone()
        }
        .valid());
    }
    let mut paused = order.clone();
    paused.leader.paused = true;
    assert!(!paused.valid());
    let tag = d.tag();
    d.input.digest = hash("other");
    assert!(d.input.valid() && !d.valid());
    assert_ne!(d.tag(), tag);
    d.input.digest = "f".repeat(65);
    assert!(!d.input.valid());
}

#[test]
fn only_returned_and_pending_have_a_result_and_only_terminal_work_can_transfer() {
    for stage in [
        Phase::Offered,
        Phase::Accepted,
        Phase::Permitted,
        Phase::Claimed,
        Phase::Returned,
        Phase::Pending,
        Phase::Cancelled,
    ] {
        let f = frame(stage);
        assert!(f.valid());
        let mut d = f.dispatch.unwrap().ledger;
        assert_eq!(
            d.settled(),
            matches!(stage, Phase::Pending | Phase::Cancelled)
        );
        let w = d.work.as_mut().unwrap();
        let one = Summary {
            count: 1,
            distinct: 1,
            sum: 1,
            sum_squares: 1,
        };
        if matches!(stage, Phase::Returned | Phase::Pending) {
            let mut bad = w.result.take().unwrap();
            assert!(!w.valid());
            bad.distinct = 0;
            w.result = Some(bad);
            assert!(!w.valid());
            w.result = Some(one);
        } else {
            w.result = Some(Summary {
                count: MAX_ITEMS,
                distinct: 1,
                sum: 0,
                sum_squares: 0,
            });
        }
        assert!(!d.valid());
        d.work = None;
        assert!(d.valid() && d.settled());
    }
}

#[test]
fn no_scripts_raw_inputs_or_menu_events_can_be_added_to_a_report() {
    let f = frame(Phase::Pending);
    let value = json!(f);
    for (pointer, field) in [
        ("", "event"),
        ("/dispatch", "command"),
        ("/dispatch/ledger", "go_for"),
        ("/dispatch/ledger/input", "items"),
        ("/dispatch/ledger/work", "path"),
        ("/dispatch/ledger/work/order", "thread"),
        ("/dispatch/ledger/work/order/input", "prompt"),
        ("/dispatch/ledger/work/result", "budget"),
    ] {
        let mut altered = value.clone();
        altered.pointer_mut(pointer).unwrap()[field] = json!("extra");
        assert!(serde_json::from_value::<Frame>(altered).is_err());
    }
    let permit = Event::Permit { tag: hash("order") };
    let mut armed = json!(permit);
    armed["go_for"] = json!(id());
    assert!(serde_json::from_value::<Event>(armed).is_err());
    assert!(serde_json::from_value::<Report>(json!(permit)).is_err());
    assert!(
        serde_json::from_value::<Query>(json!({"version":1,"folder":"pair","read":permit}))
            .is_err()
    );
}

#[test]
fn go_is_ephemeral_and_bound_to_one_echo_tip_leader_and_side() {
    let mut f = frame(Phase::Permitted);
    let fact = f.dispatch.as_ref().unwrap().ledger.clone();
    assert!(f.valid());
    assert!(json!(f)["dispatch"].get("go_for").is_none());
    f.dispatch.as_mut().unwrap().go_for = f.echo.clone();
    assert!(f.valid());
    assert_eq!(fact, f.dispatch.as_ref().unwrap().ledger);
    // A permitted ledger on disk has no start signal. Consuming a fresh
    // challenge and rejecting duplicates belong to the exchange actor.
    assert!(!serde_json::to_string(&fact).unwrap().contains("go_for"));
    for (field, bad) in [
        ("echo", json!(id())),
        ("echo", json!(null)),
        ("history", json!(hash("different"))),
        ("tip", json!(hash("later"))),
        ("side", json!(f.side.peer())),
        ("state", json!(Statement::Follower {})),
        (
            "state",
            json!(Statement::Managing {
                leader: None,
                cancelled: None
            }),
        ),
    ] {
        let mut raw = json!(f);
        raw[field] = bad;
        assert!(!serde_json::from_value::<Frame>(raw).unwrap().valid());
    }
    let mut changed = f.clone();
    let Statement::Managing {
        leader: Some(leader),
        ..
    } = &mut changed.state
    else {
        unreachable!()
    };
    leader.view = hash("other");
    assert!(!changed.valid());
    let mut restricted = f.clone();
    restricted.dispatch.as_mut().unwrap().restricted = true;
    assert!(!restricted.valid());
    let mut invalid_sender = f.clone();
    invalid_sender.dispatch.as_mut().unwrap().instance = hash("not a worker id");
    assert!(!invalid_sender.valid());
    let ledger = &mut f.dispatch.as_mut().unwrap().ledger;
    ledger.work.as_mut().unwrap().phase = Phase::Accepted;
    assert!(!f.valid());
    f.dispatch.as_mut().unwrap().go_for = None;
    assert!(f.valid());
    for state in [
        Statement::Hello {},
        Statement::Recovery {
            report: Box::new(recovery::Report::Stopped { tag: hash(1) }),
        },
    ] {
        f.state = state;
        assert!(!f.valid());
    }
    for phase in [Phase::Claimed, Phase::Returned] {
        let mut wrong = frame(phase);
        wrong.side = wrong.side.peer();
        assert!(!wrong.valid());
    }
}

fn frozen(reviews: usize) -> (Frame, String) {
    let mut frame = frame(Phase::Pending);
    let d = &mut frame.dispatch.as_mut().unwrap().ledger;
    let image = Image {
        primary: Some("12345678".into()),
        paused: false,
        reviews: (1..=reviews)
            .map(|n| Review {
                commit: format!("{n:064x}"),
                seen: false,
            })
            .collect(),
    };
    let leader = Leader::new(u64::MAX - 2, u64::MAX - 1, &image).unwrap();
    d.work.as_mut().unwrap().order.leader = leader.clone();
    let owner = Owner {
        thread: hash(1),
        instance: hash(2),
    };
    let release_id = id();
    let cut = Cut {
        history: frame.history.clone(),
        previous: frame.tip.clone(),
        from: frame.side,
        round: u64::MAX,
        transfer: id(),
        release_digest: Cut::commitment(&release_id),
        coverage: Coverage::WithChecklist { ledger: d.tag() },
        offer: Offer::new(id(), &leader, &owner),
        leader,
    };
    let offset = reviews - PAGE;
    frame.state = Statement::Frozen {
        cut: Box::new(cut),
        offset,
        items: image.reviews[offset..].to_vec(),
    };
    assert!(frame.valid());
    (frame, release_id)
}

#[test]
fn frozen_requires_the_matching_settled_ledger_and_exact_outer_position() {
    let (f, _) = frozen(PAGE);
    let mut missing = f.clone();
    missing.dispatch = None;
    assert!(!missing.valid());
    for (field, v) in [
        ("history", json!(hash("other"))),
        ("previous", json!(hash("old"))),
        ("from", json!(f.side.peer())),
        (
            "coverage",
            json!(Coverage::WithChecklist {
                ledger: hash("different")
            }),
        ),
        ("coverage", json!(Coverage::ManagementPauseReviewsOnly)),
    ] {
        let mut raw = json!(f);
        raw["state"]["cut"][field] = v;
        assert!(!serde_json::from_value::<Frame>(raw).unwrap().valid());
    }
    let mut active = f.clone();
    let d = &mut active.dispatch.as_mut().unwrap().ledger;
    let work = d.work.as_mut().unwrap();
    work.phase = Phase::Accepted;
    work.result = None;
    assert!(d.valid());
    let Statement::Frozen { cut, .. } = &mut active.state else {
        unreachable!()
    };
    cut.coverage = Coverage::WithChecklist { ledger: d.tag() };
    assert!(!active.valid());
    let Statement::Frozen { cut, .. } = &mut missing.state else {
        unreachable!()
    };
    cut.coverage = Coverage::ManagementPauseReviewsOnly;
    assert!(missing.valid());
    assert!(json!(missing).get("dispatch").is_none());
}

#[test]
fn maximal_complete_page_and_largest_local_rows_fit_preexisting_limits() {
    let (f, release_id) = frozen(MAX_REVIEWS);
    let bytes = serde_json::to_vec(&f).unwrap();
    assert!(bytes.len() <= MAX_FRAME && MAX_FRAME <= 16 * 1024);
    assert_eq!(serde_json::from_slice::<Frame>(&bytes).unwrap(), f);
    let Statement::Frozen { cut, offset, items } = &f.state else {
        unreachable!()
    };
    assert_eq!((*offset, items.len()), (MAX_REVIEWS - PAGE, PAGE));
    assert!(cut.released_by(&release_id));
    for size in [PAGE - 1, PAGE + 1] {
        let mut bad = f.clone();
        let Statement::Frozen { items, .. } = &mut bad.state else {
            unreachable!()
        };
        items.resize(size, items[0].clone());
        assert!(!bad.valid());
    }
    let d = &f.dispatch.as_ref().unwrap().ledger;
    let work = d.work.as_ref().unwrap();
    let order = &work.order;
    let result = work.result.unwrap();
    let tag = order.tag();
    let mut worst = 0;
    let mut check = |change| {
        let row = Record {
            operation: id(),
            expected: Version {
                project: grant().project(),
                revision: u64::MAX - 1,
                term: u64::MAX - 2,
                permissions: u64::MAX - 1,
            },
            change,
        };
        let raw = serde_json::to_vec(&row).unwrap();
        assert!(
            raw.len() <= 2048,
            "{} exceeds journal bound",
            row.change.label()
        );
        assert_eq!(row, serde_json::from_slice::<Record>(&raw).unwrap());
        worst = worst.max(raw.len());
    };
    check(Change::EnrollDispatch {
        binding: Binding {
            label: hash(3),
            directory: hash(4),
            host: hash(5),
        },
        history: f.history.clone(),
        permission: hash(6),
        side: f.side,
        input: d.input.clone(),
    });
    for event in [
        Event::Issue {
            order: order.clone(),
        },
        Event::Receive {
            order: order.clone(),
        },
        Event::Cancelled {
            order: order.clone(),
        },
        Event::Return {
            tag: tag.clone(),
            result,
        },
        Event::Review { tag, result },
    ] {
        check(Change::Dispatch {
            event: Box::new(event),
        });
    }
    for event in [
        Step::Freeze {
            cut: cut.clone(),
            release_id,
        },
        Step::Stage { cut: cut.clone() },
        Step::Append {
            tag: cut.tag(),
            offset: MAX_REVIEWS - ROW,
            items: items[PAGE - ROW..].to_vec(),
        },
    ] {
        check(Change::Transfer {
            event: Box::new(event),
        });
    }
    println!(
        "dispatch_max_frame={} dispatch_max_event={worst}",
        bytes.len()
    );
}

#[test]
fn model_grant_enforces_limits_direction_and_disjoint_wire_images() {
    let make = |v: Vec<u32>| {
        Checklist::parse(&serde_json::to_vec(&json!({"version":1,"items":v})).unwrap()).unwrap()
    };
    let list = make(vec![99; 16]);
    for v in [vec![100], vec![0; 17]] {
        let large = make(v);
        assert!(Input::new(&large).valid());
        assert!(Input::codex(&large).is_none());
    }
    let old = Input::new(&list);
    assert_eq!(
        serde_json::to_value(&old).unwrap(),
        json!({"count":16,"digest":old.digest})
    );
    let new = Input::codex(&list).unwrap();
    assert!(new.valid());
    assert!(!Input {
        count: 17,
        ..new.clone()
    }
    .valid());
    let mut unit = frame(Phase::Offered)
        .dispatch
        .unwrap()
        .ledger
        .work
        .unwrap()
        .order;
    unit.from = Side::Origin;
    unit.input = old;
    let tag = unit.tag();
    unit.input = new;
    assert!(unit.valid());
    assert_ne!(unit.tag(), tag);
    unit.from = Side::Partner;
    assert!(!unit.valid());
}
