use super::*;
use mesh_protocol::{checklist::Checklist, dispatch::Input, handoff::Leader, project_view::Image};
use std::{fs, path::PathBuf, process::Command};
use tempfile::TempDir;

fn pin() -> String {
    sha256_hex(b"profile")
}
fn host() -> String {
    sha256_hex(b"dedicated pipe")
}
fn turn() -> String {
    sha256_hex(b"delivered turn")
}
fn list() -> Checklist {
    Checklist::parse(br#"{"version":1,"items":[0,3,3,99]}"#).unwrap()
}
fn order() -> Order {
    Order {
        history: sha256_hex(b"history"),
        tip: sha256_hex(b"base"),
        from: Side::Origin,
        leader: Leader::new(
            1,
            2,
            &Image {
                primary: Some("abcdef12".into()),
                ..Image::default()
            },
        )
        .unwrap(),
        task: id(),
        run: id(),
        action: id(),
        worker: id(),
        input: Input::codex(&list()).unwrap(),
    }
}
fn db_path() -> (TempDir, PathBuf) {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().canonicalize().unwrap().join("outbox.sqlite");
    (temp, path)
}
fn fresh(path: &Path, order: &Order) -> Outbox {
    fs::File::create_new(path).unwrap();
    Outbox::create(path, &order.history, &pin()).unwrap()
}

#[test]
fn delivery_reservation_never_confers_a_claim_or_opens_another_action() {
    let (_temp, path) = db_path();
    let mut order = order();
    let mut db = fresh(&path, &order);
    order.input.codex = false;
    assert_eq!(db.reserve(&order, &host()), Err(Error::Denied));
    order.input.codex = true;
    order.from = Side::Partner;
    assert_eq!(db.reserve(&order, &host()), Err(Error::Denied));
    order.from = Side::Origin;
    assert!(db.reserve(&order, "plain text").is_err());
    assert_eq!(db.status(&order), Ok(None));
    assert!(db.claim(&order, &host(), || true).is_err());
    db.reserve(&order, &host()).unwrap();
    let first = db.status(&order).unwrap().unwrap();
    assert!(!first.claimed && first.result.is_none() && first.turn.is_none());
    assert!(valid_id(&first.message) && separate_message(&order, &first.message));
    assert_eq!(first.host, host());
    assert!(db.complete(&order, &host(), &turn(), list().run()).is_err());
    assert_eq!(db.claim(&order, &host(), || false), Err(Error::Changed));
    // Also test the final check, after the transaction has written its row.
    let gate = std::cell::Cell::new(true);
    assert_eq!(
        db.claim(&order, &host(), || gate.replace(false)),
        Err(Error::Changed)
    );
    assert!(!gate.get());
    drop(db);
    let mut db = Outbox::open(&path, &order.history, &pin()).unwrap();
    db.reserve(&order, &host()).unwrap();
    assert_eq!(db.status(&order).unwrap(), Some(first.clone()));
    for other in [
        Order {
            action: id(),
            ..order.clone()
        },
        Order {
            run: id(),
            ..order.clone()
        },
        Order {
            history: sha256_hex(b"another"),
            ..order.clone()
        },
        Order {
            worker: id(),
            ..order.clone()
        },
        Order {
            tip: sha256_hex(b"moved"),
            ..order.clone()
        },
        Order {
            input: Input::new(&list()),
            ..order.clone()
        },
    ] {
        assert_eq!(db.status(&other), Err(Error::Denied));
        assert!(db.reserve(&other, &host()).is_err());
        assert!(db.claim(&other, &host(), || true).is_err());
        assert!(db.complete(&other, &host(), &turn(), list().run()).is_err());
    }
    assert!(db.reserve(&order, &pin()).is_err());
    assert!(db.claim(&order, &pin(), || true).is_err());
    assert_eq!(db.status(&order).unwrap(), Some(first));
}

#[test]
fn delivery_accepts_one_result_only_for_the_claimed_host_and_turn() {
    let (_temp, path) = db_path();
    let order = order();
    let mut db = fresh(&path, &order);
    db.reserve(&order, &host()).unwrap();
    let message = db.status(&order).unwrap().unwrap().message;
    db.claim(&order, &host(), || true).unwrap();
    let result = list().run();
    assert!(db.complete(&order, &pin(), &turn(), result).is_err());
    assert!(db.complete(&order, &host(), "raw turn", result).is_err());
    for invalid in [
        Summary {
            count: 1,
            distinct: 1,
            sum: 7,
            sum_squares: 49,
        },
        Summary {
            distinct: 0,
            ..result
        },
        Summary {
            count: 4,
            distinct: 1,
            sum: 400,
            sum_squares: 40000,
        },
        Summary {
            count: 4,
            distinct: 2,
            sum: 100,
            sum_squares: 10000,
        },
    ] {
        assert!(db.complete(&order, &host(), &turn(), invalid).is_err());
    }
    db.complete(&order, &host(), &turn(), result).unwrap();
    drop(db);
    let mut db = Outbox::open(&path, &order.history, &pin()).unwrap();
    db.reserve(&order, &host()).unwrap();
    assert!(db.claim(&order, &host(), || true).is_err());
    db.complete(&order, &host(), &turn(), result).unwrap();
    assert!(db.complete(&order, &host(), &pin(), result).is_err());
    let other = Checklist::parse(br#"{"version":1,"items":[3,3,3,3]}"#)
        .unwrap()
        .run();
    assert!(db.complete(&order, &host(), &turn(), other).is_err());
    assert_eq!(
        db.status(&order).unwrap(),
        Some(Status {
            message,
            host: host(),
            claimed: true,
            turn: Some(turn()),
            result: Some(result)
        })
    );
}

#[test]
fn delivery_stale_writer_cannot_reclaim_or_report_an_old_status() {
    let (_temp, path) = db_path();
    let order = order();
    let mut db = fresh(&path, &order);
    db.reserve(&order, &host()).unwrap();
    let mut stale = Outbox::open(&path, &order.history, &pin()).unwrap();
    db.claim(&order, &host(), || true).unwrap();
    assert!(stale.claim(&order, &host(), || true).is_err());
    assert!(stale.status(&order).is_err());
    assert!(stale
        .complete(&order, &host(), &turn(), list().run())
        .is_err());
    assert!(db.status(&order).unwrap().unwrap().claimed);
}

#[test]
fn delivery_contending_writers_commit_at_most_one_claim() {
    let (_temp, path) = db_path();
    let order = order();
    let mut a = fresh(&path, &order);
    a.reserve(&order, &host()).unwrap();
    let b = Outbox::open(&path, &order.history, &pin()).unwrap();
    let ready = std::sync::Barrier::new(2);
    let attempt = |mut db: Outbox| {
        ready.wait();
        db.claim(&order, &host(), || true).is_ok()
    };
    std::thread::scope(|scope| {
        let left = scope.spawn(|| attempt(a));
        let right = scope.spawn(|| attempt(b));
        assert_ne!(left.join().unwrap(), right.join().unwrap());
    });
    let db = Outbox::open(&path, &order.history, &pin()).unwrap();
    assert!(db.status(&order).unwrap().unwrap().claimed);
}

#[test]
fn delivery_never_recreates_missing_incompatible_or_torn_storage() {
    let (_temp, path) = db_path();
    let order = order();
    let open = || Outbox::open(&path, &order.history, &pin());
    assert!(open().is_err());
    assert!(Outbox::create(&path, &order.history, &pin()).is_err());
    fs::File::create_new(&path).unwrap();
    assert!(open().is_err());
    let mut db = Outbox::create(&path, &order.history, &pin()).unwrap();
    db.reserve(&order, &host()).unwrap();
    db.claim(&order, &host(), || true).unwrap();
    drop(db);
    assert!(Outbox::create(&path, &order.history, &pin()).is_err());
    assert!(Outbox::open(&path, &order.history, &host()).is_err());
    assert!(Outbox::open(&path, &turn(), &pin()).is_err());
    let edit = |sql| Connection::open(&path).unwrap().execute_batch(sql).unwrap();
    edit("CREATE TABLE extra(payload TEXT)");
    assert!(open().is_err());
    edit("DROP TABLE extra");
    assert!(open().unwrap().status(&order).unwrap().unwrap().claimed);
    edit("UPDATE delivery SET body=replace(body,'may_have_run','reserved')");
    assert!(open().is_err());
    edit("DELETE FROM delivery");
    assert!(open().is_err());
}

#[test]
fn delivery_survives_process_loss_at_both_durable_boundaries() {
    // Run only this test in the child. Exit without Rust destructors or a
    // clean connection close, leaving committed frames for recovery via WAL.
    const CHILD: &str = "MESH_OUTBOX_TEST_CHILD";
    if let Ok(raw) = std::env::var(CHILD) {
        let (order, completed): (Order, bool) = serde_json::from_str(&raw).unwrap();
        let path = std::env::current_dir().unwrap().join("outbox.sqlite");
        let mut db = Outbox::open(&path, &order.history, &pin()).unwrap();
        db.claim(&order, &host(), || true).unwrap();
        if completed {
            db.complete(&order, &host(), &turn(), list().run()).unwrap();
        }
        std::process::exit(73);
    }
    for completed in [false, true] {
        let (_temp, path) = db_path();
        let order = order();
        let mut db = fresh(&path, &order);
        db.reserve(&order, &host()).unwrap();
        let message = db.status(&order).unwrap().unwrap().message;
        drop(db);
        let child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "delivery::tests::delivery_survives_process_loss_at_both_durable_boundaries",
            ])
            .current_dir(path.parent().unwrap())
            .env(CHILD, serde_json::to_string(&(&order, completed)).unwrap())
            .output()
            .unwrap();
        assert_eq!(child.status.code(), Some(73));
        let mut recovered = Outbox::open(&path, &order.history, &pin()).unwrap();
        assert!(recovered.claim(&order, &host(), || true).is_err());
        assert_eq!(
            recovered.status(&order).unwrap(),
            Some(Status {
                message,
                host: host(),
                claimed: true,
                turn: completed.then(turn),
                result: completed.then(|| list().run()),
            })
        );
    }
}
