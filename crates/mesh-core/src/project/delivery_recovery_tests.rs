//! Interrupt the real project checkpoint, not the vendor simulation. These
//! faults model independent durability boundaries without a production host.
use super::*;

#[test]
fn completed_delivery_repairs_a_lost_project_return_exactly_once() {
    let (r, mut a, mut b, p) = ready_model(Reply::Good);
    let reply = launch_frame(&mut a, &mut b);
    b.exchange(Some(reply), || true).unwrap();
    let claimed = b.state().unwrap().version.clone();
    let pending = receipt(&b).clone();
    assert!(pending.claimed && pending.result.is_none());
    // The journal can no longer write but the other database remains on disk.
    let pin = r.b.root.join("pin");
    let copy = std::fs::read(&pin).unwrap();
    std::fs::remove_file(&pin).unwrap();
    let start = Instant::now();
    loop {
        if let Err(e) = b.refresh_delivery() {
            assert_eq!(e, Error::Invalid);
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(3));
        std::thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(phase(&b), Some(Phase::Claimed));
    assert_eq!(phase(&a), Some(Phase::Permitted));
    p.check(1, 1);
    let evidence = receipt(&b).clone();
    assert!(evidence.turn.is_some() && evidence.result.is_some());
    assert_eq!(evidence.message, pending.message);
    drop(b);
    write_private_atomic(&pin, &copy).unwrap();
    let mut b = open(&r.b).unwrap();
    assert_eq!(phase(&b), Some(Phase::Returned));
    assert_eq!(b.state().unwrap().version.revision, claimed.revision + 1);
    assert_eq!(receipt(&b), &evidence);
    assert_eq!(b.dispatch.runs, 0);
    for _ in 0..4 {
        b.reconcile_delivery().unwrap();
    }
    assert_eq!(b.state().unwrap().version.revision, claimed.revision + 1);
    sync(&mut a, &mut b, 5);
    let revisions = (
        a.state().unwrap().version.clone(),
        b.state().unwrap().version.clone(),
    );
    for t in [&a, &b] {
        let report = t.dispatch_status().unwrap();
        assert_eq!(report["pending"], 1);
        assert_eq!(report["result"], json!(evidence.result));
        assert_eq!(t.state().unwrap().reviews.len(), 0);
    }
    drop(a);
    drop(b);
    let (mut a, mut b) = r.start();
    sync(&mut a, &mut b, 4);
    assert_eq!(
        (&a.state().unwrap().version, &b.state().unwrap().version),
        (&revisions.0, &revisions.1)
    );
    assert_eq!(receipt(&b), &evidence);
    p.check(1, 1);
}

#[test]
fn missing_or_replaced_outbox_never_creates_a_clean_slate() {
    let (r, a, b, p) = ready_model(Reply::Good);
    let db = r.b.data.join("project-delivery.sqlite");
    let held = r.b.data.join("saved.sqlite");
    drop(b);
    std::fs::rename(&db, &held).unwrap();
    assert!(open(&r.b).is_err());
    assert!(!db.exists());
    // Even an identical private copy is a different authorization object.
    write_private_atomic(&db, &std::fs::read(&held).unwrap()).unwrap();
    assert!(open(&r.b).is_err());
    std::fs::remove_file(&db).unwrap();
    std::fs::rename(&held, &db).unwrap();
    let mut b = open(&r.b).unwrap();
    assert_eq!(phase(&b), Some(Phase::Accepted));
    no_launch(&mut b);
    assert_eq!(phase(&a), Some(Phase::Accepted));
    p.check(1, 0);
}

#[test]
fn revoking_permission_during_account_recheck_prevents_the_only_write() {
    let (r, mut a, mut b, p) = ready_model(Reply::Good);
    p.delay.store(true, Ordering::SeqCst);
    let go = launch_frame(&mut a, &mut b);
    b.exchange(Some(go), || true).unwrap();
    poll(&mut b, |_| p.entered.load(Ordering::SeqCst));
    assert!(receipt(&b).claimed);
    let changed = r.b.data.join(FILE);
    std::fs::remove_file(&changed).unwrap();
    p.delay.store(false, Ordering::SeqCst);
    finish(&mut b);
    p.check(1, 0);
    assert!(b.dispatch_status().unwrap()["uncertain"].as_bool().unwrap());
    assert!(receipt(&b).result.is_none());
    assert!(b.policy.gate().is_none());
    drop(b);
    assert!(open(&r.b).is_err());
    assert_eq!(phase(&a), Some(Phase::Permitted));
}
