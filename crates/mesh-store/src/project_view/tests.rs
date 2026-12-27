use super::*;
use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

#[derive(Clone, Default)]
struct Memory {
    bytes: Rc<RefCell<Option<Vec<u8>>>>,
    fail: Rc<Cell<bool>>,
    fail_load_in: Rc<Cell<u8>>,
    fenced: Rc<Cell<Option<(u64, Stop)>>>,
    fail_fence: Rc<Cell<bool>>,
}
impl Seal for Memory {
    fn load(&self) -> Result<Option<Vec<u8>>> {
        let n = self.fail_load_in.get();
        if n > 0 {
            self.fail_load_in.set(n - 1);
        }
        if n == 1 {
            return Err(Error::Uncertain);
        }
        Ok(self.bytes.borrow().clone())
    }
    fn save(&self, bytes: &[u8]) -> Result<()> {
        if self.fail.get() {
            return Err(Error::Uncertain);
        }
        self.bytes.replace(Some(bytes.to_vec()));
        Ok(())
    }
}
impl ViewSeal for Memory {
    fn fence(&self) -> Result<Option<(u64, Stop)>> {
        Ok(self.fenced.get())
    }
    fn restrict(&self, epoch: u64, reason: Stop) -> Result<()> {
        if self.fail_fence.get() {
            return Err(Error::Uncertain);
        }
        if self
            .fenced
            .get()
            .is_none_or(|(old, why)| old < epoch || (old == epoch && why != Stop::Conflict))
        {
            self.fenced.set(Some((epoch, reason)));
        }
        Ok(())
    }
}
fn grant() -> Grant {
    Grant {
        version: VERSION,
        scope: SCOPE.into(),
        project: mesh_protocol::project::id(),
        history: "c".repeat(64),
        source: "alpha".into(),
        reader: "beta".into(),
        epoch: 1,
    }
}
fn pin() -> String {
    "7".repeat(64)
}
fn pending(n: usize) -> Fact {
    Fact::Pending {
        commit: format!("{n:064x}"),
    }
}
fn assigned() -> Fact {
    Fact::Assigned {
        short: "abcd1234".into(),
    }
}
fn answer(writer: &mut Publisher<Memory>, facts: &[Fact], reader: &Replica<Memory>) -> Reply {
    let pull = reader.pull().unwrap();
    let frame = writer.answer(&pull, facts, false).unwrap();
    let reply = Reply {
        grant: pull.grant,
        frame,
    };
    let wire = serde_json::to_vec(&reply).unwrap();
    assert!(fits(&wire));
    serde_json::from_slice(&wire).unwrap()
}
fn setup(facts: &[Fact]) -> (Publisher<Memory>, Replica<Memory>) {
    let g = grant();
    let writer = Publisher::open(Memory::default(), &g, &pin(), facts).unwrap();
    let reader = Replica::open(Memory::default(), &g, &pin()).unwrap();
    (writer, reader)
}
#[test]
fn exact_300_kib_segment_resume_both_processes_advance_through_a_frozen_cut() {
    let mut facts = vec![assigned()];
    let base = snapshot(&facts).unwrap().len();
    let first = snapshot(&[assigned(), pending(1)]).unwrap().len();
    let width = first - base + 1;
    let length = 300 * 1024;
    let n = (length + 1 - base).div_ceil(width);
    facts.extend((1..=n).map(pending));
    let trim = base + n * width - 1 - length;
    // "true" occupies one less byte than "false".
    facts.extend((1..=trim).map(|i| Fact::Seen { number: i as u64 }));
    let a = Memory::default();
    let b = Memory::default();
    let g = grant();
    let mut writer = Publisher::open(a.clone(), &g, &pin(), &facts).unwrap();
    let mut reader = Replica::open(b.clone(), &g, &pin()).unwrap();
    assert_eq!(writer.snapshot.len(), length);
    let first = answer(&mut writer, &facts, &reader);
    assert_eq!(reader.accept(first.clone(), 10), Ok(Outcome::Advance));
    assert_eq!(reader.accept(first.clone(), 10), Ok(Outcome::Duplicate));
    let mut skipped = reader.pull().unwrap();
    skipped.resume.as_mut().unwrap().next = 2;
    let third = writer.answer(&skipped, &facts, false).unwrap();
    assert_eq!(
        reader.accept(
            Reply {
                grant: g.clone(),
                frame: third
            },
            11
        ),
        Ok(Outcome::Gap)
    );
    assert!(reader.page().unwrap().is_none());
    assert_eq!(reader.pull().unwrap().resume.unwrap().next, 1);
    drop(writer);
    drop(reader);
    facts.extend([Fact::Pause { paused: true }, Fact::Vacant {}]);
    let mut writer = Publisher::open(a.clone(), &g, &pin(), &facts).unwrap();
    let mut reader = Replica::open(b.clone(), &g, &pin()).unwrap();
    assert_eq!(writer.positions(), Some((3, 0)));
    for index in 1..4 {
        assert!(reader.page().unwrap().is_none());
        let part = answer(&mut writer, &facts, &reader);
        assert!(
            matches!(&part.frame,Frame::Snapshot{segment:s} if s.index==index && s.manifest.bytes==length)
        );
        assert_eq!(reader.accept(part, 13), Ok(Outcome::Advance));
    }
    let page = reader.page().unwrap().unwrap();
    assert_eq!(page.saved.seq, 1);
    assert_eq!(page.image.reviews.len(), n);
    assert_eq!(page.image.reviews.iter().filter(|r| r.seen).count(), trim);
    assert!(!page.image.paused);
    assert_eq!(writer.positions(), Some((3, 0)));
    assert_eq!(reader.accept(first, 14), Ok(Outcome::Duplicate));
    drop(reader);
    let mut reader = Replica::open(b, &g, &pin()).unwrap();
    let delta = answer(&mut writer, &facts, &reader);
    assert_eq!(writer.positions(), Some((3, 1)));
    assert_eq!(reader.accept(delta, 15), Ok(Outcome::Advance));
    let page = reader.page().unwrap().unwrap();
    assert!(page.image.paused && page.image.primary.is_none());
    assert!(page.checked.is_none());
    let current = answer(&mut writer, &facts, &reader);
    assert_eq!(
        reader.accept(current, 16),
        Ok(Outcome::Current { live: false })
    );
    drop(writer);
    let writer = Publisher::open(a, &g, &pin(), &facts).unwrap();
    assert_eq!(writer.positions(), Some((3, 3)));
    assert_eq!(reader.page().unwrap().unwrap().checked_ms, Some(16));
}
#[test]
fn lost_ack_gaps_out_of_order_overlap_and_same_number_conflict() {
    let mut facts = vec![assigned()];
    let (mut writer, mut reader) = setup(&facts);
    let snap = answer(&mut writer, &facts, &reader);
    reader.accept(snap, 0).unwrap();
    let prior = reader.pull().unwrap();
    facts.extend([pending(1), pending(2), Fact::Seen { number: 1 }]);
    let delta = answer(&mut writer, &facts, &reader);
    let Frame::Delta { items } = delta.frame.clone() else {
        panic!()
    };
    for missing in [
        vec![items[1].clone()],
        vec![items[0].clone(), items[2].clone()],
    ] {
        let broken = Reply {
            grant: prior.grant.clone(),
            frame: Frame::Delta { items: missing },
        };
        assert_eq!(reader.accept(broken, 1), Ok(Outcome::Gap));
        assert_eq!(reader.pull().unwrap(), prior);
        assert!(reader.page().unwrap().unwrap().image.reviews.is_empty());
    }
    assert_eq!(reader.accept(delta.clone(), 2), Ok(Outcome::Advance));
    assert_eq!(reader.accept(delta.clone(), 2), Ok(Outcome::Duplicate));
    assert_eq!(writer.positions(), Some((4, 1)));
    let _lost = answer(&mut writer, &facts, &reader);
    assert_eq!(writer.positions(), Some((4, 4)));
    assert_eq!(writer.answer(&prior, &facts, false).unwrap(), delta.frame);
    assert_eq!(writer.positions(), Some((4, 4)));
    assert_eq!(
        reader.accept(answer(&mut writer, &facts, &reader), 3),
        Ok(Outcome::Current { live: false })
    );
    let page = reader.page().unwrap().unwrap();
    assert_eq!(page.image.reviews.len(), 2);
    assert!(page.image.reviews[0].seen);
    let mut changed = items[0].clone();
    changed.change = pending(3);
    changed.at = prior.saved.unwrap().next(&changed.change).unwrap();
    let clash = Reply {
        grant: prior.grant,
        frame: Frame::Delta {
            items: vec![changed],
        },
    };
    assert_eq!(reader.accept(clash, 4), Ok(Outcome::Conflict));
    assert!(reader.pull().is_err() && reader.page().is_err());
}

#[test]
fn failed_flush_cannot_advertise_cursor_or_advance_confirmation() {
    let g = grant();
    let a = Memory::default();
    let b = Memory::default();
    let mut writer = Publisher::open(a.clone(), &g, &pin(), &[]).unwrap();
    let mut reader = Replica::open(b.clone(), &g, &pin()).unwrap();
    let snap = answer(&mut writer, &[], &reader);
    b.fail.set(true);
    assert_eq!(reader.accept(snap, 100), Err(Error::Uncertain));
    assert!(reader.pull().is_err());
    assert!(reader.page().is_err());
    drop(reader);
    b.fail.set(false);
    let mut reader = Replica::open(b, &g, &pin()).unwrap();
    assert!(reader.pull().unwrap().saved.is_none());
    let snap = answer(&mut writer, &[], &reader);
    reader.accept(snap, 101).unwrap();
    let saved = reader.pull().unwrap();
    a.fail.set(true);
    assert_eq!(writer.answer(&saved, &[], false), Err(Error::Uncertain));
    assert!(writer.answer(&saved, &[], false).is_err());
    drop(writer);
    a.fail.set(false);
    let mut writer = Publisher::open(a, &g, &pin(), &[]).unwrap();
    assert_eq!(writer.positions(), Some((1, 0)));
    assert!(matches!(
        writer.answer(&saved, &[], false),
        Ok(Frame::Current { .. })
    ));
}
#[test]
fn local_or_remote_revocation_stops_partial_or_complete_data_until_a_new_epoch() {
    for partial in [true, false] {
        let mut g = grant();
        let b = Memory::default();
        let mut facts = vec![assigned()];
        if partial {
            facts.extend((1..1100).map(pending));
        }
        let mut writer = Publisher::open(Memory::default(), &g, &pin(), &facts).unwrap();
        let mut reader = Replica::open(b.clone(), &g, &pin()).unwrap();
        let snap = answer(&mut writer, &facts, &reader);
        reader.accept(snap.clone(), 1).unwrap();
        assert_eq!(reader.page().unwrap().is_none(), partial);
        writer.close(Stop::Revoked).unwrap();
        let closed = answer(&mut writer, &facts, &reader);
        assert_eq!(reader.accept(closed, 2), Ok(Outcome::Closed));
        assert!(reader.accept(snap.clone(), 3).is_err());
        drop(reader);
        let expired = Replica::cached(b.clone(), &g, &pin()).unwrap();
        assert!(expired.page().is_err() && expired.pull().is_err());
        g.epoch += 1;
        let mut fresh = Replica::open(b.clone(), &g, &pin()).unwrap();
        let start = fresh.pull().unwrap();
        assert!(start.saved.is_none() && start.resume.is_none());
        assert_eq!(fresh.accept(snap, 5), Ok(Outcome::Conflict));
        drop(fresh);
        let old = Replica::open(
            b,
            &Grant {
                epoch: 1,
                ..g.clone()
            },
            &pin(),
        );
        assert!(old.is_err());
    }
}

#[test]
fn bad_part_recomputed_leaf_and_replaced_checkpoint_all_stay_invisible() {
    for altered in 0..4 {
        let (mut writer, mut reader) = setup(&[]);
        let mut snap = answer(&mut writer, &[], &reader);
        let Frame::Snapshot { segment } = &mut snap.frame else {
            panic!()
        };
        match altered {
            0 => segment.tag = "f".repeat(64),
            1 => segment.manifest.parts = usize::MAX,
            2 => {
                let body = segment.body.replace("null", "true");
                *segment = Segment::build(&segment.manifest, 0, &body).unwrap();
            }
            _ => snap.grant.project = mesh_protocol::project::id(),
        }
        assert_eq!(reader.accept(snap, 0), Ok(Outcome::Conflict));
        assert!(reader.page().is_err());
    }
    let (mut writer, mut reader) = setup(&[]);
    reader.accept(answer(&mut writer, &[], &reader), 1).unwrap();
    let b = reader.file.seal.clone();
    b.bytes.replace(Some(b"{}".to_vec()));
    assert!(reader.page().is_err() && reader.pull().is_err());
    assert!(Replica::open(b, writer.grant(), &pin()).is_err());
}

#[test]
fn source_never_acks_unknown_or_replayed_checkpoint_of_another_scope() {
    let g = grant();
    let a = Memory::default();
    let mut writer = Publisher::open(a.clone(), &g, &pin(), &[]).unwrap();
    let mut request = Pull {
        grant: g.clone(),
        saved: Some(writer.origin().image.at.clone()),
        resume: None,
    };
    assert_eq!(writer.answer(&request, &[], false), Ok(Frame::Conflict {}));
    for i in 0..4 {
        let mut wrong = g.clone();
        match i {
            0 => wrong.project = mesh_protocol::project::id(),
            1 => wrong.history = "1".repeat(64),
            2 => wrong.reader = "third".into(),
            _ => wrong.epoch += 1,
        }
        request.grant = wrong;
        assert_eq!(writer.answer(&request, &[], false), Ok(Frame::Closed {}));
        assert_eq!(writer.positions(), Some((1, 0)));
    }
    request.grant = g.clone();
    request.saved = None;
    let facts = [assigned(), pending(22)];
    writer.answer(&request, &facts, false).unwrap();
    request.saved = Some(writer.origin().image.at.clone());
    writer.answer(&request, &facts, false).unwrap();
    drop(writer);
    let bad = Publisher::open(a, &g, &pin(), &[assigned(), pending(23)]).unwrap();
    assert_eq!(bad.stopped(), Some(Stop::Conflict));
}
#[test]
fn visible_only_deltas_across_multiple_batches_and_approval_boundary() {
    let base = vec![
        assigned(),
        pending(2),
        Fact::Seen { number: 1 },
        Fact::Vacant {},
    ];
    let (mut writer, mut reader) = setup(&base);
    let snapshot = answer(&mut writer, &base, &reader);
    assert!(!serde_json::to_string(&snapshot)
        .unwrap()
        .contains("abcd1234"));
    reader.accept(snapshot, 1).unwrap();
    assert_eq!(reader.page().unwrap().unwrap().saved.seq, 1);
    let mut changes = base;
    changes.push(assigned());
    changes.extend((3..=2 * BATCH + 8).map(pending));
    let mut batches = 0;
    loop {
        let reply = answer(&mut writer, &changes, &reader);
        if let Frame::Delta { items } = &reply.frame {
            assert!(items.len() <= BATCH);
            batches += 1;
        }
        match reader.accept(reply, 10).unwrap() {
            Outcome::Advance => {}
            Outcome::Current { .. } => break,
            _ => panic!(),
        }
    }
    assert_eq!(batches, 3);
    let page = reader.page().unwrap().unwrap();
    assert_eq!(page.image.reviews.len(), 2 * BATCH + 7);
    assert!(page.image.reviews[0].seen);
    assert!(page.image.reviews[1..].iter().all(|r| !r.seen));
    assert_eq!(page.saved.seq, 2 * BATCH as u64 + 8);
}

#[test]
fn current_observations_do_not_rewrite_the_image_on_every_poll() {
    let (mut writer, mut reader) = setup(&[]);
    let initial = answer(&mut writer, &[], &reader);
    reader.accept(initial, 1).unwrap();
    let first = answer(&mut writer, &[], &reader);
    reader.accept(first, 100).unwrap();
    let stable = reader.file.seal.load().unwrap();
    reader.file.seal.fail.set(true);
    let same = answer(&mut writer, &[], &reader);
    assert_eq!(
        reader.accept(same, 5_100),
        Ok(Outcome::Current { live: false })
    );
    assert_eq!(reader.file.seal.load().unwrap(), stable);
    assert_eq!(reader.page().unwrap().unwrap().checked_ms, Some(5_100));
    reader.file.seal.fail.set(false);
    let delta = answer(&mut writer, &[assigned()], &reader);
    reader.accept(delta, 6_000).unwrap();
    assert_eq!(reader.copy().checked_ms, Some(5_100));
    assert_eq!(reader.copy().checked.as_ref().unwrap().seq, 1);
    assert_eq!(reader.pull().unwrap().saved.unwrap().seq, 2);
}

#[test]
fn review_transient_second_read_never_exposes_a_speculative_position() {
    let (mut writer, mut reader) = setup(&[]);
    let snap = answer(&mut writer, &[], &reader);
    let disk = reader.file.seal.clone();
    disk.fail_load_in.set(2);
    assert_eq!(reader.accept(snap, 1), Err(Error::Uncertain));
    assert!(reader.page().is_err() && reader.pull().is_err());
    assert_eq!(writer.positions(), Some((1, 0)));
    drop(reader);
    let old = Replica::open(disk, writer.grant(), &pin()).unwrap();
    assert!(old.pull().unwrap().saved.is_none() && old.page().unwrap().is_none());
}

#[test]
fn review_failed_revocation_or_conflict_survives_receiver_restart() {
    for reason in [Stop::Revoked, Stop::Conflict] {
        let (mut writer, mut reader) = setup(&[]);
        reader.accept(answer(&mut writer, &[], &reader), 1).unwrap();
        reader.accept(answer(&mut writer, &[], &reader), 2).unwrap();
        let disk = reader.file.seal.clone();
        let frame = if reason == Stop::Revoked {
            Frame::Closed {}
        } else {
            Frame::Conflict {}
        };
        disk.fail.set(true);
        assert!(reader
            .accept(
                Reply {
                    grant: writer.grant().clone(),
                    frame
                },
                3
            )
            .is_err());
        assert!(reader.page().is_err());
        drop(reader);
        disk.fail.set(false);
        let old = Replica::cached(disk.clone(), writer.grant(), &pin()).unwrap();
        assert!(old.page().is_err() && old.pull().is_err());
        assert_eq!(old.stopped(), Some(reason));
        let mut new = writer.grant().clone();
        new.epoch += 1;
        let next = Replica::open(disk, &new, &pin()).unwrap();
        assert!(next.page().unwrap().is_none() && next.pull().unwrap().saved.is_none());
    }
}
#[test]
fn review_source_disputed_even_if_checkpoint_update_fails() {
    let (mut writer, mut reader) = setup(&[]);
    reader.accept(answer(&mut writer, &[], &reader), 1).unwrap();
    reader.accept(answer(&mut writer, &[], &reader), 2).unwrap();
    let mut clash = reader.pull().unwrap();
    clash.saved.as_mut().unwrap().digest = "8".repeat(64);
    let disk = writer.file.seal.clone();
    disk.fail.set(true);
    assert!(writer.answer(&clash, &[], false).is_err());
    drop(writer);
    disk.fail.set(false);
    assert!(disputed(&disk, &clash.grant.project).unwrap());
    let mut restored = Publisher::open(disk, &clash.grant, &pin(), &[]).unwrap();
    assert_eq!(restored.positions(), None);
    assert_eq!(
        restored.answer(&reader.pull().unwrap(), &[], false),
        Ok(Frame::Conflict {})
    );
}

#[test]
fn terminal_result_before_first_read_works_for_staged_and_visible_views() {
    for (partial, why, failure) in [false, true].into_iter().flat_map(|p| {
        [Stop::Revoked, Stop::Conflict]
            .into_iter()
            .flat_map(move |s| (0..4).map(move |f| (p, s, f)))
    }) {
        let mut facts = vec![assigned()];
        if partial {
            facts.extend((1..1100).map(pending));
        }
        let (mut writer, mut reader) = setup(&facts);
        reader
            .accept(answer(&mut writer, &facts, &reader), 1)
            .unwrap();
        assert_eq!(reader.page().unwrap().is_none(), partial);
        let disk = reader.file.seal.clone();
        match failure {
            0 => disk.fail_load_in.set(1),
            1 => disk.fail.set(true),
            2 => disk.fail_fence.set(true),
            _ => disk.fail_load_in.set(2),
        }
        let frame = if why == Stop::Revoked {
            Frame::Closed {}
        } else {
            Frame::Conflict {}
        };
        let grant = writer.grant().clone();
        assert!(reader
            .accept(
                Reply {
                    grant: grant.clone(),
                    frame
                },
                2
            )
            .is_err());
        assert_eq!(reader.stopped(), Some(why));
        assert!(reader.pull().is_err() && reader.page().is_err());
        drop(reader);
        disk.fail.set(false);
        disk.fail_fence.set(false);
        for reopened in [
            Replica::open(disk.clone(), &grant, &pin()),
            Replica::cached(disk.clone(), &grant, &pin()),
        ] {
            let old = reopened.unwrap();
            assert_eq!(old.stopped(), Some(why));
            assert!(old.pull().is_err() && old.page().is_err());
        }
    }
}

#[test]
fn failed_readback_never_exposes_unverified_batches_progress_or_ack() {
    for failure in [2, 3] {
        for phase in 0..4 {
            let mut facts = vec![assigned()];
            if phase == 0 {
                facts.extend((1..1100).map(pending));
            }
            let (mut writer, mut reader) = setup(&facts);
            if phase > 1 {
                reader
                    .accept(answer(&mut writer, &facts, &reader), 1)
                    .unwrap();
            }
            if phase == 3 {
                facts.push(pending(12));
            }
            let before = reader.pull().unwrap();
            let reply = answer(&mut writer, &facts, &reader);
            let disk = reader.file.seal.clone();
            disk.fail_load_in.set(failure);
            assert!(reader.accept(reply, 2).is_err());
            assert!(reader.page().is_err() && reader.pull().is_err());
            drop(reader);
            let reopened = Replica::open(disk, writer.grant(), &pin()).unwrap();
            if failure == 2 {
                assert_eq!(reopened.pull().unwrap(), before);
                assert!(reopened.page().unwrap().is_none_or(|p| p.checked.is_none()));
            } else {
                match phase {
                    0 => assert_eq!(reopened.pull().unwrap().resume.unwrap().next, 1),
                    1 => assert_eq!(reopened.page().unwrap().unwrap().saved.seq, 1),
                    2 => assert_eq!(reopened.page().unwrap().unwrap().checked_ms, Some(2)),
                    _ => assert_eq!(reopened.page().unwrap().unwrap().image.reviews.len(), 1),
                }
            }
        }
        let (mut writer, mut reader) = setup(&[]);
        reader.accept(answer(&mut writer, &[], &reader), 1).unwrap();
        let disk = writer.file.seal.clone();
        disk.fail_load_in.set(failure);
        assert!(writer.answer(&reader.pull().unwrap(), &[], false).is_err());
        assert!(writer.positions().is_none());
        let restored = Publisher::open(disk, writer.grant(), &pin(), &[]).unwrap();
        assert_eq!(restored.positions(), Some((1, u64::from(failure == 3))));
    }
}

#[test]
fn first_report_of_an_offered_position_differs_from_a_future_or_foreign_position() {
    for first in [true, false] {
        let mut facts = vec![assigned()];
        let (mut writer, mut reader) = setup(&facts);
        reader
            .accept(answer(&mut writer, &facts, &reader), 1)
            .unwrap();
        if !first {
            facts.push(pending(2));
            reader
                .accept(answer(&mut writer, &facts, &reader), 2)
                .unwrap();
        }
        let mut wrong = reader.pull().unwrap();
        wrong.saved.as_mut().unwrap().digest = "2".repeat(64);
        let mut unknown = wrong.clone();
        unknown.saved.as_mut().unwrap().seq += 1;
        assert_eq!(
            writer.answer(&unknown, &facts, false),
            Ok(Frame::Conflict {})
        );
        unknown = wrong.clone();
        unknown.grant.project = mesh_protocol::project::id();
        assert_eq!(writer.answer(&unknown, &facts, false), Ok(Frame::Closed {}));
        assert!(writer.stopped().is_none());
        let disk = writer.file.seal.clone();
        disk.fail_load_in.set(1);
        assert!(writer.answer(&wrong, &facts, false).is_err());
        assert_eq!(writer.stopped(), Some(Stop::Conflict));
        let mut restored = Publisher::open(disk, writer.grant(), &pin(), &facts).unwrap();
        assert_eq!(
            restored.answer(&reader.pull().unwrap(), &facts, false),
            Ok(Frame::Conflict {})
        );
    }
}

#[test]
fn running_reader_only_repairs_the_stop_after_both_writes_failed() {
    for why in [Stop::Conflict, Stop::Revoked] {
        let (mut writer, mut reader) = setup(&[]);
        reader.accept(answer(&mut writer, &[], &reader), 1).unwrap();
        let disk = reader.file.seal.clone();
        disk.fail.set(true);
        disk.fail_fence.set(true);
        let stale = disk.load().unwrap();
        for _ in 0..3 {
            assert!(reader.close(why).is_err());
            assert_eq!(reader.stopped(), Some(why));
            assert!(reader.page().is_err() && reader.pull().is_err());
            assert_eq!(disk.load().unwrap(), stale);
        }
        disk.fail.set(false);
        disk.fail_fence.set(false);
        reader.close(why).unwrap();
        assert!(reader.page().is_err() && reader.pull().is_err());
        assert_eq!(disk.load().unwrap(), stale);
        drop(reader);
        let old = Replica::cached(disk, writer.grant(), &pin()).unwrap();
        assert_eq!(old.stopped(), Some(why));
        assert!(old.page().is_err() && old.pull().is_err());
    }
}
