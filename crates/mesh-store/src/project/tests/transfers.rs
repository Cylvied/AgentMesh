use super::super::handoff as mesh_store_role;
use super::*;
use mesh_protocol::handoff::{Coverage, Cut, Offer, Side, Step, ROW};
use mesh_store_role::Role;

mod dispatch;
mod recovery;

fn release_id() -> String {
    "ea4eaa46-9c84-43b8-8b17-298a39ab7f73".into()
}
fn owner(n: u8) -> Owner {
    let Change::Designate { owner } = appoint(n) else {
        unreachable!()
    };
    owner
}
fn transfer(step: Step) -> Change {
    Change::Transfer {
        event: Box::new(step),
    }
}

struct Endpoint {
    j: Option<Journal<TestSeal>>,
    path: PathBuf,
    seal: TestSeal,
    _dir: TempDir,
}
impl Endpoint {
    fn new(project: &str, side: Side) -> Self {
        Self::enroll(project, side, false)
    }
    fn enroll(project: &str, side: Side, recovery: bool) -> Self {
        let history = sha256_hex(b"test history");
        let permission = sha256_hex(b"installation");
        let change = if recovery {
            Change::EnrollRecovery {
                binding: binding(1),
                history,
                permission,
                side,
            }
        } else {
            Change::Enroll {
                binding: binding(1),
                history,
                permission,
                side,
            }
        };
        Self::enroll_with(project, change)
    }
    fn enroll_with(project: &str, change: Change) -> Self {
        let (dir, path, seal) = test_dir();
        let mut journal = Journal::open(&path, seal.clone()).unwrap();
        journal
            .commit(
                Record {
                    operation: id(),
                    expected: Version {
                        project: project.to_owned(),
                        revision: 0,
                        term: 0,
                        permissions: 0,
                    },
                    change,
                },
                || true,
            )
            .unwrap();
        Self {
            j: Some(journal),
            path,
            seal,
            _dir: dir,
        }
    }
    fn reopen(&mut self) {
        self.j = None;
        self.j = Some(Journal::open(&self.path, self.seal.clone()).unwrap());
    }
    fn state(&self) -> &State {
        self.j.as_ref().unwrap().find(&binding(1)).unwrap().unwrap()
    }
    fn role(&self) -> &Role {
        &self.state().control.as_ref().unwrap().role
    }
    fn act(&mut self, c: Change) -> Result<Receipt> {
        apply(self.j.as_mut().unwrap(), 1, c)
    }
    fn step(&mut self, e: Step) -> Result<Receipt> {
        self.act(transfer(e))
    }
    fn no_write(&mut self) {
        assert!(!self.state().manages());
        for change in [
            Change::Resume,
            appoint(55),
            submit(),
            Change::Seen { notice: 1 },
        ] {
            assert_eq!(self.act(change), Err(Error::Denied));
        }
    }
    fn reserve(&mut self, sender: &Self, n: u8) -> Cut {
        let leader = sender.state().leader().unwrap();
        let candidate = owner(n);
        let offer = Offer::new(id(), &leader, &candidate);
        self.step(Step::Reserve {
            owner: candidate,
            offer: offer.clone(),
            leader: leader.clone(),
        })
        .unwrap();
        let c = sender.state().control.as_ref().unwrap();
        Cut {
            history: c.history.clone(),
            previous: c.tip.clone(),
            from: c.side,
            round: c.round + 1,
            transfer: id(),
            release_digest: Cut::commitment(&release_id()),
            coverage: Coverage::ManagementPauseReviewsOnly,
            leader,
            offer,
        }
    }
    fn stage(&mut self, sender: &Self, cut: &Cut) {
        self.step(Step::Stage {
            cut: Box::new(cut.clone()),
        })
        .unwrap();
        let items: Vec<_> = sender.state().items().collect();
        for (i, part) in items.chunks(ROW).enumerate() {
            self.step(Step::Append {
                tag: cut.tag(),
                offset: i * ROW,
                items: part.to_vec(),
            })
            .unwrap();
        }
        self.step(Step::Ready { tag: cut.tag() }).unwrap();
    }
    fn freeze(&mut self, cut: &Cut) {
        self.step(Step::Freeze {
            release_id: release_id(),
            cut: Box::new(cut.clone()),
        })
        .unwrap();
    }
}
fn endpoints() -> (Endpoint, Endpoint) {
    let project = id();
    let mut a = Endpoint::new(&project, Side::Origin);
    let b = Endpoint::new(&project, Side::Partner);
    a.act(appoint(1)).unwrap();
    for i in 1..=25 {
        a.act(Change::Submit {
            commit: format!("{i:064x}"),
        })
        .unwrap();
    }
    a.act(Change::Seen { notice: 1 }).unwrap();
    a.act(Change::Pause).unwrap();
    (a, b)
}

#[test]
fn two_way_paused_snapshot_is_invisible_until_activation_and_does_not_duplicate() {
    let (mut a, mut b) = endpoints();
    for n in 2..=5 {
        b.no_write();
        let cut = b.reserve(&a, n);
        b.no_write();
        let tag = cut.tag();
        a.freeze(&cut);
        a.no_write();
        let before = b.state().reviews.clone();
        b.stage(&a, &cut);
        assert_eq!(b.state().reviews, before);
        a.reopen();
        b.reopen();
        a.no_write();
        b.no_write();
        assert_eq!(b.step(Step::Withdraw {}), Err(Error::Denied));
        assert!(a.state().control.as_ref().unwrap().released_id().is_none());
        assert_eq!(
            b.step(Step::Activate {
                release_id: id(),
                tag: tag.clone(),
                vacant: false
            }),
            Err(Error::Denied)
        );
        a.step(Step::Release { tag: tag.clone() }).unwrap();
        assert!(a.state().control.as_ref().unwrap().released_id().is_some());
        a.reopen();
        assert!(a.state().owner.is_none());
        a.no_write();
        assert_eq!(a.step(Step::Abort { tag: tag.clone() }), Err(Error::Denied));
        let activation = Step::Activate {
            release_id: release_id(),
            tag: tag.clone(),
            vacant: false,
        };
        b.step(activation.clone()).unwrap();
        b.reopen();
        assert_eq!(b.step(activation), Err(Error::Denied));
        assert!(b.state().manages() && b.state().paused);
        assert_eq!(b.state().owner, Some(owner(n)));
        assert_eq!(b.state().version.term, n as u64);
        assert_eq!(
            b.state().items().collect::<Vec<_>>(),
            a.state().items().collect::<Vec<_>>()
        );
        assert_eq!(b.state().reviews.len(), 25);
        assert!(b.state().reviews[0].seen);
        assert!(b.state().visible.is_empty());
        a.no_write();
        a.step(Step::Confirm { tag }).unwrap();
        assert!(matches!(a.role(), Role::Follower));
        std::mem::swap(&mut a, &mut b);
    }
}

#[test]
fn new_restriction_or_cancellation_voids_the_whole_cut_even_after_restart() {
    for action in ["abort", "pause", "revoke", "stale"] {
        let (mut a, mut b) = endpoints();
        a.act(Change::Resume).unwrap();
        let old = a.state().version.clone();
        let cut = b.reserve(&a, 2);
        a.freeze(&cut);
        b.stage(&a, &cut);
        match action {
            "pause" => a.act(Change::Pause).unwrap(),
            "revoke" => a.act(Change::Revoke).unwrap(),
            "stale" => a.j.as_mut().unwrap().fence_stale_stop(id(), &old).unwrap(),
            _ => a.step(Step::Abort { tag: cut.tag() }).unwrap(),
        };
        a.reopen();
        assert!(a.state().manages());
        assert_eq!(a.step(Step::Release { tag: cut.tag() }), Err(Error::Denied));
        let mut reused = cut.clone();
        reused.transfer = id();
        reused.round += 1;
        assert_eq!(
            a.step(Step::Freeze {
                release_id: release_id(),
                cut: Box::new(reused)
            }),
            Err(Error::Denied)
        );
        b.step(Step::Discard {
            nonce: cut.offer.nonce.clone(),
        })
        .unwrap();
        b.reopen();
        assert_eq!(
            b.step(Step::Activate {
                release_id: release_id(),
                tag: cut.tag(),
                vacant: false
            }),
            Err(Error::Denied)
        );
        b.no_write();
        if action == "revoke" {
            assert!(a.state().owner.is_none())
        }
        if matches!(action, "pause" | "stale") {
            assert!(a.state().paused)
        }
    }
}

#[test]
fn partial_duplicate_corrupt_or_misbound_input_can_never_be_ready() {
    let (mut a, mut b) = endpoints();
    let cut = b.reserve(&a, 2);
    for field in 0..8 {
        let mut other = cut.clone();
        match field {
            0 => other.history = sha256_hex(b"other history"),
            1 => other.previous = sha256_hex(b"other tip"),
            2 => other.from = Side::Partner,
            3 => other.round = 0,
            4 => other.leader.paused = false,
            5 => other.leader.permissions += 1,
            6 => other.offer.instance = sha256_hex(b"replacement"),
            _ => other.leader.view = sha256_hex(b"other image"),
        }
        assert_eq!(
            b.step(Step::Stage {
                cut: Box::new(other)
            }),
            Err(Error::Denied)
        );
    }
    a.freeze(&cut);
    b.step(Step::Stage {
        cut: Box::new(cut.clone()),
    })
    .unwrap();
    let mut items: Vec<_> = a.state().items().collect();
    items[0].seen = false;
    for (idx, part) in items.chunks(ROW).enumerate() {
        let op = Step::Append {
            tag: cut.tag(),
            offset: idx * ROW,
            items: part.to_vec(),
        };
        assert_eq!(b.step(Step::Ready { tag: cut.tag() }), Err(Error::Denied));
        b.step(op.clone()).unwrap();
        assert_eq!(b.step(op), Err(Error::Denied));
        b.reopen();
    }
    assert_eq!(b.step(Step::Ready { tag: cut.tag() }), Err(Error::Denied));
    assert_eq!(
        b.step(Step::Activate {
            release_id: release_id(),
            tag: cut.tag(),
            vacant: true
        }),
        Err(Error::Denied)
    );
    a.no_write();
    b.no_write();
}

#[test]
fn interrupted_release_and_activation_resolve_from_the_original_wal_rows() {
    for fault in [1, 2] {
        let (mut a, mut b) = endpoints();
        let cut = b.reserve(&a, 2);
        a.freeze(&cut);
        b.stage(&a, &cut);
        let manual = a.state().operator_receipt().clone();
        let release = Step::Release { tag: cut.tag() };
        a.seal.stop.set(fault);
        assert_eq!(a.step(release.clone()), Err(Error::Uncertain));
        assert!(a.j.as_ref().unwrap().check().is_err());
        a.reopen();
        assert_eq!(a.state().operator_receipt(), &manual);
        assert_eq!(manual.action, "freeze");
        if fault == 1 {
            assert!(matches!(a.role(), Role::Frozen(_)));
            a.step(Step::Abort { tag: cut.tag() }).unwrap();
            assert_eq!(a.step(release), Err(Error::Denied));
            b.no_write();
        } else {
            assert!(matches!(a.role(), Role::Released(_)));
            a.no_write();
            b.seal.stop.set(2);
            assert_eq!(
                b.step(Step::Activate {
                    release_id: release_id(),
                    tag: cut.tag(),
                    vacant: true
                }),
                Err(Error::Uncertain)
            );
            b.reopen();
            assert_eq!(b.state().operator_receipt().action, "reserve");
            assert!(b.state().manages() && b.state().owner.is_none() && b.state().paused);
            assert_eq!(b.state().reviews.len(), 25);
            b.act(Change::Resume).unwrap();
            assert_eq!(b.act(appoint(2)), Err(Error::Denied));
            b.act(appoint(3)).unwrap();
            a.no_write();
        }
    }
}
