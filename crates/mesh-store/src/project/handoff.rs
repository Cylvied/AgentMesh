//! A reservation has no management capability. Only a matching, completely
//! staged cut can consume it, and only after the other station has released.
//! This projection runs identically during live commits and full WAL replay.
use super::*;
use mesh_protocol::{
    dispatch::{Input, Ledger},
    handoff::{Coverage, Cut, Leader, Offer, Side, Step, MAX_REVIEWS, ROW},
    project_view::{Image, Review as Item},
    recovery::Stop,
};

pub(super) mod dispatch;
pub(super) mod recovery;
pub use recovery::Restoration;

#[derive(Clone, Debug)]
pub struct Incoming {
    pub owner: Owner,
    pub cut: Box<Cut>,
    pub items: Vec<Item>,
    pub ready: bool,
}

#[derive(Clone, Debug)]
pub enum Role {
    Managing,
    Follower,
    Reserved { owner: Owner, offer: Offer },
    Frozen(Box<Cut>),
    Receiving(Box<Incoming>),
    Released(Box<Cut>),
    Stopped(Box<Stop>),
    Recovering(Box<Restoration>),
    Restored(Box<Stop>),
}
impl Role {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Managing => "managing",
            Self::Follower => "follower",
            Self::Reserved { .. } => "reserved",
            Self::Frozen(_) => "frozen",
            Self::Receiving(r) if r.ready => "ready",
            Self::Receiving(_) => "staging",
            Self::Released(_) => "released",
            Self::Stopped(_) => "stopped",
            Self::Recovering(_) => "recovering",
            Self::Restored(_) => "restored",
        }
    }
    pub fn reservation(&self) -> Option<(&Owner, &Offer)> {
        match self {
            Self::Reserved { owner, offer } => Some((owner, offer)),
            Self::Receiving(r) => Some((&r.owner, &r.cut.offer)),
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Control {
    pub history: String,
    pub permission: String,
    pub side: Side,
    pub role: Role,
    pub round: u64,
    pub tip: String,
    // Enabled only by a fresh EnrollRecovery, never inferred from peer traffic.
    pub recovery: bool,
    // A fresh, explicit dispatch enrollment binds the checklist for the entire project.
    pub dispatch: Option<Ledger>,
    // V3 has one immutable order. Remember an unclaimed permission locally,
    // without changing the worker's Accepted report or storing a live echo.
    pub permit_seen: bool,
    // Local V4 acceptance and binding. Neither the host fingerprint nor
    // the delivery message ID belongs on the wire or in the status socket.
    pub engaged: bool,
    pub delivery: Option<String>,
    pub recovery_head: Option<String>,
    pub witnessed: Option<Leader>,
    pub checkpoint: Option<Leader>,
    pub cancelled: Option<String>,
    // A stop that lost the local race to a release cannot update the remote
    // owner. Keep the gap explicit; never infer that it is safe to close.
    pub pending_stop: bool,
    // A confirmed restriction belongs to the project, not the live transport.
    pub peer_restricted: bool,
    pub last_user: Option<Receipt>,
    release_id: Option<String>,
    used_offers: BTreeSet<String>,
    transfers: BTreeSet<String>,
}

impl State {
    pub fn operator_receipt(&self) -> &Receipt {
        self.control
            .as_ref()
            .and_then(|c| c.last_user.as_ref())
            .unwrap_or(&self.last)
    }
    pub fn manages(&self) -> bool {
        self.control
            .as_ref()
            .is_none_or(|c| !c.peer_restricted && matches!(c.role, Role::Managing))
    }
    // The recovery grant permits replacement of a missing local owner while
    // the project stays paused. Reconciliation and liveness belong to the actor.
    pub(super) fn can_designate(&self) -> bool {
        self.owner.is_none()
            && self.manages()
            && match &self.control {
                Some(c) if c.recovery || c.dispatch.is_some() => !c.pending_stop,
                _ => !self.paused,
            }
    }
    pub fn can_prepare(&self) -> bool {
        self.can_designate()
            || (self.owner.is_none()
                && self.control.as_ref().is_some_and(|c| {
                    !c.peer_restricted
                        && matches!(c.role, Role::Follower)
                        && c.dispatch
                            .as_ref()
                            .is_none_or(|l| l.settled() && !c.pending_stop)
                }))
    }
    pub fn items(&self) -> impl Iterator<Item = Item> + '_ {
        self.reviews.iter().map(|r| Item {
            commit: r.commit.clone(),
            seen: r.seen,
        })
    }
    pub fn leader(&self) -> Option<Leader> {
        if self
            .control
            .as_ref()
            .is_some_and(|c| matches!(c.role, Role::Recovering(_) | Role::Restored(_)))
        {
            return None;
        }
        Leader::new(
            self.version.term,
            self.version.permissions,
            &Image {
                primary: Some(self.owner.as_ref()?.thread[..8].to_owned()),
                paused: self.paused,
                reviews: self.items().collect(),
            },
        )
    }
}

impl Control {
    pub(super) fn new(
        history: String,
        permission: String,
        side: Side,
        recovery: bool,
        input: Option<Input>,
    ) -> Self {
        Self {
            tip: history.clone(),
            history,
            permission,
            side,
            recovery,
            dispatch: input.map(|input| Ledger { input, work: None }),
            permit_seen: false,
            engaged: false,
            delivery: None,
            recovery_head: None,
            witnessed: None,
            checkpoint: None,
            round: 0,
            role: if side == Side::Origin {
                Role::Managing
            } else {
                Role::Follower
            },
            cancelled: None,
            pending_stop: false,
            peer_restricted: false,
            last_user: None,
            release_id: None,
            used_offers: BTreeSet::new(),
            transfers: BTreeSet::new(),
        }
    }
    /// The local release ID is withheld even from the sender's wire builder
    /// until the same WAL row that removes the previous owner is durable.
    pub fn released_id(&self) -> Option<&str> {
        if !matches!(self.role, Role::Released(_)) {
            return None;
        }
        self.release_id.as_deref()
    }
    fn new_cut(&self, cut: &Cut, from: Side) -> bool {
        cut.valid()
            && match (&self.dispatch, &cut.coverage) {
                (None, Coverage::ManagementPauseReviewsOnly) => true,
                (Some(local), Coverage::WithChecklist { ledger }) => {
                    local.settled() && *ledger == local.tag()
                }
                _ => false,
            }
            && cut.history == self.history
            && cut.previous == self.tip
            && cut.from == from
            && cut.round > self.round
            && !self.transfers.contains(&cut.transfer)
    }
    fn observe(&mut self, cut: &Cut) {
        self.round = cut.round;
        self.transfers.insert(cut.transfer.clone());
    }
    fn advance_tip(&mut self, tag: String) {
        self.tip = tag;
        self.witnessed = None;
        self.checkpoint = None;
    }
    fn abort(&mut self) {
        if let Role::Frozen(cut) = &self.role {
            self.cancelled = Some(cut.offer.nonce.clone());
            // The peer can still be staging this cut. Do not advance the tip
            // by retiring before the peer has acknowledged the cancellation
            // and returned to its follower role.
            self.checkpoint = None;
            self.release_id = None;
            self.role = Role::Managing;
        }
    }
    pub(super) fn hold_for_peer(&mut self) {
        self.abort();
        self.peer_restricted = true;
        self.checkpoint = None;
    }
    pub(super) fn restrict(&mut self) {
        self.abort();
        if !matches!(self.role, Role::Managing) {
            self.pending_stop = true;
        }
    }
    pub(super) fn allows(&self, change: &Change) -> bool {
        // Dispatch has independent manager and worker transitions. A pending
        // restriction still permits recording the result of a prior claim.
        if matches!(change, Change::Dispatch { .. }) {
            return self.dispatch.is_some();
        }
        if self.peer_restricted {
            return matches!(change, Change::Cancelled { .. });
        }
        if (self.recovery || self.dispatch.is_some())
            && self.pending_stop
            && matches!(change, Change::Resume)
        {
            return false;
        }
        matches!(self.role, Role::Managing)
            || matches!(
                change,
                Change::Cancelled { .. } | Change::Transfer { .. } | Change::Recovery { .. }
            )
            || (matches!(self.role, Role::Frozen(_))
                && matches!(change, Change::Pause | Change::Revoke))
    }
    fn accepts(&self, book: &Book, s: &State, event: &Step) -> bool {
        if (((self.recovery || self.dispatch.is_some()) && self.pending_stop)
            || self.dispatch.as_ref().is_some_and(|l| !l.settled()))
            && matches!(event, Step::Reserve { .. } | Step::Freeze { .. })
        {
            return false;
        }
        match (&self.role, event) {
            (
                Role::Follower,
                Step::Reserve {
                    owner,
                    leader,
                    offer,
                },
            ) => {
                s.owner.is_none()
                    && book.unused(owner)
                    && self.accepts_leader(s, leader)
                    && offer.valid()
                    && !self.used_offers.contains(&offer.nonce)
                    && &Offer::new(offer.nonce.clone(), leader, owner) == offer
            }
            (Role::Reserved { .. }, Step::Withdraw {}) => true,
            (_, Step::Discard { nonce }) => self
                .role
                .reservation()
                .is_some_and(|(_, o)| &o.nonce == nonce),
            (Role::Managing, Step::Freeze { cut, release_id }) => {
                self.new_cut(cut, self.side)
                    && cut.released_by(release_id)
                    && self.round.checked_add(1) == Some(cut.round)
                    && !self.used_offers.contains(&cut.offer.nonce)
                    && s.leader().as_ref() == Some(&cut.leader)
            }
            (Role::Frozen(cut), Step::Abort { tag } | Step::Release { tag }) => *tag == cut.tag(),
            (Role::Reserved { offer, .. }, Step::Stage { cut }) => {
                self.new_cut(cut, self.side.peer())
                    && &cut.offer == offer
                    && cut.leader.term >= s.version.term
                    && cut.leader.reviews >= s.reviews.len()
            }
            (Role::Receiving(r), Step::Append { tag, offset, items }) => {
                !r.ready
                    && *tag == r.cut.tag()
                    && *offset == r.items.len()
                    && (1..=ROW).contains(&items.len())
                    && *offset + items.len() <= r.cut.leader.reviews
                    && items.iter().enumerate().all(|(i, item)| {
                        valid_commit(&item.commit)
                            && s.reviews.get(*offset + i).is_none_or(|old| {
                                old.commit == item.commit && (!old.seen || item.seen)
                            })
                    })
            }
            (Role::Receiving(r), Step::Ready { tag }) => {
                !r.ready && *tag == r.cut.tag() && r.cut.matches(&r.items)
            }
            (
                Role::Receiving(r),
                Step::Activate {
                    tag, release_id, ..
                },
            ) => {
                r.ready && *tag == r.cut.tag() && r.cut.released_by(release_id) && s.owner.is_none()
            }
            (Role::Released(cut), Step::Confirm { tag }) => *tag == cut.tag(),
            _ => false,
        }
    }
}

impl Book {
    pub(super) fn unused(&self, o: &Owner) -> bool {
        digest(&o.thread)
            && digest(&o.instance)
            && !self.used_threads.contains(&o.thread)
            && !self.used_instances.contains(&o.instance)
    }
    pub(super) fn check_transfer(&self, s: &State, event: &Step) -> Result<()> {
        if s.control
            .as_ref()
            .is_some_and(|c| c.accepts(self, s, event))
        {
            Ok(())
        } else {
            Err(Error::Denied)
        }
    }
}

pub(super) fn apply(s: &mut State, v: &mut Version, event: Step) -> Result<()> {
    let c = s.control.as_mut().ok_or(Error::Invalid)?;
    match event {
        Step::Reserve { owner, offer, .. } => {
            c.used_offers.insert(offer.nonce.clone());
            c.role = Role::Reserved { owner, offer };
        }
        Step::Withdraw {} | Step::Discard { .. } => c.role = Role::Follower,
        Step::Freeze { cut, release_id } => {
            c.release_id = Some(release_id);
            c.observe(&cut);
            c.used_offers.insert(cut.offer.nonce.clone());
            c.role = Role::Frozen(cut);
        }
        Step::Abort { .. } => c.abort(),
        Step::Stage { cut } => {
            let Role::Reserved { owner, .. } = &c.role else {
                return Err(Error::Invalid);
            };
            let incoming = Incoming {
                owner: owner.clone(),
                cut,
                items: vec![],
                ready: false,
            };
            c.observe(&incoming.cut);
            c.role = Role::Receiving(Box::new(incoming));
        }
        Step::Append { items, .. } => {
            let Role::Receiving(r) = &mut c.role else {
                return Err(Error::Invalid);
            };
            r.items.extend(items);
        }
        Step::Ready { .. } => {
            let Role::Receiving(r) = &mut c.role else {
                return Err(Error::Invalid);
            };
            r.ready = true;
        }
        Step::Release { .. } => {
            let Role::Frozen(cut) = std::mem::replace(&mut c.role, Role::Follower) else {
                return Err(Error::Invalid);
            };
            v.term = cut.leader.term + 1;
            v.permissions = cut.leader.permissions + 1;
            s.owner = None;
            c.checkpoint = None;
            c.role = Role::Released(cut);
        }
        Step::Activate { tag, vacant, .. } => {
            let Role::Receiving(r) = std::mem::replace(&mut c.role, Role::Managing) else {
                return Err(Error::Invalid);
            };
            v.term = r.cut.leader.term + 1;
            v.permissions = r.cut.leader.permissions + 1;
            s.owner = (!vacant).then_some(r.owner);
            s.paused = r.cut.leader.paused || c.pending_stop;
            if !c.recovery && c.dispatch.is_none() {
                c.pending_stop = false;
            }
            s.reviews = restored_reviews(&s.reviews, r.items, v.revision);
            c.advance_tip(tag);
            c.cancelled = None;
        }
        Step::Confirm { tag } => {
            c.release_id = None;
            c.role = Role::Follower;
            c.advance_tip(tag);
        }
    }
    Ok(())
}

fn restored_reviews(old: &[Review], items: Vec<Item>, revision: u64) -> Vec<Review> {
    items
        .into_iter()
        .enumerate()
        .map(|(i, item)| Review {
            number: i as u64 + 1,
            commit: item.commit,
            seen: item.seen,
            submitted_at: old.get(i).map_or(revision, |prior| prior.submitted_at),
        })
        .collect()
}

pub(super) fn capped(s: &State) -> bool {
    s.control.is_some() && s.reviews.len() >= MAX_REVIEWS
}
