//! Retirement and local appointment advance the same control position.
//! Neither station can manage until the complete image is installed and
//! the retiring station has acknowledged the new position as a follower.
use super::*;
use mesh_protocol::recovery::Event;

#[derive(Clone, Debug)]
pub struct Restoration {
    pub stop: Box<Stop>,
    pub items: Vec<Item>,
    // Reject duplicates as pages arrive, without rescanning the entire prefix.
    commits: BTreeSet<String>,
}

impl Restoration {
    fn accepts(&self, old: &[Review], tag: &str, offset: usize, items: &[Item]) -> bool {
        let mut batch = BTreeSet::new();
        tag == self.stop.tag()
            && offset == self.items.len()
            && (1..=ROW).contains(&items.len())
            && offset + items.len() <= self.stop.leader.reviews
            && items.iter().enumerate().all(|(i, item)| {
                valid_commit(&item.commit)
                    && batch.insert(&item.commit)
                    && !self.commits.contains(&item.commit)
                    && old.get(offset + i).is_none_or(|prior| {
                        prior.commit == item.commit && (!prior.seen || item.seen)
                    })
            })
    }
}

impl Control {
    pub(super) fn accepts_leader(&self, s: &State, leader: &Leader) -> bool {
        leader.valid()
            && leader.term >= s.version.term
            && leader.reviews >= s.reviews.len()
            && self.witnessed.as_ref().is_none_or(|known| {
                leader.term >= known.term
                    && leader.reviews >= known.reviews
                    && (leader.term != known.term || leader.primary == known.primary)
            })
    }
    fn new_stop(&self, stop: &Stop, from: Side) -> bool {
        stop.valid()
            && stop.history == self.history
            && stop.previous == self.tip
            && stop.from == from
            && stop.round > self.round
            && !self.transfers.contains(&stop.incident)
    }
    fn accepts_recovery(&self, book: &Book, s: &State, event: &Event) -> bool {
        match (&self.role, event) {
            (_, Event::PeerRestricted { tag }) => !self.peer_restricted && *tag == self.tip,
            (Role::Follower, Event::Remember { leader }) => {
                self.accepts_leader(s, leader) && self.witnessed.as_ref() != Some(leader)
            }
            (Role::Managing, Event::Checkpoint { leader }) => {
                self.checkpoint.as_ref() != Some(leader) && s.leader().as_ref() == Some(leader)
            }
            (Role::Managing, Event::Retire { stop }) => {
                !self.pending_stop
                    && self.new_stop(stop, self.side)
                    && self.round.checked_add(1) == Some(stop.round)
                    && self.checkpoint.as_ref() == Some(&stop.checkpoint)
                    && s.leader().as_ref() == Some(&stop.leader)
            }
            (Role::Follower, Event::Take { stop, owner }) => {
                s.owner.is_none()
                    && book.unused(owner)
                    && self.new_stop(stop, self.side.peer())
                    && self.accepts_leader(s, &stop.leader)
                    && self.witnessed.as_ref().is_some_and(|known| {
                        known.term == stop.leader.term
                            && known.permissions == stop.leader.permissions
                            && stop.checkpoint.reviews <= known.reviews
                    })
            }
            (Role::Recovering(r), Event::Append { tag, offset, items }) => {
                r.accepts(&s.reviews, tag, *offset, items)
            }
            (Role::Recovering(r), Event::Restored { tag }) => {
                *tag == r.stop.tag() && r.stop.matches(&r.items)
            }
            (Role::Stopped(stop), Event::Witness { tag }) => {
                !self.pending_stop && *tag == stop.tag()
            }
            (Role::Restored(stop), Event::Finish { tag }) => *tag == stop.tag(),
            _ => false,
        }
    }
    fn advance_stop(&mut self, v: &mut Version, stop: &Stop) {
        v.term = stop.leader.term + 1;
        v.permissions = stop.leader.permissions + 1;
        self.round = stop.round;
        self.transfers.insert(stop.incident.clone());
        self.advance_tip(stop.tag());
        self.recovery_head = Some(self.tip.clone());
        self.cancelled = None;
    }
}

impl Book {
    pub(in crate::project) fn check_recovery(&self, s: &State, event: &Event) -> Result<()> {
        match &s.control {
            Some(c) if c.recovery && c.accepts_recovery(self, s, event) => Ok(()),
            _ => Err(Error::Denied),
        }
    }
}

pub(in crate::project) fn apply(s: &mut State, v: &mut Version, event: Event) -> Result<()> {
    let c = s.control.as_mut().ok_or(Error::Invalid)?;
    match event {
        // Book::apply also fences interrupted peer-restriction intents.
        Event::PeerRestricted { .. } => {}
        Event::Remember { leader } => c.witnessed = Some(leader),
        Event::Checkpoint { leader } => c.checkpoint = Some(leader),
        Event::Retire { stop } => {
            c.advance_stop(v, &stop);
            s.owner = None;
            s.paused = true;
            c.role = Role::Stopped(stop);
        }
        Event::Take { stop, owner } => {
            c.advance_stop(v, &stop);
            s.owner = Some(owner);
            s.paused = true;
            c.role = Role::Recovering(Box::new(Restoration {
                stop,
                items: vec![],
                commits: BTreeSet::new(),
            }));
        }
        Event::Append { items, .. } => {
            let Role::Recovering(r) = &mut c.role else {
                return Err(Error::Invalid);
            };
            r.commits
                .extend(items.iter().map(|item| item.commit.clone()));
            r.items.extend(items);
        }
        Event::Restored { .. } => {
            let Role::Recovering(r) = std::mem::replace(&mut c.role, Role::Follower) else {
                return Err(Error::Invalid);
            };
            s.reviews = restored_reviews(&s.reviews, r.items, v.revision);
            c.role = Role::Restored(r.stop);
        }
        Event::Witness { .. } => c.role = Role::Follower,
        Event::Finish { .. } => {
            s.paused = true;
            c.role = Role::Managing;
        }
    }
    Ok(())
}
