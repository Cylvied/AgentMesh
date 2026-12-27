//! A new station pair may run exactly one checklist. Both stations keep an
//! independent projection. Only a terminal projection with the same digest can
//! cross a cut. Replaying an event updates facts, never calls the executor.
use super::*;
use mesh_protocol::dispatch::{Event, Order, Phase, Work};

impl Control {
    fn accepts_dispatch(&self, s: &State, e: &Event) -> bool {
        let Some(ledger) = &self.dispatch else {
            return false;
        };
        let clear = !self.pending_stop && !self.peer_restricted;
        let local = |o: &Order| clear && !s.paused && s.leader().as_ref() == Some(&o.leader);
        let belongs = |o: &Order, from: Side| {
            o.valid()
                && o.from == from
                && o.input == ledger.input
                && o.history == self.history
                && o.tip == self.tip
        };
        let current = |tag: &str, phase: Phase| {
            ledger.work.as_ref().is_some_and(|w| {
                w.phase == phase && w.order.tag() == tag && w.order.tip == self.tip
            })
        };
        let before_permit =
            |tag: &str| current(tag, Phase::Offered) || current(tag, Phase::Accepted);
        // A follower's local pause bit belongs to its previous image. The
        // controller verifies a live leader, link and worker instance as well
        // as the local gates at acceptance and on receipt of a fresh permit.
        match (&self.role, e) {
            (_, Event::PeerRestricted { tag }) => !self.peer_restricted && *tag == self.tip,
            (Role::Managing, Event::Issue { order }) => {
                ledger.work.is_none() && belongs(order, self.side) && local(order)
            }
            (Role::Follower, Event::Receive { order }) => {
                clear
                    && ledger.work.is_none()
                    && belongs(order, self.side.peer())
                    && self.accepts_leader(s, &order.leader)
            }
            (Role::Follower, Event::Accept { tag }) => {
                !ledger.input.codex && clear && current(tag, Phase::Offered)
            }
            (Role::Follower, Event::Engage { tag }) => {
                ledger.input.codex && clear && !self.engaged && current(tag, Phase::Offered)
            }
            (Role::Follower, Event::Bound { tag, receipt }) => {
                ledger.input.codex
                    && clear
                    && self.engaged
                    && self.delivery.is_none()
                    && digest(receipt)
                    && current(tag, Phase::Offered)
            }
            (Role::Managing, Event::Acknowledged { tag }) => current(tag, Phase::Offered),
            (Role::Managing, Event::Permit { tag }) => {
                current(tag, Phase::Accepted)
                    && ledger.work.as_ref().is_some_and(|w| local(&w.order))
            }
            (Role::Follower, Event::PermitSeen { tag }) => {
                !self.permit_seen && current(tag, Phase::Accepted)
            }
            (Role::Follower, Event::Claim { tag }) => {
                clear
                    && (!ledger.input.codex || (self.engaged && self.delivery.is_some()))
                    && current(tag, Phase::Accepted)
            }
            // Closing out a prior claim never grants another permit. Preserve
            // results even if the manager has since paused or been revoked.
            (Role::Follower, Event::Return { tag, result }) => {
                current(tag, Phase::Claimed) && result.valid() && result.count == ledger.input.count
            }
            (Role::Managing, Event::Review { tag, result }) => {
                current(tag, Phase::Permitted)
                    && result.valid()
                    && result.count == ledger.input.count
            }
            (Role::Follower, Event::Mirror { tag }) => current(tag, Phase::Returned),
            (Role::Managing, Event::Cancel { tag }) => before_permit(tag),
            (Role::Follower, Event::Cancelled { order }) => {
                // Cancellation can overtake the initial notice. Fence this
                // same order even if the local worker never observed it.
                !self.permit_seen
                    && belongs(order, self.side.peer())
                    && self.accepts_leader(s, &order.leader)
                    && (ledger.work.is_none() || before_permit(&order.tag()))
            }
            _ => false,
        }
    }
}

impl Book {
    pub(in crate::project) fn check_dispatch(&self, s: &State, e: &Event) -> Result<()> {
        match &s.control {
            Some(c) if c.accepts_dispatch(s, e) => Ok(()),
            _ => Err(Error::Denied),
        }
    }
}

pub(in crate::project) fn apply(s: &mut State, event: Event) -> Result<()> {
    let c = s.control.as_mut().ok_or(Error::Invalid)?;
    let ledger = c.dispatch.as_mut().ok_or(Error::Invalid)?;
    let initial = |order, phase| Work {
        order,
        phase,
        result: None,
    };
    match event {
        // Book::apply covers this flag plus the interrupted checkpoint path.
        Event::PeerRestricted { .. } => {}
        Event::PermitSeen { .. } => c.permit_seen = true,
        Event::Engage { .. } => c.engaged = true,
        Event::Issue { order } | Event::Receive { order } => {
            ledger.work = Some(initial(order, Phase::Offered));
        }
        Event::Cancelled { order } => ledger.work = Some(initial(order, Phase::Cancelled)),
        other => {
            let w = ledger.work.as_mut().ok_or(Error::Invalid)?;
            w.phase = match other {
                Event::Accept { .. } | Event::Acknowledged { .. } => Phase::Accepted,
                Event::Bound { receipt, .. } => {
                    c.delivery = Some(receipt);
                    Phase::Accepted
                }
                Event::Permit { .. } => Phase::Permitted,
                Event::Claim { .. } => Phase::Claimed,
                Event::Return { result, .. } => {
                    w.result = Some(result);
                    Phase::Returned
                }
                Event::Review { result, .. } => {
                    w.result = Some(result);
                    Phase::Pending
                }
                Event::Mirror { .. } => Phase::Pending,
                Event::Cancel { .. } => Phase::Cancelled,
                _ => return Err(Error::Invalid),
            };
        }
    }
    Ok(())
}
