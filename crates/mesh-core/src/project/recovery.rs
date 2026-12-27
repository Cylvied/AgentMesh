//! Recovery never promotes a disconnected replica. The retiring station
//! publishes only the stop committed to its sealed register. Import records a
//! new, paused appointment. Only the normal link can reconcile the full image.
use super::*;
use mesh_platform::project_view::recovery as files;
use mesh_protocol::{
    handoff::{Statement, PAGE, ROW},
    recovery::{decode, encode, Event, Report, Stop},
};
use mesh_store::project::handoff::{Control, Role};

#[derive(Default, PartialEq, Eq)]
pub(super) struct Local {
    pub(super) inbox: Option<Box<Stop>>,
    pub(super) invalid: bool,
    pub(super) published: bool,
}

fn read_stop(policy: &Policy) -> Result<Option<Box<Stop>>, Error> {
    let Some(bytes) = files::load(&policy.data).map_err(|_| Error::Denied)? else {
        return Ok(None);
    };
    let p = policy.pair.as_ref().ok_or(Error::Denied)?;
    let key = p.config.peer_key(p.peer()).map_err(|_| Error::Denied)?;
    let stop = decode(&p.grant, p.side, &bytes, &key).ok_or(Error::Denied)?;
    Ok(Some(Box::new(stop)))
}

// A cached inbox entry is for display only. The same evidence must still be
// present before launching a process, starting a thread and retaining it.
pub(super) fn proof_intact(policy: &Policy, expected: Option<&Stop>) -> bool {
    expected.is_none_or(|old| read_stop(policy).is_ok_and(|s| s.as_deref() == Some(old)))
}

fn applicable(c: &Control, stop: &Stop) -> bool {
    stop.previous == c.tip
        && stop.history == c.history
        && stop.from == c.side.peer()
        && stop.round > c.round
        && c.witnessed.as_ref().is_some_and(|known| {
            known.term == stop.leader.term
                && known.permissions == stop.leader.permissions
                && known.primary == stop.leader.primary
                && (stop.checkpoint.reviews..=stop.leader.reviews).contains(&known.reviews)
        })
}

impl<S: Seal> Controller<S> {
    fn publish_stop(&self, stop: &Stop) -> Result<(), Error> {
        self.journal.check()?;
        let p = self.policy.pair.as_ref().ok_or(Error::Denied)?;
        let key = p.config.peer_key(p.peer()).map_err(|_| Error::Denied)?;
        let bytes = encode(&p.grant, stop, &key).ok_or(Error::Denied)?;
        files::publish(&self.policy.data, &bytes).map_err(|_| Error::Denied)
    }

    // Refresh on the actor timer, never on the UI thread. Recreating a missing
    // outbox after a crash uses the same committed incident and consumes no turn.
    pub(super) fn refresh_recovery(&mut self) -> bool {
        let Ok(c) = self.control() else { return false };
        if !c.recovery {
            return false;
        }
        let mut next = Local::default();
        if !self.last_gate.blocked && self.policy.gate() == Some(self.last_gate) {
            match &c.role {
                Role::Stopped(stop) => next.published = self.publish_stop(stop).is_ok(),
                Role::Follower if !self.connected() && !c.pending_stop && !c.peer_restricted => {
                    match read_stop(&self.policy) {
                        Ok(Some(stop)) if applicable(c, &stop) => next.inbox = Some(stop),
                        Ok(None) => {}
                        _ => next.invalid = true,
                    }
                }
                _ => {}
            }
        }
        if self.recovery == next {
            return false;
        }
        if self.recovery.inbox != next.inbox && self.candidate_until.is_some() {
            self.drop_live();
        }
        self.recovery = next;
        true
    }

    pub(super) fn proof(&self) -> Option<&Stop> {
        let c = self.control().ok()?;
        if !c.recovery
            || c.peer_restricted
            || c.pending_stop
            || !matches!(c.role, Role::Follower)
            || self.connected()
        {
            return None;
        }
        self.recovery.inbox.as_deref().filter(|s| applicable(c, s))
    }

    pub(super) fn may_retire(&self) -> bool {
        let Ok(c) = self.control() else { return false };
        if !c.recovery
            || c.peer_restricted
            || !matches!(c.role, Role::Managing)
            || c.pending_stop
            || self.connected()
        {
            return false;
        }
        let Some(known) = &c.checkpoint else {
            return false;
        };
        self.state().is_ok_and(|s| {
            s.version.term == known.term
                && s.version.permissions == known.permissions
                && s.owner
                    .as_ref()
                    .is_some_and(|o| o.thread.starts_with(&known.primary))
        })
    }

    pub(super) fn recovery_click(
        &mut self,
        c: Choice,
        allowed: impl Fn() -> bool,
    ) -> Result<(), Error> {
        if self.state()?.version != c.version
            || self.last_gate != c.gate
            || !allowed()
            || c.gate.blocked
            || !c.gate.start
            || self.policy.gate() != Some(c.gate)
        {
            return Err(Error::Changed);
        }
        let event = match c.action {
            Action::Retire if self.may_retire() => {
                let d = self.control()?;
                Event::Retire {
                    stop: Box::new(Stop {
                        history: d.history.clone(),
                        previous: d.tip.clone(),
                        from: d.side,
                        round: d.round.checked_add(1).ok_or(Error::Invalid)?,
                        incident: id(),
                        checkpoint: d.checkpoint.clone().ok_or(Error::Denied)?,
                        leader: self.state()?.leader().ok_or(Error::Denied)?,
                    }),
                }
            }
            Action::Take(owner, stop) => {
                if self.proof() != Some(stop.as_ref())
                    || read_stop(&self.policy)?.as_deref() != Some(stop.as_ref())
                    || self.live.as_ref().is_none_or(|l| l.owner() != owner)
                    || self.candidate_until.is_none_or(|t| Instant::now() >= t)
                    || !self.verify_pipe()
                {
                    return Err(Error::Denied);
                }
                Event::Take { stop, owner }
            }
            _ => return Err(Error::Denied),
        };
        let retiring = matches!(event, Event::Retire { .. });
        self.write_recovery(c.operation, event, &allowed)?;
        self.exchange.reset_ownership();
        self.message = if retiring {
            self.drop_live();
            "已停用本机管理，不会自动收回"
        } else {
            self.candidate_until = None;
            "已指定受限接任，等待双方核对"
        }
        .into();
        self.refresh_recovery();
        Ok(())
    }

    fn write_recovery(
        &mut self,
        operation: String,
        event: Event,
        allowed: &impl Fn() -> bool,
    ) -> Result<(), Error> {
        let expected = self.state()?.version.clone();
        let gate = self.last_gate;
        let policy = &self.policy;
        let pair = policy.pair.as_ref().ok_or(Error::Denied)?;
        if !pair.grant.recovery() {
            return Err(Error::Denied);
        }
        let online = event.background();
        let peer_fence = matches!(event, Event::PeerRestricted { .. });
        let acceptance = match &event {
            Event::Take { stop, .. } => Some(stop.clone()),
            _ => None,
        };
        let until = self.candidate_until;
        let link = &self.exchange;
        let live = &mut self.live;
        let r = self.journal.commit(
            Record {
                operation,
                expected,
                change: Change::Recovery {
                    event: Box::new(event),
                },
            },
            || {
                // A fresh, authenticated observation has already arrived.
                // A closed response channel must not discard this restriction.
                if peer_fence {
                    return policy.gate().is_some();
                }
                allowed()
                    && !gate.blocked
                    && gate.start
                    && policy.gate() == Some(gate)
                    && online == (pair.verified() && link.online() && !policy.link_disabled())
                    && acceptance.as_ref().is_none_or(|stop| {
                        read_stop(policy).is_ok_and(|s| s.as_ref() == Some(stop))
                            && until.is_some_and(|t| Instant::now() < t)
                            && live.as_mut().is_some_and(|l| l.alive())
                    })
            },
        )?;
        if r.action == "cancelled" {
            return Err(Error::Changed);
        }
        Ok(())
    }
}

impl<S: Seal> Controller<S> {
    pub(super) fn recovery_statement(
        &self,
        remote: Option<&Statement>,
    ) -> Result<Statement, Error> {
        let c = self.control()?;
        let report = match &c.role {
            Role::Follower | Role::Stopped(_) if c.pending_stop => {
                Report::Restricted { tag: c.tip.clone() }
            }
            Role::Follower => {
                let Some(leader) = &c.witnessed else {
                    return Ok(Statement::Follower {});
                };
                Report::Observed {
                    leader: leader.clone(),
                }
            }
            Role::Stopped(stop) => {
                let tag = c.tip.clone();
                let request = match remote {
                    Some(Statement::Recovery { report }) => match report.as_ref() {
                        Report::Request {
                            tag: requested,
                            offset,
                        } if *requested == tag && *offset <= stop.leader.reviews => Some(*offset),
                        _ => None,
                    },
                    _ => None,
                };
                if let Some(offset) = request {
                    Report::Supply {
                        tag,
                        offset,
                        items: self.state()?.items().skip(offset).take(PAGE).collect(),
                    }
                } else {
                    Report::Stopped { tag }
                }
            }
            Role::Recovering(r) => Report::Request {
                tag: c.tip.clone(),
                offset: r.items.len(),
            },
            Role::Restored(_) => Report::Restored { tag: c.tip.clone() },
            _ => return Err(Error::Invalid),
        };
        Ok(Statement::Recovery {
            report: Box::new(report),
        })
    }

    // Same grant, fresh challenge, peer identity and current tip were checked
    // before this call. Remember only changed headers, never periodic heartbeats.
    pub(super) fn receive_recovery(
        &mut self,
        state: &Statement,
        allowed: &impl Fn() -> bool,
    ) -> Result<(), Error> {
        let c = self.control()?;
        if c.peer_restricted {
            return Ok(());
        }
        let event = match (&c.role, state) {
            (
                Role::Follower,
                Statement::Managing {
                    leader: Some(leader),
                    ..
                },
            ) if c.witnessed.as_ref() != Some(leader) => Event::Remember {
                leader: leader.clone(),
            },
            (Role::Restored(_), Statement::Follower {}) => Event::Finish { tag: c.tip.clone() },
            (role, Statement::Recovery { report }) => match (role, report.as_ref()) {
                (_, Report::Restricted { tag }) if tag == &c.tip => {
                    let event = Event::PeerRestricted { tag: tag.clone() };
                    self.exchange.reconciled = false;
                    self.exchange.drop_release();
                    if self.candidate_until.is_some() {
                        self.drop_live();
                    }
                    event
                }
                (Role::Managing, Report::Observed { leader })
                    if c.checkpoint.as_ref() != Some(leader)
                        && self.state()?.leader().as_ref() == Some(leader) =>
                {
                    Event::Checkpoint {
                        leader: leader.clone(),
                    }
                }
                (Role::Stopped(_), Report::Restored { tag })
                    if tag == &c.tip && !c.pending_stop =>
                {
                    Event::Witness { tag: tag.clone() }
                }
                (Role::Recovering(r), Report::Supply { tag, offset, items }) if tag == &c.tip => {
                    let total = r.stop.leader.reviews;
                    if *offset != r.items.len() || items.len() != PAGE.min(total - r.items.len()) {
                        return Err(Error::Changed);
                    }
                    // A bad last page must not consume the remaining offset.
                    // The journal independently revalidates the complete image
                    // before making it visible, including after a restart.
                    if *offset + items.len() == total {
                        let all: Vec<_> = r.items.iter().chain(items).cloned().collect();
                        if !r.stop.matches(&all) {
                            self.message = "资料不符，保留上次核对位置，继续暂停".into();
                            return Err(Error::Changed);
                        }
                    }
                    let mut next = *offset;
                    for rows in items.chunks(ROW) {
                        self.write_recovery(
                            id(),
                            Event::Append {
                                tag: tag.clone(),
                                offset: next,
                                items: rows.to_vec(),
                            },
                            allowed,
                        )?;
                        next += rows.len();
                    }
                    if next < total {
                        return Ok(());
                    }
                    Event::Restored { tag: tag.clone() }
                }
                _ => return Ok(()),
            },
            _ => return Ok(()),
        };
        let label = event.label();
        self.write_recovery(id(), event, allowed)?;
        match label {
            "restored" => {
                self.page = 0;
                self.message = "资料已核对，等待原端确认停权".into();
            }
            "witness" => {
                self.recovery = Local::default();
                self.message = "停权已核对，本机保持只读".into();
            }
            "finish" => {
                self.exchange.reconciled = true;
                self.message = "两端已核对，仍保持暂停".into();
            }
            _ => {}
        }
        Ok(())
    }
}
