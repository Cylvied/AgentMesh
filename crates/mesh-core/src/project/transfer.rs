//! Serialized by the same actor as the native tray. The connection transports
//! durable facts, never click tokens. Progress can be retried, authority cannot.
use super::*;
use mesh_protocol::handoff::{
    Coverage, Cut, Frame, Leader, Offer, Side, Statement, Step, PAGE, ROW,
};
use mesh_protocol::recovery::Report;
use mesh_store::project::handoff::{Control, Role};

const FRESH: Duration = Duration::from_secs(6);

#[derive(Default)]
pub(super) struct Exchange {
    challenge: Option<(String, Instant, Option<String>)>,
    echo: Option<String>,
    seen: Option<Instant>,
    pub(super) remote: Option<Statement>,
    offset: usize,
    // Historical ownership found on disk is insufficient on a fresh boot.
    pub(super) reconciled: bool,
    // User consent to release survives neither a process restart nor a long
    // interruption. A committed release itself is replayable without consent.
    release: Option<(Instant, Gate)>,
}
impl Exchange {
    pub fn online(&self) -> bool {
        self.seen.is_some_and(|t| t.elapsed() < FRESH)
    }
    pub(super) fn reset_ownership(&mut self) {
        *self = Self::default();
    }
    fn sees_follower(&self) -> bool {
        match &self.remote {
            Some(Statement::Follower {}) => true,
            Some(Statement::Recovery { report }) => {
                matches!(report.as_ref(), Report::Observed { .. })
            }
            _ => false,
        }
    }
    pub(super) fn drop_release(&mut self) {
        self.release = None;
    }
    fn forget(&mut self) {
        self.remote = None;
        self.seen = None;
        self.release = None;
    }
}

impl<S: Seal> Controller<S> {
    pub(super) fn control(&self) -> Result<&Control, Error> {
        self.state()?.control.as_ref().ok_or(Error::Denied)
    }
    pub(super) fn connected(&self) -> bool {
        self.policy.pair.as_ref().is_some_and(|p| p.verified())
            && self.exchange.online()
            && !self.policy.link_disabled()
    }
    pub(super) fn peer_restricted(&self) -> bool {
        self.control().is_ok_and(|c| c.peer_restricted)
    }
    pub(super) fn reconciled(&self) -> bool {
        self.policy.pair.is_none() || (self.exchange.reconciled && !self.peer_restricted())
    }
    pub(super) fn refresh_link(&mut self, gate: Gate) -> bool {
        if self.policy.pair.is_none() {
            return false;
        }
        let mut redraw = false;
        if self.exchange.seen.is_some()
            && (!self.connected() || gate.blocked || gate != self.last_gate)
        {
            self.exchange.forget();
            self.dispatch.forget();
            redraw = true;
        }
        redraw |= self.expire_dispatch(gate);
        if self.exchange.release.is_some_and(|(until, before)| {
            before != gate
                || Instant::now() >= until
                || !self.current()
                || !self
                    .control()
                    .is_ok_and(|c| matches!(c.role, Role::Frozen(_)))
        }) {
            self.exchange.release = None;
            redraw = true;
        }
        redraw
    }
    pub(super) fn appointment_allowed(&self) -> Result<bool, Error> {
        let s = self.state()?;
        if !s.manages() || !self.reconciled() {
            return Ok(false);
        }
        Ok(s.control.is_none() || (self.connected() && self.exchange.sees_follower()))
    }
    pub(super) fn can_prepare(&self) -> Result<bool, Error> {
        if !self.state()?.can_prepare()
            || self.peer_restricted()
            || self.control().is_ok_and(|c| c.recovery && c.pending_stop)
        {
            return Ok(false);
        }
        if self.state()?.manages() {
            self.appointment_allowed()
        } else {
            Ok(
                (self.remote_leader().is_some() && self.task_handoff_ready())
                    || self.proof().is_some(),
            )
        }
    }
    pub(super) fn remote_leader(&self) -> Option<&Leader> {
        if !self.connected() {
            return None;
        }
        match &self.exchange.remote {
            Some(Statement::Managing { leader, .. }) => leader.as_ref(),
            _ => None,
        }
    }
    pub(super) fn pending_offer(&self) -> Option<&Offer> {
        let s = self.state().ok()?;
        let c = s.control.as_ref()?;
        if !s.manages()
            || !self.current()
            || !self.connected()
            || !self.reconciled()
            || (c.recovery && c.pending_stop)
            || !self.task_handoff_ready()
        {
            return None;
        }
        match &self.exchange.remote {
            Some(Statement::Reserved { offer })
                if c.cancelled.as_ref() != Some(&offer.nonce)
                    && s.leader()?.tag() == offer.leader =>
            {
                Some(offer)
            }
            _ => None,
        }
    }
    pub(super) fn waiting_for_cancel(&self) -> bool {
        self.exchange.release.is_none()
            || matches!(self.exchange.remote, Some(Statement::Lost { .. }))
    }
    fn retained(&self) -> bool {
        self.candidate_until.is_some_and(|d| Instant::now() < d)
            && self
                .control()
                .ok()
                .and_then(|c| c.role.reservation())
                .is_some_and(|(o, _)| self.live.as_ref().is_some_and(|l| &l.owner() == o))
    }
    pub(super) fn verify_pipe(&mut self) -> bool {
        if self.live.as_mut().is_some_and(|l| l.verify()) {
            true
        } else {
            self.drop_live();
            false
        }
    }
    fn write_step(
        &mut self,
        operation: String,
        event: Step,
        allowed: &impl Fn() -> bool,
    ) -> Result<(), Error> {
        let gate = self.last_gate;
        let pair = self.policy.pair.as_ref().ok_or(Error::Denied)?;
        let expected = self.state()?.version.clone();
        let local = matches!(event, Step::Abort { .. } | Step::Withdraw {});
        let needs_live = matches!(
            event,
            Step::Reserve { .. }
                | Step::Freeze { .. }
                | Step::Ready { .. }
                | Step::Release { .. }
                | Step::Activate { vacant: false, .. }
        );
        let release = matches!(event, Step::Release { .. });
        let deadline = if release {
            self.exchange.release.map(|v| v.0)
        } else {
            self.candidate_until
        };
        let before = self.exchange.seen;
        let now = &self.policy;
        let live = &mut self.live;
        let check = || {
            allowed()
                && !gate.blocked
                && gate.start
                && now.gate() == Some(gate)
                && (local
                    || (pair.verified()
                        && !now.link_disabled()
                        && before.is_some_and(|v| v.elapsed() < FRESH)))
                && (!release || deadline.is_some())
                && (!needs_live
                    || (deadline.is_none_or(|v| Instant::now() < v)
                        && live.as_mut().is_some_and(|l| l.alive())))
        };
        let r = self.journal.commit(
            Record {
                operation,
                expected,
                change: Change::Transfer {
                    event: Box::new(event),
                },
            },
            check,
        )?;
        if r.action == "cancelled" {
            return Err(Error::Changed);
        }
        Ok(())
    }
    fn record(&mut self, event: Step, allowed: &impl Fn() -> bool) -> Result<(), Error> {
        self.write_step(id(), event, allowed)
    }
    pub(super) fn handoff_click(
        &mut self,
        c: Choice,
        allowed: impl Fn() -> bool,
    ) -> Result<(), Error> {
        if self.state()?.version != c.version || self.last_gate != c.gate || !allowed() {
            return Err(Error::Changed);
        }
        let step = match c.action {
            Action::Reserve(owner, leader) => {
                if !self.can_prepare()?
                    || self.remote_leader() != Some(&leader)
                    || self.live.as_ref().is_none_or(|l| l.owner() != owner)
                    || self.candidate_until.is_none_or(|t| Instant::now() >= t)
                    || !self.verify_pipe()
                {
                    return Err(Error::Denied);
                }
                Step::Reserve {
                    offer: Offer::new(id(), &leader, &owner),
                    owner,
                    leader,
                }
            }
            Action::Give(offer) => {
                if self.pending_offer() != Some(&offer) || !self.verify_pipe() {
                    return Err(Error::Changed);
                }
                let d = self.control()?;
                let release_id = id();
                Step::Freeze {
                    cut: Box::new(Cut {
                        release_digest: Cut::commitment(&release_id),
                        history: d.history.clone(),
                        previous: d.tip.clone(),
                        from: d.side,
                        round: d.round.checked_add(1).ok_or(Error::Invalid)?,
                        transfer: id(),
                        coverage: d
                            .dispatch
                            .as_ref()
                            .map_or(Coverage::ManagementPauseReviewsOnly, |x| {
                                Coverage::WithChecklist { ledger: x.tag() }
                            }),
                        leader: self.state()?.leader().ok_or(Error::Denied)?,
                        offer,
                    }),
                    release_id,
                }
            }
            Action::Abort => {
                let Role::Frozen(cut) = &self.control()?.role else {
                    return Err(Error::Changed);
                };
                Step::Abort { tag: cut.tag() }
            }
            Action::Withdraw => Step::Withdraw {},
            _ => return Err(Error::Denied),
        };
        let label = step.label();
        self.write_step(c.operation, step, &allowed)?;
        self.message = match label {
            "freeze" => {
                self.exchange.offset = 0;
                self.exchange.release = Some((Instant::now() + TTL, c.gate));
                "已冻结，等对端核对后交权"
            }
            "abort" => {
                self.exchange.release = None;
                "确认未交权，已取消本轮"
            }
            "withdraw" => {
                self.drop_live();
                "已撤回预留，未接手"
            }
            _ => "预留已登记，尚无管理权",
        }
        .into();
        Ok(())
    }

    fn state_to_send(&mut self) -> Result<Statement, Error> {
        let c = self.control()?;
        Ok(match &c.role {
            Role::Managing => Statement::Managing {
                leader: if self.current() && self.reconciled() {
                    self.state()?.leader()
                } else {
                    None
                },
                cancelled: c.cancelled.clone(),
            },
            Role::Follower if !c.recovery => Statement::Follower {},
            Role::Follower | Role::Recovering(_) | Role::Stopped(_) | Role::Restored(_) => {
                self.recovery_statement(self.exchange.remote.as_ref())?
            }
            Role::Reserved { offer, .. } => {
                if self.retained() {
                    Statement::Reserved {
                        offer: offer.clone(),
                    }
                } else {
                    Statement::Lost {
                        nonce: offer.nonce.clone(),
                    }
                }
            }
            Role::Frozen(cut) => {
                let offset = self.exchange.offset.min(cut.leader.reviews);
                Statement::Frozen {
                    cut: cut.clone(),
                    offset,
                    items: self.state()?.items().skip(offset).take(PAGE).collect(),
                }
            }
            Role::Receiving(r) => {
                let tag = r.cut.tag();
                let nonce = r.cut.offer.nonce.clone();
                if !self.retained() {
                    Statement::Lost { nonce }
                } else if !r.ready {
                    Statement::Need {
                        tag,
                        offset: r.items.len(),
                    }
                } else if self.verify_pipe() && self.retained() {
                    Statement::Ready { tag }
                } else {
                    Statement::Lost { nonce }
                }
            }
            Role::Released(cut) => Statement::Released {
                tag: cut.tag(),
                release_id: c.released_id().ok_or(Error::Invalid)?.to_owned(),
            },
        })
    }
    fn outgoing(&mut self, hello: bool, allowed: &impl Fn() -> bool) -> Result<Frame, Error> {
        let state = if hello {
            Statement::Hello {}
        } else {
            self.state_to_send()?
        };
        let frozen = match &state {
            Statement::Frozen { cut, .. } => Some(cut.tag()),
            _ => None,
        };
        let challenge = id();
        let dispatch = self.task_report(&state, self.exchange.echo.clone(), allowed)?;
        self.exchange.challenge = Some((challenge.clone(), Instant::now(), frozen));
        let c = self.control()?;
        Ok(Frame {
            history: c.history.clone(),
            side: c.side,
            tip: c.tip.clone(),
            challenge,
            echo: self.exchange.echo.clone(),
            dispatch,
            state,
        })
    }
    fn receive(
        &mut self,
        state: &Statement,
        sent_cut: Option<String>,
        allowed: &impl Fn() -> bool,
    ) -> Result<(), Error> {
        if self.control()?.recovery {
            self.receive_recovery(state, allowed)?;
        }
        match (&self.control()?.role, state) {
            (
                Role::Reserved { .. } | Role::Receiving(_),
                Statement::Managing {
                    cancelled: Some(nonce),
                    ..
                },
            ) if self
                .control()?
                .role
                .reservation()
                .is_some_and(|(_, o)| &o.nonce == nonce) =>
            {
                self.record(
                    Step::Discard {
                        nonce: nonce.clone(),
                    },
                    allowed,
                )?;
                self.drop_live();
                self.message = "原端已取消，预留已释放".into();
            }
            (Role::Reserved { offer, .. }, Statement::Frozen { cut, offset, items })
                if offer == &cut.offer && *offset == 0 && self.retained() =>
            {
                if !self.verify_pipe() {
                    return Err(Error::Changed);
                }
                self.record(Step::Stage { cut: cut.clone() }, allowed)?;
                self.message = "正在核对资料，尚未接手".into();
                self.extend_cut(cut, *offset, items, allowed)?;
            }
            (Role::Receiving(r), Statement::Frozen { cut, offset, items })
                if !r.ready && &r.cut == cut && self.retained() =>
            {
                self.extend_cut(cut, *offset, items, allowed)?;
            }
            (Role::Frozen(cut), Statement::Need { tag, offset })
                if *tag == cut.tag() && *offset <= cut.leader.reviews =>
            {
                self.exchange.offset = *offset;
            }
            (Role::Frozen(_), Statement::Recovery { report })
                if matches!(report.as_ref(), Report::Observed { .. }) =>
            {
                self.exchange.release = None;
                self.message = "对端已撤回预留，请核实取消".into();
            }
            (Role::Frozen(_), Statement::Follower {}) => {
                self.exchange.release = None;
                self.message = "对端已撤回预留，请核实取消".into();
            }
            (Role::Frozen(cut), Statement::Reserved { offer }) if cut.offer != *offer => {
                self.exchange.release = None;
                self.message = "接任会话已改变，请核实取消".into();
            }
            (Role::Frozen(cut), Statement::Lost { nonce }) if *nonce == cut.offer.nonce => {
                self.exchange.release = None;
                self.message = "对端预留已失效，请取消本轮".into();
            }
            (Role::Frozen(cut), Statement::Ready { tag })
                if *tag == cut.tag()
                    && sent_cut.as_ref() == Some(tag)
                    && self
                        .exchange
                        .release
                        .is_some_and(|(d, g)| Instant::now() < d && g == self.last_gate)
                    && self.current() =>
            {
                if !self.verify_pipe() {
                    return Err(Error::Changed);
                }
                let release = self.record(Step::Release { tag: tag.clone() }, allowed);
                self.exchange.release = None;
                release?;
                self.drop_live();
                self.message = "本机已交权，等待对端确认".into();
            }
            (Role::Receiving(r), Statement::Released { tag, release_id })
                if r.ready && *tag == r.cut.tag() && r.cut.released_by(release_id) =>
            {
                let vacant = !self.retained() || !self.verify_pipe() || !self.retained();
                self.record(
                    Step::Activate {
                        tag: tag.clone(),
                        release_id: release_id.clone(),
                        vacant,
                    },
                    allowed,
                )?;
                self.exchange.reconciled = true;
                self.candidate_until = None;
                self.page = 0;
                self.message = if vacant {
                    self.drop_live();
                    "已接收空缺角色，请重新指定"
                } else {
                    "已接手，待复核项已恢复"
                }
                .into();
            }
            _ => {}
        }
        Ok(())
    }
    fn extend_cut(
        &mut self,
        cut: &Cut,
        offset: usize,
        items: &[mesh_protocol::project_view::Review],
        allowed: &impl Fn() -> bool,
    ) -> Result<(), Error> {
        let Role::Receiving(r) = &self.control()?.role else {
            return Err(Error::Invalid);
        };
        let mut next = r.items.len();
        if offset != next {
            return Ok(());
        }
        let tag = cut.tag();
        for part in items.chunks(ROW) {
            self.record(
                Step::Append {
                    tag: tag.clone(),
                    offset: next,
                    items: part.to_vec(),
                },
                allowed,
            )?;
            next += part.len();
        }
        if next == cut.leader.reviews && self.retained() && self.verify_pipe() {
            self.record(Step::Ready { tag }, allowed)?;
            self.message = "资料已备妥，尚无管理权".into();
        }
        Ok(())
    }
    // One side listens throughout both directions. A reply must echo this
    // actor's fresh challenge, in addition to HTTP authentication. Retrying
    // after a lost response resynchronizes with Hello, never with a decision.
    pub(super) fn exchange(
        &mut self,
        input: Option<Frame>,
        allowed: impl Fn() -> bool,
    ) -> Result<Option<Frame>, Error> {
        let pair = self.policy.pair.as_ref().ok_or(Error::Denied)?;
        if !pair.verified()
            || self.policy.link_disabled()
            || !allowed()
            || self.last_gate.blocked
            || !self.last_gate.start
        {
            return Err(Error::Denied);
        }
        let origin = pair.side == Side::Origin;
        let Some(frame) = input else {
            if origin {
                return Err(Error::Denied);
            }
            return self
                .outgoing(self.exchange.echo.is_none(), &allowed)
                .map(Some);
        };
        let c = self.control()?;
        if !frame.valid()
            || matches!(&frame.state, Statement::Recovery{report} if matches!(report.as_ref(),Report::Restricted{tag} if tag!=&frame.tip))
            || (!matches!(&frame.state, Statement::Hello {})
                && frame.dispatch.is_some() != c.dispatch.is_some())
            || frame.history != c.history
            || frame.side != c.side.peer()
            || (!c.recovery && matches!(frame.state, Statement::Recovery { .. }))
        {
            return Err(Error::Denied);
        }
        let fresh = self
            .exchange
            .challenge
            .take()
            .filter(|(n, t, _)| frame.echo.as_ref() == Some(n) && t.elapsed() < FRESH);
        self.exchange.echo = Some(frame.challenge);
        let Some((_, issued, sent_cut)) = fresh else {
            self.dispatch.disarm();
            return if origin {
                self.outgoing(true, &allowed).map(Some)
            } else {
                Err(Error::Changed)
            };
        };
        let hello = matches!(frame.state, Statement::Hello {});
        if !hello {
            let c = self.control()?;
            let same_tip = frame.tip == c.tip;
            let confirm = matches!((&c.role,&frame.state),
                (Role::Released(cut),Statement::Managing{..}) if frame.tip==cut.tag());
            let duplicate = matches!(&frame.state,Statement::Released{tag,..} if *tag==c.tip && matches!(c.role,Role::Managing));
            let conflicting_owners = matches!(
                (&c.role, &frame.state),
                (Role::Managing | Role::Frozen(_), Statement::Managing { .. })
            );
            if (!same_tip && !confirm && !duplicate) || conflicting_owners {
                self.exchange.reconciled = false;
                self.exchange.forget();
                self.dispatch.forget();
                return Err(Error::Changed);
            }
            if duplicate
                || (same_tip
                    && matches!(c.role, Role::Managing)
                    && matches!(&frame.state,Statement::Recovery{report} if matches!(report.as_ref(),Report::Observed{..})))
                || (same_tip
                    && matches!(
                        (&c.role, &frame.state),
                        (
                            Role::Managing,
                            Statement::Follower {}
                                | Statement::Reserved { .. }
                                | Statement::Lost { .. }
                        )
                    ))
            {
                self.exchange.reconciled = true;
            }
            self.exchange.seen = Some(Instant::now());
            if let Some(report) = frame.dispatch {
                self.restrict_delivery(&frame.state, &report);
                self.observe_tasks(&frame.state, *report, same_tip, issued, &allowed)?;
            }
            if confirm {
                self.record(Step::Confirm { tag: frame.tip }, &allowed)?;
                self.message = "对端已接手，本机为只读副本".into();
            } else if !duplicate {
                self.receive(&frame.state, sent_cut, &allowed)?;
            }
            self.exchange.remote = Some(frame.state);
        }
        if origin {
            self.outgoing(false, &allowed).map(Some)
        } else {
            Ok(None)
        }
    }
    pub(super) fn menu_stamp(&self) -> (bool, Option<Leader>, Option<Offer>, bool, bool, bool) {
        (
            self.connected(),
            self.remote_leader().cloned(),
            self.pending_offer().cloned(),
            self.waiting_for_cancel(),
            self.reconciled(),
            self.exchange.sees_follower(),
        )
    }
}
