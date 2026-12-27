//! A bounded task for an opt-in pair. The register owns the durable right
//! to run once. The only runnable permit lives in memory, is sent on one
//! live exchange, and is never reconstructed from transport or WAL history.
use super::*;
use mesh_protocol::{
    dispatch::{Event, Ledger, Order, Phase, Report},
    handoff::Statement,
};
use mesh_store::project::handoff::Role;
use serde_json::{json, Value};

const FRESH: Duration = Duration::from_secs(6);

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum Decision {
    Issue(String),
    Accept(String),
    Permit(String),
    Cancel(String),
}

struct Window {
    gate: Gate,
    until: Instant,
    tag: String,
    observed: bool,
}

pub(super) struct Local {
    instance: String,
    peer: Option<Report>,
    pending: Option<Window>,
    // Set only on a challenge that this process issued after accepting.
    requested_by: Option<Gate>,
    // Volatile call counter, independent of the durable completion proof.
    pub(super) runs: usize,
}

impl Local {
    pub(super) fn new() -> Self {
        Self {
            instance: id(),
            peer: None,
            pending: None,
            requested_by: None,
            runs: 0,
        }
    }
    pub(super) fn worker_is(&self, order: &Order) -> bool {
        order.worker == self.instance
    }
    pub(super) fn retire(&mut self) {
        self.instance = id();
        self.disarm();
    }
    pub(super) fn disarm(&mut self) {
        self.pending = None;
        self.requested_by = None;
    }
    pub(super) fn forget(&mut self) {
        self.peer = None;
        self.disarm();
    }
}

impl<S: Seal> Controller<S> {
    fn ledger(&self) -> Option<&Ledger> {
        self.control().ok()?.dispatch.as_ref()
    }
    pub(super) fn list(&self) -> Result<&mesh_protocol::checklist::Checklist, Error> {
        self.policy
            .pair
            .as_ref()
            .and_then(|p| p.checklist.as_ref())
            .ok_or(Error::Denied)
    }
    pub(super) fn dispatch_stamp(&self) -> (Option<Report>, bool) {
        (self.dispatch.peer.clone(), self.dispatch.pending.is_some())
    }
    pub(super) fn expire_dispatch(&mut self, gate: Gate) -> bool {
        if self.dispatch.pending.as_ref().is_some_and(|p| {
            p.gate != gate
                || p.until <= Instant::now()
                || !self.current()
                || self.state().is_ok_and(|s| s.paused || !s.manages())
                || !self.connected()
        }) {
            self.dispatch.disarm();
            return true;
        }
        false
    }
    fn matched(&self) -> Option<&Report> {
        let input = &self.ledger()?.input;
        self.dispatch
            .peer
            .as_ref()
            .filter(|r| self.connected() && &r.ledger.input == input)
    }
    // There is no migration of a worker, a pending permission or its resources.
    // Both devices already hold the same, settled, immutable result at the cut.
    pub(super) fn task_handoff_ready(&self) -> bool {
        self.ledger().is_none_or(|d| {
            d.settled()
                && self
                    .matched()
                    .is_some_and(|r| !r.restricted && r.ledger == *d)
                && self
                    .control()
                    .is_ok_and(|c| !c.pending_stop && !c.peer_restricted)
        })
    }
    fn order_current(&self, order: &Order) -> bool {
        self.control().is_ok_and(|c| {
            c.tip == order.tip
                && c.history == order.history
                && c.side == order.from
                && !c.pending_stop
                && !c.peer_restricted
        }) && self
            .state()
            .is_ok_and(|s| s.manages() && !s.paused && s.leader().as_ref() == Some(&order.leader))
            && self.current()
            && self.reconciled()
    }
    fn decision(&self) -> Option<Decision> {
        let c = self.control().ok()?;
        let s = self.state().ok()?;
        let d = c.dispatch.as_ref()?;
        let peer = self.matched()?;
        if c.peer_restricted
            || c.pending_stop
            || peer.restricted
            || self.preparing
            || self.candidate_until.is_some()
        {
            return None;
        }
        match (&c.role, &self.exchange.remote, &d.work, &peer.ledger.work) {
            (Role::Managing, Some(Statement::Follower {}), None, None)
                if s.manages()
                    && !s.paused
                    && self.current()
                    && self.reconciled()
                    && (!d.input.codex || c.side == mesh_protocol::handoff::Side::Origin) =>
            {
                Some(Decision::Issue(peer.instance.clone()))
            }
            (
                Role::Follower,
                Some(Statement::Managing {
                    leader: Some(leader),
                    ..
                }),
                Some(w),
                Some(other),
            ) if w == other
                && w.phase == Phase::Offered
                && !c.engaged
                && (!d.input.codex
                    || self.delivery.as_ref().is_some_and(|d| d.launch.is_some()))
                && w.order.from == c.side.peer()
                && w.order.worker == self.dispatch.instance
                && w.order.tip == c.tip
                && &w.order.leader == leader
                && !leader.paused =>
            {
                Some(Decision::Accept(w.order.tag()))
            }
            (Role::Managing, Some(Statement::Follower {}), Some(w), Some(other))
                if w == other
                    && w.phase == Phase::Accepted
                    && w.order.worker == peer.instance
                    && self.order_current(&w.order) =>
            {
                Some(Decision::Permit(w.order.tag()))
            }
            _ => None,
        }
    }
    fn cancel_decision(&self) -> Option<Decision> {
        let c = self.control().ok()?;
        let w = c.dispatch.as_ref()?.work.as_ref()?;
        (matches!(c.role, Role::Managing)
            && c.side == w.order.from
            && !c.peer_restricted
            && matches!(w.phase, Phase::Offered | Phase::Accepted))
        .then(|| Decision::Cancel(w.order.tag()))
    }

    // The local write checkpoint and the final database transaction both run
    // the gate. No transport, vendor RPC, or checklist computation in the tx.
    pub(super) fn task_write(
        &mut self,
        operation: String,
        event: Event,
        allowed: &impl Fn() -> bool,
    ) -> Result<(), Error> {
        let gate = self.last_gate;
        let policy = &self.policy;
        let pair = policy
            .pair
            .as_ref()
            .filter(|p| p.grant.dispatch())
            .ok_or(Error::Denied)?;
        let expected = self.state()?.version.clone();
        let needs_owner = matches!(event, Event::Issue { .. } | Event::Permit { .. });
        let stop = matches!(event, Event::Cancel { .. } | Event::PeerRestricted { .. });
        let observed = matches!(event, Event::Return { .. } | Event::PermitSeen { .. });
        let connection = &self.exchange;
        let live = &mut self.live;
        let label = event.label();
        let result = self.journal.commit(
            Record {
                operation,
                expected,
                change: Change::Dispatch {
                    event: Box::new(event),
                },
            },
            || {
                let now = policy.gate();
                if stop || observed {
                    // Record a restriction or observed fact even if the
                    // connection or timed request is gone. Never start new work here.
                    return now.is_some();
                }
                now == Some(gate)
                    && gate.start
                    && !gate.blocked
                    && pair.verified()
                    && connection.online()
                    && !policy.link_disabled()
                    && (!needs_owner || live.as_mut().is_some_and(|v| v.alive()))
                    && allowed()
            },
        )?;
        if result.action != label {
            return Err(Error::Changed);
        }
        Ok(())
    }

    pub(super) fn dispatch_click(
        &mut self,
        c: Choice,
        allowed: &impl Fn() -> bool,
    ) -> Result<(), Error> {
        let Action::Task(decision) = c.action else {
            return Err(Error::Denied);
        };
        if self.state()?.version != c.version {
            return Err(Error::Changed);
        }
        if let Decision::Cancel(tag) = &decision {
            if self.cancel_decision().as_ref() != Some(&decision) {
                return Err(Error::Changed);
            }
            self.dispatch.disarm();
            self.task_write(c.operation, Event::Cancel { tag: tag.clone() }, allowed)?;
            self.message = "本轮已取消，未放行开工".into();
            return Ok(());
        }
        if self.last_gate != c.gate
            || !allowed()
            || self.policy.gate() != Some(c.gate)
            || c.gate.blocked
            || !c.gate.start
            || self.decision().as_ref() != Some(&decision)
        {
            return Err(Error::Changed);
        }
        if !matches!(decision, Decision::Accept(_))
            && (!self.verify_pipe() || self.decision().as_ref() != Some(&decision))
        {
            return Err(Error::Changed);
        }
        let event = match decision {
            Decision::Issue(worker) => {
                let ctrl = self.control()?;
                Event::Issue {
                    order: Order {
                        history: ctrl.history.clone(),
                        tip: ctrl.tip.clone(),
                        from: ctrl.side,
                        leader: self.state()?.leader().ok_or(Error::Denied)?,
                        task: id(),
                        run: id(),
                        action: id(),
                        worker,
                        input: self.ledger().ok_or(Error::Denied)?.input.clone(),
                    },
                }
            }
            Decision::Accept(tag) if self.ledger().is_some_and(|d| d.input.codex) => {
                Event::Engage { tag }
            }
            Decision::Accept(tag) => Event::Accept { tag },
            Decision::Permit(tag) => Event::Permit { tag },
            Decision::Cancel(_) => unreachable!(),
        };
        let permission = if let Event::Permit { tag } = &event {
            Some(tag.clone())
        } else {
            None
        };
        let engage = matches!(&event, Event::Engage { .. });
        self.task_write(c.operation, event, allowed)?;
        if engage {
            self.prepare_delivery(allowed)?;
        }
        if let Some(tag) = permission {
            // Consume on the very next fresh matching exchange. Timeouts
            // and restarts leave Permitted uncertain, never a second permit.
            self.dispatch.pending = Some(Window {
                gate: c.gate,
                until: Instant::now() + FRESH,
                tag,
                observed: false,
            });
        }
        self.message.clear();
        Ok(())
    }

    pub(super) fn task_report(
        &mut self,
        state: &Statement,
        echo: Option<String>,
        allowed: &impl Fn() -> bool,
    ) -> Result<Option<Box<Report>>, Error> {
        self.dispatch.requested_by = None;
        let Some(d) = self.ledger().cloned() else {
            return Ok(None);
        };
        if matches!(state, Statement::Hello {}) {
            return Ok(None);
        }
        let c = self.control()?;
        let restricted = c.pending_stop || c.peer_restricted;
        let mut report = Report {
            instance: self.dispatch.instance.clone(),
            ledger: d,
            restricted,
            go_for: None,
        };
        if let Some(w) = &report.ledger.work {
            if w.phase == Phase::Accepted
                && w.order.worker == self.dispatch.instance
                && (!w.order.input.codex || self.delivery.as_ref().is_some_and(|d| d.ready()))
                && !restricted
                && matches!(state, Statement::Follower {})
            {
                self.dispatch.requested_by = Some(self.last_gate);
            }
            if self.dispatch.pending.as_ref().is_some_and(|v| v.observed) {
                let window = self.dispatch.pending.take().ok_or(Error::Invalid)?;
                if w.phase == Phase::Permitted
                    && window.tag == w.order.tag()
                    && matches!(state,Statement::Managing{leader:Some(leader),..} if leader==&w.order.leader)
                    && self.order_current(&w.order)
                    && self.verify_pipe()
                    && self.last_gate == window.gate
                    && self.policy.gate() == Some(window.gate)
                    && window.until > Instant::now()
                    && !restricted
                    && self.connected()
                    && allowed()
                {
                    report.go_for = echo;
                }
            }
        }
        Ok(Some(Box::new(report)))
    }

    pub(super) fn observe_tasks(
        &mut self,
        state: &Statement,
        mut report: Report,
        same_tip: bool,
        issued: Instant,
        allowed: &impl Fn() -> bool,
    ) -> Result<(), Error> {
        let d = self.ledger().ok_or(Error::Denied)?;
        let c = self.control()?;
        let go = report.go_for.take().is_some();
        let restricted = c.pending_stop || c.peer_restricted;
        let matched = d.input == report.ledger.input;
        let aligned = d == &report.ledger && d.settled();
        let tag = c.tip.clone();
        let remember_restriction = report.restricted && !c.peer_restricted && same_tip;
        let transfer = !matches!(state, Statement::Managing { .. } | Statement::Follower {});
        let local_worker = matches!(c.role, Role::Follower);
        let manager = matches!(c.role, Role::Managing);
        let requested = self.dispatch.requested_by.take();
        if remember_restriction {
            self.dispatch.disarm();
            self.exchange.reconciled = false;
            self.exchange.drop_release();
            if self.candidate_until.is_some() {
                self.drop_live()
            }
            self.task_write(id(), Event::PeerRestricted { tag }, allowed)?;
        }
        // Restrictions prohibit new work. A previous permission may be
        // recorded as a fact only, just like an existing return or cancellation.
        let blocked = restricted || report.restricted;
        let fact = report.ledger.work.as_ref().is_some_and(|w| {
            matches!(
                w.phase,
                Phase::Permitted | Phase::Returned | Phase::Pending | Phase::Cancelled
            )
        });
        if (blocked && !fact) || !matched || !same_tip || transfer {
            self.dispatch.disarm();
            self.dispatch.peer = Some(report);
            // Confirmation/removal of a released cut never imports new work.
            // Even an otherwise valid handoff must carry the same task digest.
            if (!same_tip || transfer) && !aligned {
                return Err(Error::Changed);
            }
            return Ok(());
        }
        // Never cache the transient go signal. A stale poll or an accepted
        // receipt may confirm the action number but cannot recreate it.
        self.dispatch.peer = Some(report.clone());
        let Some(remote) = report.ledger.work else {
            return Ok(());
        };
        let order = &remote.order;
        let c = self.control()?;
        if order.tip != c.tip || order.history != c.history {
            return Ok(());
        }
        let local = self.ledger().and_then(|d| d.work.as_ref());
        if local.is_some_and(|w| w.order != *order) {
            return Err(Error::Changed);
        }
        let phase = local.map(|w| w.phase);
        let tag = order.tag();
        if local_worker && c.side.peer() == order.from {
            let Statement::Managing { leader, .. } = state else {
                return Ok(());
            };
            let worker = order.worker == self.dispatch.instance;
            let live = worker && leader.as_ref() == Some(&order.leader);
            match (phase, remote.phase) {
                (None, Phase::Offered) if live => {
                    self.task_write(
                        id(),
                        Event::Receive {
                            order: remote.order,
                        },
                        allowed,
                    )?;
                }
                (None | Some(Phase::Offered | Phase::Accepted), Phase::Cancelled) => {
                    self.task_write(
                        id(),
                        Event::Cancelled {
                            order: remote.order,
                        },
                        allowed,
                    )?;
                }
                (Some(Phase::Accepted), Phase::Permitted) => {
                    // The poller may report permission one exchange before it
                    // has a fresh worker challenge. Persist that observation,
                    // never its echo. Only the actual, live signal can claim.
                    let outcome = if !blocked && live && go && requested == Some(self.last_gate) {
                        self.claim(tag.clone(), issued, allowed)
                    } else {
                        Ok(())
                    };
                    if !self.control()?.permit_seen
                        && self
                            .ledger()
                            .and_then(|d| d.work.as_ref())
                            .is_some_and(|w| w.phase == Phase::Accepted)
                    {
                        self.task_write(id(), Event::PermitSeen { tag }, allowed)?;
                    }
                    outcome?;
                }
                (Some(Phase::Returned), Phase::Pending)
                    if local.is_some_and(|w| w.result == remote.result) =>
                {
                    self.task_write(id(), Event::Mirror { tag }, allowed)?;
                }
                _ => {}
            }
        } else if manager && order.from == c.side && matches!(state, Statement::Follower {}) {
            let worker = report.instance == order.worker;
            match (phase, remote.phase) {
                (Some(Phase::Offered), Phase::Accepted) if worker && self.order_current(order) => {
                    self.task_write(id(), Event::Acknowledged { tag }, allowed)?;
                }
                (Some(Phase::Permitted), Phase::Accepted) => {
                    if worker && self.order_current(order) && allowed() {
                        if let Some(window) = &mut self.dispatch.pending {
                            window.observed = true;
                        }
                    } else {
                        self.dispatch.disarm()
                    }
                }
                (Some(Phase::Permitted), Phase::Returned) => {
                    // The sealed returning record survives loss of the original
                    // process. Validate the result independently before queuing.
                    self.dispatch.disarm();
                    let result = remote.result.ok_or(Error::Denied)?;
                    if !self.list()?.verifies(&result) {
                        return Err(Error::Denied);
                    }
                    self.task_write(id(), Event::Review { tag, result }, allowed)?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    // The only invocation point. The once-only claim is committed first.
    // A crash after it leaves an unknown outcome and cannot retrigger run().
    fn claim(
        &mut self,
        tag: String,
        issued: Instant,
        allowed: &impl Fn() -> bool,
    ) -> Result<(), Error> {
        let fresh = || issued.elapsed() < FRESH && allowed();
        self.task_write(id(), Event::Claim { tag: tag.clone() }, &fresh)?;
        if !self.connected() || self.policy.gate() != Some(self.last_gate) || !fresh() {
            return Err(Error::Changed);
        }
        if self.dispatch.runs != 0 {
            return Err(Error::Invalid);
        }
        if self.ledger().is_some_and(|d| d.input.codex) {
            return self.release_delivery(issued + FRESH, &fresh);
        }
        self.dispatch.runs += 1;
        let result = self.list()?.run();
        self.task_write(id(), Event::Return { tag, result }, allowed)
    }

    fn uncertain(&self) -> bool {
        self.ledger()
            .and_then(|d| d.work.as_ref())
            .is_some_and(|w| match w.phase {
                Phase::Permitted => self.dispatch.pending.is_none(),
                Phase::Claimed => true,
                Phase::Accepted => self.control().is_ok_and(|c| c.permit_seen),
                _ => false,
            })
    }

    pub(super) fn dispatch_status(&self) -> Option<Value> {
        let ledger = self.ledger()?;
        let ctrl = self.control().ok()?;
        let work = ledger.work.as_ref();
        let phase = work.map_or_else(|| json!("idle"), |w| json!(w.phase));
        // The status counts completed executions on this device, not starts
        // inferred from a receipt. A claimed but unreported action is unknown.
        let executions = match work {
            Some(w) if w.phase == Phase::Claimed => Value::Null,
            Some(w) if w.result.is_some() && w.order.from != ctrl.side => json!(1),
            _ => json!(0),
        };
        let mut status = json!({
            "phase":phase, "executions":executions, "uncertain":self.uncertain(),
            "runs_since_start":self.dispatch.runs,
            "matched":self.matched().is_some(), "count":ledger.input.count,
            "input":&ledger.input.digest[..8],
            "pending":usize::from(work.is_some_and(|w|w.phase==Phase::Pending)),
            "task":work.map(|w|&w.order.task[..8]),
            "run":work.map(|w|&w.order.run[..8]),
            "owner_term":work.map(|w|w.order.leader.term),
            "result":work.and_then(|w|w.result),
            "restricted":ctrl.pending_stop||ctrl.peer_restricted,
            "handoff_ready":self.task_handoff_ready(),
        });
        if ledger.input.codex {
            let d = self.delivery.as_ref();
            let record = d.and_then(|d| d.status());
            status["executor"] = json!("codex");
            status["model"] = json!(mesh_protocol::dispatch::CODEX_MODEL);
            status["action"] = json!(work.map(|w| &w.order.action[..8]));
            status["model_turn_limit"] = json!(1);
            if let Some(d) = d {
                status["runs_since_start"] = json!(d.calls());
                status["engaged"] = json!(ctrl.engaged);
                status["worker_stage"] = json!(if d.preparing() {
                    "preparing"
                } else if d.ready() {
                    "ready"
                } else if d.running() {
                    "in_flight"
                } else if record.is_some_and(|r| r.result.is_some()) {
                    "completed"
                } else if record.is_some_and(|r| r.claimed) {
                    "unknown"
                } else if ctrl.engaged {
                    "stopped"
                } else {
                    "idle"
                });
                status["delivery_id"] = json!(record.map(|r| &r.message[..8]));
                status["delivery_claimed"] = json!(record.is_some_and(|r| r.claimed));
                status["turn_confirmed"] = json!(record.is_some_and(|r| r.turn.is_some()));
            }
        }
        Some(status)
    }

    pub(super) fn dispatch_menu(
        &self,
        panel: &mut Panel,
        active: bool,
        add: &mut impl FnMut(&mut Panel, String, Action),
    ) {
        let Some(d) = self.ledger() else { return };
        let Some(pair) = &self.policy.pair else {
            return;
        };
        let peer = pair.peer();
        let input = &d.input.digest[..8];
        let count = d.input.count;
        let model = d.input.codex;
        if model {
            panel.info(format!(
                "Codex · 清单 #{input} · {count} 项 · 订阅最多 1 回合"
            ));
            panel.info(format!(
                "{} · 仅合成数字 · 不执行工具",
                mesh_protocol::dispatch::CODEX_MODEL
            ));
        } else {
            panel.info(format!("只读核对 · 清单 #{input} · {count} 项 · 0 回合"));
        }
        if self.connected() && self.matched().is_none() {
            panel.info("清单不一致，已停止派工和交接");
        }
        if let Some(w) = &d.work {
            let manager = pair.side == w.order.from;
            let task = &w.order.task[..8];
            let stage = match w.phase {
                Phase::Offered if self.delivery.as_ref().is_some_and(|d| d.preparing()) => {
                    "已承接，正在核实新会话和额度，尚未开工"
                }
                Phase::Offered if self.control().is_ok_and(|c| c.engaged) => {
                    "未能准备执行会话，请由主控端取消本轮"
                }
                Phase::Offered if manager => "已派发，等待对端承接",
                Phase::Offered => "待本机承接，还未开工",
                Phase::Accepted if self.uncertain() => "对端已放行，本机未领取，结果待核实",
                Phase::Accepted if !manager && self.matched().is_none() => "已承接，开工状态待核实",
                Phase::Accepted => "已承接，等主控端确认开工",
                Phase::Permitted if self.dispatch.pending.is_some() => "正在核实本次开工",
                Phase::Claimed
                    if self
                        .delivery
                        .as_ref()
                        .is_some_and(|d| d.running() && d.calls() == 0) =>
                {
                    "正在复核开工许可和订阅额度"
                }
                Phase::Claimed if self.delivery.as_ref().is_some_and(|d| d.running()) => {
                    "已提交 Codex，等待核对结果"
                }
                Phase::Permitted
                    if model
                        && self.matched().is_some_and(|r| {
                            r.ledger
                                .work
                                .as_ref()
                                .is_some_and(|w| w.phase == Phase::Claimed)
                        }) =>
                {
                    "对端已领取，结果待核实，不会自动重试"
                }
                Phase::Permitted | Phase::Claimed => "执行结果待核实，不会自动重试",
                Phase::Returned => "已完成，等对端核对回交",
                Phase::Pending => "已回交 · 待验收 1",
                Phase::Cancelled => "已取消，未开工",
            };
            panel.info(format!("任务 #{task} · {stage}"));
            if let Some(r) = w.result {
                panel.info(format!(
                    "去重 {} 项 · 合计 {} · 平方和 {}",
                    r.distinct, r.sum, r.sum_squares
                ));
            } else if !self.uncertain() && matches!(w.phase, Phase::Offered | Phase::Accepted) {
                let same = if manager {
                    self.matched().is_none_or(|r| r.instance == w.order.worker)
                } else {
                    self.dispatch.instance == w.order.worker
                };
                if !self.connected() {
                    panel.info("连接未核实，暂不能开工");
                } else if !same {
                    panel.info("执行器已重开，原单须由主控端取消");
                } else if !manager && self.remote_leader().is_some_and(|l| l.paused) {
                    panel.info("主控端已暂停，暂不能开工");
                } else if manager
                    && self.state().is_ok_and(|s| !s.paused)
                    && !self.order_current(&w.order)
                {
                    panel.info("主控或基线已变化，原任务只能取消");
                }
            }
        }
        if !active {
            return;
        }
        if let Some(choice) = self.decision() {
            let name = match &choice {
                Decision::Issue(_) if model => format!("派发 Codex 核对给 {peer}"),
                Decision::Accept(_) if model => "承接并准备新 Codex 会话（暂不开工）".into(),
                Decision::Permit(_) if model => format!("确认开工 · {peer} Codex 仅 1 回合"),
                Decision::Issue(_) => format!("派发清单核对给 {peer}"),
                Decision::Accept(_) => "承接清单核对（暂不开工）".into(),
                Decision::Permit(_) => format!("开工核对 · 仅 {peer} 本次执行"),
                Decision::Cancel(_) => return,
            };
            add(panel, name, Action::Task(choice));
        }
        if let Some(cancel) = self.cancel_decision() {
            add(
                panel,
                "取消本轮任务（仅限开工前）".into(),
                Action::Task(cancel),
            );
        }
    }
}
