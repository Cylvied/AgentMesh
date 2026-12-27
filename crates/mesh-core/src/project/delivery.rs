//! The partner's communication receipt and the account journal have different
//! lifetimes. A reserved receipt cannot start work. A completed one can only
//! repair the return for its original, already claimed action.
use super::*;
use mesh_platform::project_view::DeliveryFile;
use mesh_protocol::{
    checklist::Summary,
    dispatch::{Event, Order, Phase, Report, Work},
    handoff::{Side, Statement},
};
use mesh_store::{
    delivery::{Outbox, Status},
    project::handoff::Role,
};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::{self, Receiver},
};
use worker::{Host, Prepared, Ticket};

pub(super) type Start = Arc<dyn Fn(Admission) -> Prepared + Send + Sync>;
type Outcome = Result<(String, Summary), ()>;

// A slow vendor cannot occupy the coordinator or any of its database locks.
// Cancellation stops the monitor, which owns the child and kills only that
// child. Losing this job never puts an item back in an execution queue.
struct Job<T> {
    result: Receiver<T>,
    stop: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}
impl<T: Send + 'static> Job<T> {
    fn start(run: impl FnOnce(Arc<AtomicBool>) -> T + Send + 'static) -> Result<Self, Error> {
        let (tx, result) = mpsc::sync_channel(1);
        let stop = Arc::new(AtomicBool::new(false));
        let cancel = stop.clone();
        let handle = std::thread::Builder::new()
            .name("mesh-checklist-worker".into())
            .spawn(move || {
                let _ = tx.try_send(run(cancel));
            })
            .map_err(|_| Error::Uncertain)?;
        Ok(Self {
            result,
            stop,
            handle: Some(handle),
        })
    }
    fn poll(&self) -> Result<Option<T>, Error> {
        match self.result.try_recv() {
            Ok(value) => Ok(Some(value)),
            Err(mpsc::TryRecvError::Empty) => Ok(None),
            Err(_) => Err(Error::Uncertain),
        }
    }
}
impl<T> Drop for Job<T> {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

pub(super) struct Delivery {
    preparing: Option<Job<Prepared>>,
    ready: Option<Box<dyn Host>>,
    flight: Option<Job<Outcome>>,
    withdrawn: Arc<AtomicBool>,
    invoked: Arc<AtomicBool>,
    pub(super) launch: Option<Start>,
    pub(super) enabled: Arc<dyn Fn() -> bool + Send + Sync>,
    pub(super) permission: String,
    file: DeliveryFile,
    db: Outbox,
    status: Option<Status>,
}

fn receipt(order: &Order, status: &Status) -> String {
    label(&format!(
        "bound-model-v4/{}/{}/{}",
        order.tag(),
        status.message,
        status.host
    ))
}

impl Drop for Delivery {
    fn drop(&mut self) {
        self.withdraw();
    }
}

impl Delivery {
    pub(super) fn open(
        data: &Path,
        history: &str,
        permission: &str,
        old: Option<&State>,
    ) -> Result<Self, Error> {
        let file = if old.is_some() {
            DeliveryFile::open(data)
        } else {
            DeliveryFile::create(data)
        }
        .map_err(|_| Error::Invalid)?;
        let permission = label(&format!("delivery-v4/{permission}/{}", file.pin()));
        if let Some(s) = old {
            let c = s.control.as_ref().ok_or(Error::Denied)?;
            if c.permission != permission
                || c.history != history
                || c.side != Side::Partner
                || !c.dispatch.as_ref().is_some_and(|l| l.input.codex)
            {
                return Err(Error::Denied);
            }
        }
        file.check().map_err(|_| Error::Invalid)?;
        let db = if old.is_some() {
            Outbox::open
        } else {
            Outbox::create
        }(file.path(), history, file.pin())?;
        file.check().map_err(|_| Error::Invalid)?;
        Ok(Self {
            file,
            db,
            permission,
            preparing: None,
            ready: None,
            flight: None,
            withdrawn: Arc::default(),
            invoked: Arc::default(),
            status: None,
            launch: None,
            enabled: Arc::new(|| true),
        })
    }
    fn check(&self) -> Result<(), Error> {
        self.file.check().map_err(|_| Error::Invalid)
    }
    pub(super) fn preparing(&self) -> bool {
        self.preparing.is_some()
    }
    pub(super) fn ready(&self) -> bool {
        self.ready.is_some()
    }
    pub(super) fn running(&self) -> bool {
        self.flight.is_some()
    }
    pub(super) fn status(&self) -> Option<&Status> {
        self.status.as_ref()
    }
    pub(super) fn calls(&self) -> usize {
        usize::from(self.invoked.load(Ordering::SeqCst))
    }
    // Invalidate only permission to make a future write to the host. A
    // response already on its way back must still be collected and recorded.
    pub(super) fn withdraw(&self) {
        self.withdrawn.store(true, Ordering::SeqCst);
    }
    fn guard(
        &self,
        policy: Policy,
        gate: Gate,
        expires: Option<Instant>,
    ) -> Box<dyn Fn() -> bool + Send> {
        let enabled = self.enabled.clone();
        let file = self.file.clone();
        let withdrawn = self.withdrawn.clone();
        Box::new(move || {
            policy.gate() == Some(gate)
                && gate.start
                && !gate.blocked
                && !policy.link_disabled()
                && policy
                    .pair
                    .as_ref()
                    .is_some_and(|p| p.verified() && p.grant.codex() && p.side == Side::Partner)
                && file.check().is_ok()
                && enabled()
                && !withdrawn.load(Ordering::SeqCst)
                && expires.is_none_or(|t| Instant::now() < t)
        })
    }
}

impl<S: Seal> Controller<S> {
    fn worker_order(&self) -> Result<&Work, Error> {
        self.control()?
            .dispatch
            .as_ref()
            .and_then(|l| l.work.as_ref())
            .filter(|w| w.order.input.codex && w.order.from == Side::Origin)
            .ok_or(Error::Denied)
    }

    // Close the shared admission before a fresh stop can block on a journal
    // write. Never join here: an already-sent turn may still have a result.
    pub(super) fn restrict_delivery(&self, state: &Statement, report: &Report) {
        let Some(d) = self
            .delivery
            .as_ref()
            .filter(|d| d.preparing() || d.ready() || d.running())
        else {
            return;
        };
        let current = self.worker_order().is_ok_and(|w| {
            matches!(state, Statement::Managing { leader: Some(l), .. } if l == &w.order.leader)
                && report.ledger.work.as_ref().is_some_and(|remote| {
                    remote.order == w.order
                        && matches!(
                            remote.phase,
                            Phase::Offered | Phase::Accepted | Phase::Permitted
                        )
                })
        });
        if report.restricted || !current {
            d.withdraw();
        }
    }

    fn eligible_worker(&self) -> bool {
        let Ok(c) = self.control() else { return false };
        let Ok(w) = self.worker_order() else {
            return false;
        };
        c.side == Side::Partner
            && c.engaged
            && matches!(w.phase, Phase::Offered | Phase::Accepted | Phase::Claimed)
            && !c.peer_restricted
            && !c.pending_stop
            && matches!(c.role, Role::Follower)
            && self.connected()
            && self.dispatch.worker_is(&w.order)
            && w.order.tip == c.tip
            && matches!(&self.exchange.remote,Some(Statement::Managing{leader:Some(l),..}) if l==&w.order.leader)
    }

    // Reopening a process never recreates the preparation, ticket or host.
    // A result must satisfy both projections, including this machine's
    // binding receipt and an independent recomputation against the frozen file.
    pub(super) fn reconcile_delivery(&mut self) -> Result<(), Error> {
        if self.delivery.is_none() {
            return Ok(());
        }
        let ctrl = self.control()?;
        let Some(work) = ctrl
            .dispatch
            .as_ref()
            .and_then(|d| d.work.as_ref())
            .cloned()
        else {
            return Ok(());
        };
        let d = self.delivery.as_ref().ok_or(Error::Invalid)?;
        d.check()?;
        let status = d.db.status(&work.order)?;
        if let Some(bound) = ctrl.delivery.as_ref() {
            let record = status.as_ref().ok_or(Error::Invalid)?;
            if &receipt(&work.order, record) != bound {
                return Err(Error::Invalid);
            }
        } else if !matches!(work.phase, Phase::Offered | Phase::Cancelled) {
            return Err(Error::Invalid);
        }
        let result = status.as_ref().and_then(|s| s.result);
        if status.as_ref().is_some_and(|s| s.claimed)
            && !matches!(
                work.phase,
                Phase::Claimed | Phase::Returned | Phase::Pending
            )
        {
            return Err(Error::Invalid);
        }
        if let Some(value) = result {
            if !self.list()?.verifies(&value) || status.as_ref().is_none_or(|s| s.turn.is_none()) {
                return Err(Error::Invalid);
            }
        }
        if work.result.is_some() && work.result != result {
            return Err(Error::Invalid);
        }
        self.delivery.as_mut().ok_or(Error::Invalid)?.status = status;
        if let (Phase::Claimed, Some(result)) = (work.phase, result) {
            let tag = work.order.tag();
            self.task_write(id(), Event::Return { tag, result }, &|| true)?;
        }
        Ok(())
    }

    // Only a fresh native acceptance reaches this method.
    pub(super) fn prepare_delivery(&mut self, allowed: &impl Fn() -> bool) -> Result<(), Error> {
        if !allowed() || !self.eligible_worker() || self.worker_order()?.phase != Phase::Offered {
            return Err(Error::Changed);
        }
        let d = self.delivery.as_mut().ok_or(Error::Denied)?;
        let launch = d.launch.clone().ok_or(Error::Denied)?;
        if d.preparing() || d.ready() || d.running() || d.status.is_some() {
            return Err(Error::Denied);
        }
        let check = d.guard(self.policy.clone(), self.last_gate, None);
        d.preparing = Some(Job::start(move |cancelled| {
            launch(Admission { cancelled, check })
        })?);
        Ok(())
    }

    // Dispatch::claim has already committed the journal claim. A second
    // one-shot transition must commit in the communication database too.
    pub(super) fn release_delivery(
        &mut self,
        expires: Instant,
        allowed: &impl Fn() -> bool,
    ) -> Result<(), Error> {
        let work = self.worker_order()?.clone();
        if !self.eligible_worker() || work.phase != Phase::Claimed {
            return Err(Error::Changed);
        }
        let order = work.order;
        let list = self.list()?.clone();
        let binding = self.control()?.delivery.clone().ok_or(Error::Invalid)?;
        let d = self.delivery.as_mut().ok_or(Error::Denied)?;
        let mut host = d.ready.take().ok_or(Error::Denied)?;
        d.check()?;
        let record = d.db.status(&order)?.ok_or(Error::Invalid)?;
        if record.claimed
            || receipt(&order, &record) != binding
            || host.fingerprint() != record.host
            || !host.available()
            || d.running()
            || d.calls() != 0
            || !allowed()
        {
            return Err(Error::Changed);
        }
        let check = d.guard(self.policy.clone(), self.last_gate, Some(expires));
        d.db.claim(&order, &record.host, || check() && allowed())?;
        d.check()?;
        d.status = d.db.status(&order)?;
        if !check() || !allowed() || !host.available() {
            return Err(Error::Changed);
        }
        let invoked = d.invoked.clone();
        let closed = d.withdrawn.clone();
        d.flight = Some(Job::start(move |cancelled| {
            host.run(
                list,
                Ticket {
                    guard: Admission { cancelled, check },
                    invoked,
                    closed,
                },
            )
        })?);
        Ok(())
    }

    fn bind_delivery(&mut self, mut host: Box<dyn Host>) -> Result<(), Error> {
        let order = self.worker_order()?.order.clone();
        if !self.eligible_worker() || !host.available() {
            return Err(Error::Changed);
        }
        let d = self.delivery.as_mut().ok_or(Error::Denied)?;
        d.check()?;
        d.db.reserve(&order, host.fingerprint())?;
        d.check()?;
        let record = d.db.status(&order)?.ok_or(Error::Invalid)?;
        if record.claimed || record.host != host.fingerprint() {
            return Err(Error::Invalid);
        }
        let bound = receipt(&order, &record);
        let active = d.guard(self.policy.clone(), self.last_gate, None);
        self.task_write(
            id(),
            Event::Bound {
                tag: order.tag(),
                receipt: bound,
            },
            &active,
        )?;
        let d = self.delivery.as_mut().ok_or(Error::Invalid)?;
        d.status = Some(record);
        d.ready = Some(host);
        self.message.clear();
        Ok(())
    }
    fn finish_delivery(&mut self, outcome: Outcome) -> Result<(), Error> {
        let Ok((turn, result)) = outcome else {
            self.message = "未核实完整结果，保留原回执，不再发送".into();
            return Ok(());
        };
        if !self.list()?.verifies(&result) {
            self.message = "回传数字与清单不符，未生成待验收".into();
            return Ok(());
        }
        let work = self.worker_order()?.clone();
        if work.phase != Phase::Claimed {
            return Err(Error::Invalid);
        }
        let d = self.delivery.as_mut().ok_or(Error::Invalid)?;
        if d.calls() != 1 {
            return Err(Error::Invalid);
        }
        let record = d.status().ok_or(Error::Invalid)?;
        let host = record.host.clone();
        d.check()?;
        d.db.complete(&work.order, &host, &turn, result)?;
        d.check()?;
        self.dispatch.runs = d.calls();
        self.reconcile_delivery()?;
        self.message.clear();
        Ok(())
    }
    pub(super) fn refresh_delivery(&mut self) -> Result<bool, Error> {
        let Some(d) = &self.delivery else {
            return Ok(false);
        };
        d.check()?;
        let mut changed = false;
        if self.dispatch.runs != d.calls() {
            self.dispatch.runs = d.calls();
            changed = true;
        }
        if let Some(job) = &d.flight {
            // The actor can withdraw a ticket while the worker is rechecking
            // its account. Once invoked, collect a reply even while offline.
            if !self.eligible_worker() || !(d.enabled)() {
                d.withdraw();
            }
            if let Some(outcome) = job.poll()? {
                self.delivery.as_mut().ok_or(Error::Invalid)?.flight = None;
                self.finish_delivery(outcome)?;
                return Ok(true);
            }
            return Ok(changed);
        }
        if !d.preparing() && !d.ready() {
            return Ok(changed);
        }
        let stopped = d.withdrawn.load(Ordering::SeqCst)
            || !(d.enabled)()
            || !self.eligible_worker()
            || !self
                .worker_order()
                .is_ok_and(|w| matches!(w.phase, Phase::Offered | Phase::Accepted));
        let d = self.delivery.as_mut().ok_or(Error::Invalid)?;
        if stopped || d.ready.as_mut().is_some_and(|h| !h.available()) {
            d.withdraw();
            d.preparing = None;
            d.ready = None;
            self.dispatch.retire();
            self.message = "执行会话已关闭，未发送任务，请到主控端核实".into();
            return Ok(true);
        }
        if let Some(pending) = d.preparing.as_ref() {
            if let Some(outcome) = pending.poll()? {
                d.preparing = None;
                match outcome {
                    Ok(host) => self.bind_delivery(host)?,
                    Err(reason) => {
                        self.dispatch.retire();
                        self.message = reason.into();
                    }
                }
                return Ok(true);
            }
        }
        Ok(changed)
    }
}
