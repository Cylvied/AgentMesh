//! One new ephemeral, tool-free subscription worker. Distinct from both the
//! empty management pipe and the general messaging adapter. No public prompt,
//! resume, approval, fallback, steer, queue or retry operation.
mod answer;
mod client;

use super::Admission;
use mesh_platform::project::SessionHome;
use mesh_protocol::{
    checklist::{Checklist, Summary},
    dispatch::CODEX_MODEL as MODEL,
};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

pub(super) trait Host: Send {
    fn fingerprint(&self) -> &str;
    fn available(&mut self) -> bool;
    fn run(self: Box<Self>, list: Checklist, permit: Ticket) -> Result<(String, Summary), ()>;
}

// Created only after both the project claim and the one-shot message
// transaction commit. A lost reply can never be used to construct a ticket.
pub(super) struct Ticket {
    pub guard: Admission,
    pub invoked: Arc<AtomicBool>,
    pub closed: Arc<AtomicBool>,
}
impl Ticket {
    fn valid(&self) -> bool {
        self.guard.active()
            && !self.closed.load(Ordering::SeqCst)
            && !self.invoked.load(Ordering::SeqCst)
    }

    // This is the last check before handing the single request to the pipe.
    pub(super) fn begin(self) -> Result<(), ()> {
        // Compare and close against the exact same flag used by the
        // coordinator when a stop or lost connection wins this race.
        if self.valid()
            && !self.guard.cancelled.load(Ordering::SeqCst)
            && !self.closed.swap(true, Ordering::SeqCst)
            && !self.invoked.swap(true, Ordering::SeqCst)
        {
            Ok(())
        } else {
            Err(())
        }
    }
}

pub(super) type Prepared = Result<Box<dyn Host>, &'static str>;
pub(super) fn prepare(home: SessionHome, permit: Admission) -> Prepared {
    client::start(home, permit)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn withdrawn_or_repeated_tickets_never_reach_the_client() {
        let invoked = Arc::new(AtomicBool::new(false));
        let closed = Arc::new(AtomicBool::new(false));
        let pass = |on| Ticket {
            closed: closed.clone(),
            invoked: invoked.clone(),
            guard: Admission {
                cancelled: Arc::default(),
                check: Box::new(move || on),
            },
        };
        assert!(pass(false).begin().is_err());
        let stale = pass(true);
        stale.guard.cancelled.store(true, Ordering::SeqCst);
        assert!(stale.begin().is_err());
        assert!(!invoked.load(Ordering::SeqCst));
        pass(true).begin().unwrap();
        assert!(pass(true).begin().is_err());
    }
}
