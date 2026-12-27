//! One immutable, read-only checklist job per expressly enrolled V3 or V4 project.
//! A report is a bounded fact about one side, never a WAL mutation, a script,
//! credentials or a vendor session. Only a live echo may carry a start signal.
use crate::{
    checklist::{Checklist, Summary},
    handoff::{Leader, Side},
    project::valid_id,
    project_view::digest,
    sha256_hex,
};
use serde::{Deserialize, Serialize};

pub const VERSION: u16 = 3;
pub const SCOPE: &str = "online-management-pause-reviews-checklist-v3";

pub const CODEX_VERSION: u16 = 4;
pub const CODEX_SCOPE: &str = "online-management-pause-reviews-codex-once-v4";
pub const CODEX_MODEL: &str = "gpt-6.3-astra";

fn hash(value: impl Serialize) -> String {
    sha256_hex(&serde_json::to_vec(&value).expect("closed checklist types"))
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Input {
    pub digest: String,
    pub count: usize,
    // Keep the V3 wire image and all of its existing tags byte-for-byte.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub codex: bool,
}
impl Input {
    pub fn new(list: &Checklist) -> Self {
        Self {
            digest: list.digest(),
            count: list.len(),
            codex: false,
        }
    }
    pub fn codex(list: &Checklist) -> Option<Self> {
        list.model_items()?;
        Some(Self {
            codex: true,
            ..Self::new(list)
        })
    }
    pub fn valid(&self) -> bool {
        digest(&self.digest)
            && (1..=crate::checklist::MAX_ITEMS).contains(&self.count)
            && (!self.codex || self.count <= crate::checklist::MODEL_MAX_ITEMS)
    }
}

/// A first and only attempt for this project. The stable task, run and
/// external-effect IDs are disjoint from transport and menu operation IDs.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Order {
    pub history: String,
    pub tip: String,
    pub from: Side,
    pub leader: Leader,
    pub task: String,
    pub run: String,
    pub action: String,
    pub worker: String,
    pub input: Input,
}
impl Order {
    pub fn valid(&self) -> bool {
        let ids = [&self.task, &self.run, &self.action, &self.worker];
        digest(&self.history)
            && digest(&self.tip)
            && self.leader.valid()
            && !self.leader.paused
            && self.input.valid()
            && (!self.input.codex || self.from == Side::Origin)
            && ids
                .iter()
                .enumerate()
                .all(|(n, s)| valid_id(s) && !ids[..n].contains(s))
    }
    pub fn tag(&self) -> String {
        hash((
            if self.input.codex {
                "codex-checklist-order-v4"
            } else {
                "fixed-checklist-order-v3"
            },
            self,
        ))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Offered,
    Accepted,
    Permitted,
    Claimed,
    Returned,
    Pending,
    Cancelled,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Work {
    pub order: Order,
    pub phase: Phase,
    pub result: Option<Summary>,
}
impl Work {
    pub fn valid(&self) -> bool {
        self.order.valid()
            && match (&self.phase, &self.result) {
                (Phase::Returned | Phase::Pending, Some(result)) => {
                    result.valid() && result.count == self.order.input.count
                }
                (Phase::Returned | Phase::Pending, None) => false,
                (_, result) => result.is_none(),
            }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ledger {
    pub input: Input,
    pub work: Option<Work>,
}
impl Ledger {
    pub fn valid(&self) -> bool {
        self.input.valid()
            && self
                .work
                .as_ref()
                .is_none_or(|w| w.valid() && w.order.input == self.input)
    }
    pub fn settled(&self) -> bool {
        self.work
            .as_ref()
            .is_none_or(|w| matches!(w.phase, Phase::Pending | Phase::Cancelled))
    }
    pub fn tag(&self) -> String {
        hash((
            if self.input.codex {
                "handoff-codex-ledger-v4"
            } else {
                "handoff-checklist-ledger-v3"
            },
            self,
        ))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Report {
    pub instance: String,
    pub ledger: Ledger,
    pub restricted: bool,
    // Not part of the durable ledger. A permission fact alone never starts work.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub go_for: Option<String>,
}
impl Report {
    pub fn valid(&self, history: &str, side: Side, echo: Option<&str>) -> bool {
        valid_id(&self.instance)
            && self.ledger.valid()
            && self.ledger.work.as_ref().is_none_or(|w| {
                w.order.history == history
                    && match w.phase {
                        Phase::Permitted => w.order.from == side,
                        Phase::Claimed | Phase::Returned => w.order.from != side,
                        _ => true,
                    }
            })
            && self.go_for.as_deref().is_none_or(|go| {
                !self.restricted
                    && Some(go) == echo
                    && valid_id(go)
                    && self
                        .ledger
                        .work
                        .as_ref()
                        .is_some_and(|w| w.phase == Phase::Permitted)
            })
    }
}

// Local journal facts only. Neither the status socket nor network messages
// deserialize an Event. Each role has its own deliberately distinct transitions.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case", deny_unknown_fields)]
pub enum Event {
    Issue { order: Order },
    Receive { order: Order },
    Accept { tag: String },
    // V4 separates the user's local acceptance from the receipt for the
    // prepared, still-empty worker. Neither event permits a model request.
    Engage { tag: String },
    Bound { tag: String, receipt: String },
    Acknowledged { tag: String },
    Permit { tag: String },
    // A worker saw the manager's durable permission without claiming the job.
    // This is receipt metadata, never an executable signal.
    PermitSeen { tag: String },
    Claim { tag: String },
    Return { tag: String, result: Summary },
    Review { tag: String, result: Summary },
    Mirror { tag: String },
    Cancel { tag: String },
    Cancelled { order: Order },
    PeerRestricted { tag: String },
}
impl Event {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Issue { .. } => "issue",
            Self::Receive { .. } => "receive",
            Self::Accept { .. } => "accept",
            Self::Engage { .. } => "engage",
            Self::Bound { .. } => "bound",
            Self::Acknowledged { .. } => "acknowledged",
            Self::Permit { .. } => "permit",
            Self::PermitSeen { .. } => "permit_seen",
            Self::Claim { .. } => "claim",
            Self::Return { .. } => "return",
            Self::Review { .. } => "review",
            Self::Mirror { .. } => "mirror",
            Self::Cancel { .. } => "cancel_work",
            Self::Cancelled { .. } => "work_cancelled",
            Self::PeerRestricted { .. } => "peer_restricted",
        }
    }
    pub fn background(&self) -> bool {
        !matches!(
            self,
            Self::Issue { .. }
                | Self::Accept { .. }
                | Self::Engage { .. }
                | Self::Permit { .. }
                | Self::Cancel { .. }
        )
    }
}

#[cfg(test)]
mod tests;
