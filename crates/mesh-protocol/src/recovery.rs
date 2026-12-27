//! A separately enrolled pair can exchange a durable, user-initiated stop.
//! The file is evidence of a stopped writer, never a session or a decision.
//! Network reports and private journal events have disjoint representations.
use crate::{
    handoff::{Grant, Leader, Side, MAX_REVIEWS, PAGE},
    project::{valid_commit, valid_id, Owner},
    project_view::{digest, Image, Review},
    sha256_hex,
};
use ring::hmac;
use serde::{Deserialize, Serialize};

pub const VERSION: u16 = 2;
pub const SCOPE: &str = "offline-management-pause-reviews-v2";
pub const MAX_RECEIPT: usize = 4096;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Stop {
    /// Identifies the exact grant, pair, project and initial history.
    pub history: String,
    pub previous: String,
    pub from: Side,
    pub round: u64,
    pub incident: String,
    /// Last view acknowledged on both sides, possibly older than the final one.
    pub checkpoint: Leader,
    pub leader: Leader,
}
impl Stop {
    pub fn valid(&self) -> bool {
        digest(&self.history)
            && digest(&self.previous)
            && valid_id(&self.incident)
            && (1..u64::MAX).contains(&self.round)
            && self.leader.valid()
            && self.checkpoint.valid()
            && self.checkpoint.term == self.leader.term
            && self.checkpoint.permissions == self.leader.permissions
            && self.checkpoint.primary == self.leader.primary
            && self.checkpoint.reviews <= self.leader.reviews
    }
    /// Recovery has its own history edge. Old frozen or released snapshots
    /// cannot be presented as the next step in this branch.
    pub fn tag(&self) -> String {
        sha256_hex(
            &serde_json::to_vec(&("offline-recovery-history-v2", self)).expect("closed fields"),
        )
    }
    pub fn matches(&self, items: &[Review]) -> bool {
        self.valid()
            && items.len() == self.leader.reviews
            && Leader::new(
                self.leader.term,
                self.leader.permissions,
                &Image {
                    primary: Some(self.leader.primary.clone()),
                    paused: self.leader.paused,
                    reviews: items.to_vec(),
                },
            )
            .as_ref()
                == Some(&self.leader)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    version: u16,
    stop: Stop,
    signature: String,
}
fn signed_body(grant: &Grant, stop: &Stop) -> Option<Vec<u8>> {
    if !grant.valid() || !grant.recovery() || !stop.valid() || stop.history != grant.history() {
        return None;
    }
    serde_json::to_vec(&("project-stop-receipt-v2", grant.project(), stop)).ok()
}

/// Call only for a committed Stopped row. Neither raw owner identifiers nor
/// review contents nor local revision numbers are present in this document.
pub fn encode(grant: &Grant, stop: &Stop, key: &[u8; 32]) -> Option<Vec<u8>> {
    let payload = signed_body(grant, stop)?;
    let auth = hmac::Key::new(hmac::HMAC_SHA256, key);
    let signature = crate::hex_encode(hmac::sign(&auth, &payload).as_ref());
    let receipt = Receipt {
        version: VERSION,
        stop: stop.clone(),
        signature,
    };
    let bytes = serde_json::to_vec(&receipt).ok()?;
    (bytes.len() <= MAX_RECEIPT).then_some(bytes)
}
pub fn decode(grant: &Grant, receiver: Side, bytes: &[u8], key: &[u8; 32]) -> Option<Stop> {
    if bytes.len() > MAX_RECEIPT {
        return None;
    }
    let receipt: Receipt = serde_json::from_slice(bytes).ok()?;
    if receipt.version != VERSION
        || receipt.stop.from != receiver.peer()
        || serde_json::to_vec(&receipt).ok()? != bytes
    {
        return None;
    }
    let payload = signed_body(grant, &receipt.stop)?;
    let signature = crate::decode_key_hex(&receipt.signature).ok()?;
    let auth = hmac::Key::new(hmac::HMAC_SHA256, key);
    hmac::verify(&auth, &payload, &signature).ok()?;
    Some(receipt.stop)
}

/// Private WAL operations. No transport or query accepts this type as input.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case", deny_unknown_fields)]
pub enum Event {
    PeerRestricted {
        tag: String,
    },
    Remember {
        leader: Leader,
    },
    Checkpoint {
        leader: Leader,
    },
    Retire {
        stop: Box<Stop>,
    },
    Take {
        stop: Box<Stop>,
        owner: Owner,
    },
    Append {
        tag: String,
        offset: usize,
        items: Vec<Review>,
    },
    Restored {
        tag: String,
    },
    Witness {
        tag: String,
    },
    Finish {
        tag: String,
    },
}
impl Event {
    pub fn label(&self) -> &'static str {
        match self {
            Self::PeerRestricted { .. } => "peer_restricted",
            Self::Remember { .. } => "remember",
            Self::Checkpoint { .. } => "checkpoint",
            Self::Retire { .. } => "retire",
            Self::Take { .. } => "take",
            Self::Append { .. } => "restore_page",
            Self::Restored { .. } => "restored",
            Self::Witness { .. } => "witness",
            Self::Finish { .. } => "finish",
        }
    }
    pub fn background(&self) -> bool {
        !matches!(self, Self::Retire { .. } | Self::Take { .. })
    }
}

/// These are observations from the current peer. No wire message can create
/// a local stop, choose a user window or initiate a recovery.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum Report {
    /// A stop arriving after the old image was frozen remains unresolved.
    Restricted {
        tag: String,
    },
    Observed {
        leader: Leader,
    },
    Stopped {
        tag: String,
    },
    Request {
        tag: String,
        offset: usize,
    },
    Supply {
        tag: String,
        offset: usize,
        items: Vec<Review>,
    },
    Restored {
        tag: String,
    },
}
impl Report {
    pub fn valid(&self) -> bool {
        match self {
            Self::Observed { leader } => leader.valid(),
            Self::Stopped { tag } | Self::Restored { tag } | Self::Restricted { tag } => {
                digest(tag)
            }
            Self::Request { tag, offset } => digest(tag) && *offset <= MAX_REVIEWS,
            Self::Supply { tag, offset, items } => {
                digest(tag)
                    && items.len() <= PAGE
                    && *offset <= MAX_REVIEWS - items.len()
                    && items.iter().all(|r| valid_commit(&r.commit))
            }
        }
    }
}

#[cfg(test)]
mod tests;
