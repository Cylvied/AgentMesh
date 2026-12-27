//! Local projects v1. Only the read envelope is accepted from another process.
//! A menu click, a live Codex handle and a ledger event are never wire methods.
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const VERSION: u16 = 1;
pub const CHANNEL: &str = "project-v1";
pub const PAGE: usize = 8;

pub fn id() -> String {
    Uuid::new_v4().to_string()
}

pub fn valid_id(s: &str) -> bool {
    crate::parse_canonical_uuid(s).is_ok_and(|v| !v.is_nil())
}

pub fn valid_alias(s: &str) -> bool {
    s.len() <= 32 && crate::validate_session_id(s).is_ok() && !s.starts_with('-')
}

pub fn valid_commit(s: &str) -> bool {
    matches!(s.len(), 40 | 64)
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        && s.bytes().any(|b| b != b'0')
}

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Query {
    pub version: u16,
    pub folder: String,
    pub read: Read,
}

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Read {
    Status {},
    Receipt {
        project: String,
        operation: String,
    },
    Pending {
        project: String,
        revision: u64,
        offset: usize,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Version {
    pub project: String,
    pub revision: u64,
    pub term: u64,
    pub permissions: u64,
}

// No paths, arguments, prompts, PID, transcript or raw vendor session IDs.
#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Owner {
    pub thread: String,
    pub instance: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub label: String,
    pub directory: String,
    pub host: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Change {
    Register {
        binding: Binding,
    },
    Enroll {
        binding: Binding,
        history: String,
        permission: String,
        side: crate::handoff::Side,
    },
    EnrollDispatch {
        binding: Binding,
        history: String,
        permission: String,
        side: crate::handoff::Side,
        input: crate::dispatch::Input,
    },
    Dispatch {
        event: Box<crate::dispatch::Event>,
    },
    EnrollRecovery {
        binding: Binding,
        history: String,
        permission: String,
        side: crate::handoff::Side,
    },
    Recovery {
        event: Box<crate::recovery::Event>,
    },
    Transfer {
        event: Box<crate::handoff::Step>,
    },
    Designate {
        owner: Owner,
    },
    Revoke,
    Pause,
    Resume,
    Submit {
        commit: String,
    },
    Seen {
        notice: u64,
    },
    // Only the writer may cancel a stale or interrupted intention.
    Cancelled {
        restrict: bool,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        background: bool,
        // Keep the peer's restriction even if a pending local intent was
        // interrupted. Existing cancellation records keep their exact encoding.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        peer_restricted: bool,
    },
}

impl Change {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Register { .. } => "register",
            Self::Enroll { .. } => "enroll",
            Self::EnrollDispatch { .. } => "enroll_dispatch",
            Self::Dispatch { event } => event.label(),
            Self::EnrollRecovery { .. } => "enroll_recovery",
            Self::Recovery { event } => event.label(),
            Self::Transfer { event } => event.label(),
            Self::Designate { .. } => "designate",
            Self::Revoke => "revoke",
            Self::Pause => "pause",
            Self::Resume => "resume",
            Self::Submit { .. } => "submit",
            Self::Seen { .. } => "seen",
            Self::Cancelled { .. } => "cancelled",
        }
    }

    /// Preserve the latest operator receipt through automatic handoff events,
    /// including a cancelled intent recovered from the checkpoint.
    pub fn background(&self) -> bool {
        use crate::handoff::Step;
        match self {
            Self::Dispatch { event } => event.background(),
            Self::Recovery { event } => event.background(),
            Self::Transfer { event } => !matches!(
                event.as_ref(),
                Step::Reserve { .. } | Step::Withdraw {} | Step::Freeze { .. } | Step::Abort { .. }
            ),
            Self::Cancelled { background, .. } => *background,
            _ => false,
        }
    }

    pub fn peer_restricted(&self) -> bool {
        matches!(self, Self::Dispatch {event} if matches!(event.as_ref(), crate::dispatch::Event::PeerRestricted{..}))
            || matches!(self, Self::Recovery {event} if matches!(event.as_ref(), crate::recovery::Event::PeerRestricted{..}))
            || matches!(
                self,
                Self::Cancelled {
                    peer_restricted: true,
                    ..
                }
            )
    }
    pub fn restricts(&self) -> bool {
        matches!(
            self,
            Self::Revoke | Self::Pause | Self::Cancelled { restrict: true, .. }
        ) || self.peer_restricted()
            || matches!(self,Self::Dispatch{event} if matches!(event.as_ref(),crate::dispatch::Event::Cancel{..}))
            || matches!(self,Self::Recovery{event} if matches!(event.as_ref(),crate::recovery::Event::Retire{..}))
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Record {
    pub operation: String,
    pub expected: Version,
    pub change: Change,
}

#[derive(Clone, Debug, Serialize, Eq, PartialEq)]
pub struct Receipt {
    pub operation: String,
    pub action: &'static str,
    pub effective: Version,
}

#[derive(Clone, Debug, Serialize, Eq, PartialEq)]
pub struct Review {
    pub number: u64,
    pub commit: String,
    pub seen: bool,
    pub submitted_at: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn accepts_only_bounded_canonical_arguments() {
        assert!(valid_id(&id()));
        for s in [
            "",
            "00000000-0000-0000-0000-000000000000",
            &id().to_uppercase(),
        ] {
            assert!(!valid_id(s));
        }
        assert!(valid_alias("p_01"));
        for s in ["", "a&b", "--help", "a/../b", &"a".repeat(33)] {
            assert!(!valid_alias(s));
        }
        for s in [
            "HEAD",
            &"a".repeat(39),
            &"0".repeat(40),
            &"A".repeat(40),
            &"z".repeat(64),
        ] {
            assert!(!valid_commit(s));
        }
        assert!(valid_commit(&"a".repeat(40)));
        assert!(valid_commit(&"1".repeat(64)));
    }

    #[test]
    fn ipc_rejects_role_claims_and_write_methods() {
        for read in [
            json!({"kind":"designate"}),
            json!({"kind":"pause"}),
            json!({"kind":"seen"}),
            json!({"kind":"submit"}),
            json!({"kind":"status","owner":"me"}),
        ] {
            assert!(
                serde_json::from_value::<Query>(json!({"version":1,"folder":"p","read":read}))
                    .is_err()
            );
        }
        assert!(serde_json::from_value::<Query>(
            json!({"version":1,"folder":"p","read":{"kind":"status"},"role":"user"})
        )
        .is_err());
    }
}
