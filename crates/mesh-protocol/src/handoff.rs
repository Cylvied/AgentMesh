//! In-person, two-station management transfers. The wire carries statements
//! about a sealed local register. It has no operations for creating a session,
//! appointing an owner, authorizing work or importing another local journal.
use crate::{
    project::{valid_commit, valid_id, Owner},
    project_view::{digest, Image, Review},
    sha256_hex, validate_host_id,
};
use serde::{Deserialize, Serialize};

pub const ROUTE: &str = "/v1/project-handoff";
pub const FILE: &str = "project-handoff.json";
pub const SCOPE: &str = "planned-management-pause-reviews-v1";
pub const VERSION: u16 = 1;
pub const MAX_FRAME: usize = 16 * 1024;
pub const MAX_REVIEWS: usize = 65_536;
pub const PAGE: usize = 64;
pub const ROW: usize = 12;

fn hash(value: impl Serialize) -> String {
    sha256_hex(&serde_json::to_vec(&value).expect("closed handoff types"))
}
fn short(s: &str) -> bool {
    s.len() == 8
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Side {
    Origin,
    Partner,
}

impl Side {
    pub fn peer(self) -> Self {
        match self {
            Self::Origin => Self::Partner,
            Self::Partner => Self::Origin,
        }
    }
}

/// Local setup only. A station pin binds the sealed device, account, profile,
/// folder and transport identity. Losing either register requires new approval.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Station {
    pub host: String,
    pub node: String,
    pub pin: String,
}
impl Station {
    fn valid(&self) -> bool {
        validate_host_id(&self.host).is_ok()
            && (1..=128).contains(&self.node.len())
            && self.node.bytes().all(|b| b.is_ascii_graphic())
            && digest(&self.pin)
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    pub version: u16,
    pub scope: String,
    pub epoch: u64,
    pub origin: Station,
    pub partner: Station,
}
impl Grant {
    pub fn codex(&self) -> bool {
        self.version == crate::dispatch::CODEX_VERSION && self.scope == crate::dispatch::CODEX_SCOPE
    }
    pub fn dispatch(&self) -> bool {
        self.codex()
            || (self.version == crate::dispatch::VERSION && self.scope == crate::dispatch::SCOPE)
    }
    pub fn recovery(&self) -> bool {
        self.version == crate::recovery::VERSION && self.scope == crate::recovery::SCOPE
    }
    pub fn valid(&self) -> bool {
        ((self.version == VERSION && self.scope == SCOPE) || self.recovery() || self.dispatch())
            && self.epoch != 0
            && self.origin.valid()
            && self.partner.valid()
            && self.origin.node != self.partner.node
            && self.origin.host != self.partner.host
            && self.origin.pin != self.partner.pin
    }
    pub fn station(&self, side: Side) -> &Station {
        match side {
            Side::Origin => &self.origin,
            Side::Partner => &self.partner,
        }
    }
    // No caller-supplied project ID or history can attach an existing project.
    pub fn project(&self) -> String {
        let domain = if self.codex() {
            "new-codex-project-v4"
        } else if self.dispatch() {
            "new-checklist-project-v3"
        } else if self.recovery() {
            "new-recovery-project-v2"
        } else {
            "new-paired-project-v1"
        };
        let value = hash((domain, &self.origin.pin, &self.partner.pin));
        uuid::Uuid::from_u128(u128::from_str_radix(&value[..32], 16).expect("sha256")).to_string()
    }
    pub fn history(&self) -> String {
        hash(("planned-handoff-v1", self.project(), self))
    }
}

/// One fresh, complete, grant-specific snapshot per cut, with its own origin.
/// No count, digest or sequence from the private event log is sent.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Leader {
    pub term: u64,
    pub permissions: u64,
    pub primary: String,
    pub paused: bool,
    pub reviews: usize,
    pub view: String,
}
impl Leader {
    pub fn new(term: u64, permissions: u64, image: &Image) -> Option<Self> {
        let leader = Self {
            term,
            permissions,
            primary: image.primary.clone()?,
            paused: image.paused,
            reviews: image.reviews.len(),
            view: hash(("handoff-image-v1", image)),
        };
        (leader.valid() && image.valid()).then_some(leader)
    }
    pub fn valid(&self) -> bool {
        (1..u64::MAX).contains(&self.term)
            && self.term.checked_add(1) == Some(self.permissions)
            && self.permissions < u64::MAX
            && self.reviews <= MAX_REVIEWS
            && short(&self.primary)
            && digest(&self.view)
    }
    pub fn tag(&self) -> String {
        hash(("current-leader-v1", self))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Offer {
    pub nonce: String,
    pub leader: String,
    pub short: String,
    pub instance: String,
}
impl Offer {
    pub fn new(nonce: String, leader: &Leader, owner: &Owner) -> Self {
        Self {
            instance: hash(("reserved-session-v1", &nonce, owner)),
            nonce,
            leader: leader.tag(),
            short: owner.thread.chars().take(8).collect(),
        }
    }
    pub fn valid(&self) -> bool {
        valid_id(&self.nonce)
            && digest(&self.leader)
            && short(&self.short)
            && digest(&self.instance)
    }
}

/// Version 1 cannot represent tasks, open decisions, money or external rights.
/// A different or missing coverage declaration is incompatible, never default empty.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Coverage {
    ManagementPauseReviewsOnly,
    WithChecklist { ledger: String },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cut {
    pub history: String,
    pub previous: String,
    pub from: Side,
    pub round: u64,
    pub transfer: String,
    pub release_digest: String,
    pub coverage: Coverage,
    pub leader: Leader,
    pub offer: Offer,
}
impl Cut {
    pub fn commitment(release_id: &str) -> String {
        hash(("single-release-v1", release_id))
    }
    pub fn released_by(&self, release_id: &str) -> bool {
        valid_id(release_id) && self.release_digest == Self::commitment(release_id)
    }
    pub fn valid(&self) -> bool {
        digest(&self.history)
            && digest(&self.previous)
            && self.round > 0
            && valid_id(&self.transfer)
            && digest(&self.release_digest)
            && self.leader.valid()
            && self.offer.valid()
            && self.offer.leader == self.leader.tag()
            && match &self.coverage {
                Coverage::ManagementPauseReviewsOnly => true,
                Coverage::WithChecklist { ledger } => digest(ledger),
            }
    }
    /// This digest commits to the control position (previous, round), the full
    /// snapshot boundary (one image, count, digest), and the exact reservation.
    pub fn tag(&self) -> String {
        hash(("frozen-control-v1", self))
    }
    pub fn matches(&self, reviews: &[Review]) -> bool {
        self.leader.reviews == reviews.len()
            && Leader::new(
                self.leader.term,
                self.leader.permissions,
                &Image {
                    primary: Some(self.leader.primary.clone()),
                    paused: self.leader.paused,
                    reviews: reviews.to_vec(),
                },
            )
            .as_ref()
                == Some(&self.leader)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
pub enum Statement {
    Hello {},
    Recovery {
        report: Box<crate::recovery::Report>,
    },
    Managing {
        leader: Option<Leader>,
        cancelled: Option<String>,
    },
    Follower {},
    Reserved {
        offer: Offer,
    },
    Frozen {
        cut: Box<Cut>,
        offset: usize,
        items: Vec<Review>,
    },
    Need {
        tag: String,
        offset: usize,
    },
    Ready {
        tag: String,
    },
    Released {
        tag: String,
        release_id: String,
    },
    Lost {
        nonce: String,
    },
}
impl Statement {
    pub fn valid(&self) -> bool {
        match self {
            Self::Hello {} | Self::Follower {} => true,
            Self::Recovery { report } => report.valid(),
            Self::Managing { leader, cancelled } => {
                leader.as_ref().is_none_or(Leader::valid)
                    && cancelled.as_deref().is_none_or(valid_id)
            }
            Self::Reserved { offer } => offer.valid(),
            Self::Frozen { cut, offset, items } => {
                cut.valid()
                    && *offset <= cut.leader.reviews
                    && items.len() == PAGE.min(cut.leader.reviews - offset)
                    && items.iter().all(|i| valid_commit(&i.commit))
            }
            Self::Need { tag, offset } => digest(tag) && *offset <= MAX_REVIEWS,
            Self::Ready { tag } => digest(tag),
            Self::Released { tag, release_id } => digest(tag) && valid_id(release_id),
            Self::Lost { nonce } => valid_id(nonce),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Frame {
    pub history: String,
    pub side: Side,
    pub tip: String,
    pub challenge: String,
    pub echo: Option<String>,
    pub state: Statement,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatch: Option<Box<crate::dispatch::Report>>,
}
impl Frame {
    pub fn valid(&self) -> bool {
        digest(&self.history)
            && digest(&self.tip)
            && valid_id(&self.challenge)
            && self.echo.as_deref().is_none_or(valid_id)
            && self.state.valid()
            && match &self.state {
                Statement::Frozen {cut,..} => cut.history==self.history && cut.previous==self.tip && cut.from==self.side &&
                    match (&cut.coverage, self.dispatch.as_deref()) {
                        (Coverage::ManagementPauseReviewsOnly,None)=>true,
                        (Coverage::WithChecklist{ledger},Some(report))=>report.ledger.settled() && *ledger==report.ledger.tag(),
                        _=>false,
                    },
                _=>true,
            }
            && self.dispatch.as_ref().is_none_or(|r| {
                !matches!(self.state, Statement::Hello {} | Statement::Recovery { .. })
                    && r.valid(&self.history, self.side, self.echo.as_deref())
                    && (r.go_for.is_none() || matches!(&self.state, Statement::Managing { leader:Some(leader),.. }
                        if r.ledger.work.as_ref().is_some_and(|w| w.order.tip==self.tip && w.order.leader==*leader)))
            })
    }
}

/// Local-only WAL facts. Never accepted by either network or project IPC.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "step", rename_all = "snake_case", deny_unknown_fields)]
pub enum Step {
    Reserve {
        owner: Owner,
        leader: Leader,
        offer: Offer,
    },
    Withdraw {},
    Discard {
        nonce: String,
    },
    Freeze {
        cut: Box<Cut>,
        release_id: String,
    },
    Abort {
        tag: String,
    },
    Stage {
        cut: Box<Cut>,
    },
    Append {
        tag: String,
        offset: usize,
        items: Vec<Review>,
    },
    Ready {
        tag: String,
    },
    Release {
        tag: String,
    },
    Activate {
        tag: String,
        release_id: String,
        vacant: bool,
    },
    Confirm {
        tag: String,
    },
}
impl Step {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Reserve { .. } => "reserve",
            Self::Withdraw {} => "withdraw",
            Self::Discard { .. } => "discard",
            Self::Freeze { .. } => "freeze",
            Self::Abort { .. } => "abort",
            Self::Stage { .. } => "stage",
            Self::Append { .. } => "append",
            Self::Ready { .. } => "ready",
            Self::Release { .. } => "release",
            Self::Activate { .. } => "activate",
            Self::Confirm { .. } => "confirm",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::project::id;
    use serde_json::json;

    fn cut(image: &Image) -> Cut {
        let leader = Leader::new(1, 2, image).unwrap();
        Cut {
            history: hash(1),
            previous: hash(2),
            from: Side::Origin,
            round: 1,
            transfer: id(),
            offer: Offer::new(
                id(),
                &leader,
                &Owner {
                    thread: hash(3),
                    instance: hash(4),
                },
            ),
            release_digest: Cut::commitment(&id()),
            leader,
            coverage: Coverage::ManagementPauseReviewsOnly,
        }
    }
    #[test]
    fn disjoint_wire_types_require_a_complete_scope_and_a_matching_full_image() {
        let image = Image {
            primary: Some("12345678".into()),
            paused: true,
            reviews: vec![],
        };
        let frozen = cut(&image);
        let mut raw = json!(frozen);
        raw.as_object_mut().unwrap().remove("coverage");
        assert!(serde_json::from_value::<Cut>(raw).is_err());
        for forbidden in [
            "turns",
            "path",
            "thread",
            "command",
            "capability",
            "approval",
            "owner",
            "budget",
        ] {
            let mut raw = json!(frozen);
            raw[forbidden] = json!("not accepted");
            assert!(serde_json::from_value::<Cut>(raw).is_err());
        }
        for step in [
            "activate",
            "release",
            "register",
            "designate",
            "reserve",
            "revoke",
            "pause",
            "resume",
        ] {
            assert!(serde_json::from_value::<Statement>(json!({"phase":step})).is_err());
        }
        assert!(
            serde_json::from_value::<Grant>(json!({"scope":crate::project_view::SCOPE})).is_err()
        );
        assert!(!frozen.released_by(&id()));
        assert!(!frozen.matches(&[Review {
            commit: "c".repeat(40),
            seen: false
        }]));
    }
    #[test]
    fn approved_images_cross_the_view_frame_limit_only_as_bounded_complete_pages() {
        for n in [2100, 2200, 3400] {
            let img = Image {
                primary: Some("12345678".into()),
                paused: true,
                reviews: (1..=n)
                    .map(|i| Review {
                        commit: format!("{i:064x}"),
                        seen: i % 3 == 0,
                    })
                    .collect(),
            };
            let size = serde_json::to_vec(&img).unwrap().len();
            assert_eq!(size > crate::project_view::MAX_FRAME, n != 2100);
            if n == 3400 {
                assert!(size > 300 * 1024)
            }
            let frozen = cut(&img);
            let mut restored = vec![];
            for part in img.reviews.chunks(PAGE) {
                let frame = Frame {
                    history: frozen.history.clone(),
                    side: Side::Origin,
                    tip: frozen.previous.clone(),
                    challenge: id(),
                    echo: Some(id()),
                    dispatch: None,
                    state: Statement::Frozen {
                        cut: Box::new(frozen.clone()),
                        offset: restored.len(),
                        items: part.to_vec(),
                    },
                };
                let bytes = serde_json::to_vec(&frame).unwrap();
                assert!(frame.valid() && bytes.len() <= MAX_FRAME);
                assert_eq!(frame, serde_json::from_slice(&bytes).unwrap());
                restored.extend_from_slice(part);
            }
            assert!(frozen.matches(&restored));
            restored.swap(1, 2);
            assert!(!frozen.matches(&restored));
        }
    }
}
