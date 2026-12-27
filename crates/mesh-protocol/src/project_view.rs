//! Closed, read-only projection of an explicitly paired project. No source record,
//! local revision, action, capability or user-provided text is a wire type here.
use crate::{
    project::{valid_commit, valid_id},
    sha256_hex, validate_host_id,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

pub const ROUTE: &str = "/v1/project-view";
pub const VERSION: u16 = 1;
pub const SCOPE: &str = "primary-pause-reviews-v1";
pub const MAX_FRAME: usize = 192 * 1024;
// Canonical images contain only printable ASCII. Even JSON quoting every byte
// leaves the manifest, pairing and envelope comfortably below MAX_FRAME.
pub const PART_BYTES: usize = 80 * 1024;
pub const MAX_IMAGE: usize = 8 * 1024 * 1024;
pub const BATCH: usize = 64;

pub fn fits(bytes: &[u8]) -> bool {
    !bytes.is_empty() && bytes.len() <= MAX_FRAME
}
pub fn digest(s: &str) -> bool {
    s.len() == 64 && valid_commit(s)
}
pub fn history(device: &str, project: &str) -> String {
    sha256_hex(format!("agent-mesh/project-history/1/{device}/{project}").as_bytes())
}
fn hash(x: impl Serialize) -> String {
    // The only inputs are the closed, infallibly serializable types in this module.
    sha256_hex(&serde_json::to_vec(&x).expect("serializable view"))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    pub version: u16,
    pub scope: String,
    pub project: String,
    pub history: String,
    pub source: String,
    pub reader: String,
    pub epoch: u64,
}
impl Grant {
    pub fn valid(&self) -> bool {
        self.version == VERSION
            && self.scope == SCOPE
            && self.epoch != 0
            && self.source != self.reader
            && validate_host_id(&self.source).is_ok()
            && validate_host_id(&self.reader).is_ok()
            && valid_id(&self.project)
            && digest(&self.history)
    }
    pub fn origin(&self, image_hash: &str) -> Cursor {
        Cursor {
            seq: 1,
            digest: hash(("view-image-v1", self, image_hash)),
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cursor {
    pub seq: u64,
    pub digest: String,
}
impl Cursor {
    pub fn next(&self, change: &Fact) -> Option<Self> {
        Some(Self {
            seq: self.seq.checked_add(1)?,
            digest: hash(("view-change-v1", self, change)),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Review {
    pub commit: String,
    pub seen: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct Image {
    pub primary: Option<String>,
    pub paused: bool,
    pub reviews: Vec<Review>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Fact {
    Assigned { short: String },
    Vacant {},
    Pause { paused: bool },
    Pending { commit: String },
    Seen { number: u64 },
}
fn short_ok(s: &str) -> bool {
    s.len() == 8
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
impl Image {
    pub fn valid(&self) -> bool {
        let mut commits = BTreeSet::new();
        self.primary.as_deref().is_none_or(short_ok)
            && self
                .reviews
                .iter()
                .all(|r| valid_commit(&r.commit) && commits.insert(&r.commit))
    }
    /// Validate transitions as well as their shape. This projection has no method
    /// that can call a project controller, launch a session or clear pending work.
    pub fn apply(&mut self, change: &Fact) -> Option<()> {
        if matches!(change,Fact::Pending{commit} if self.reviews.iter().any(|r|&r.commit==commit)) {
            return None;
        }
        self.transition(change)
    }
    /// Rebuilding a large frozen cut validates uniqueness once, so playback
    /// does not scan the whole pending list for every historical submission.
    pub fn replay(facts: &[Fact]) -> Option<Self> {
        let mut image = Self::default();
        for fact in facts {
            image.transition(fact)?;
        }
        image.valid().then_some(image)
    }
    fn transition(&mut self, change: &Fact) -> Option<()> {
        match change {
            Fact::Assigned { short }
                if !self.paused && self.primary.is_none() && short_ok(short) =>
            {
                self.primary = Some(short.clone())
            }
            Fact::Vacant {} if self.primary.is_some() => self.primary = None,
            Fact::Pause { paused } if *paused != self.paused => self.paused = *paused,
            Fact::Pending { commit }
                if !self.paused && self.primary.is_some() && valid_commit(commit) =>
            {
                self.reviews.push(Review {
                    commit: commit.clone(),
                    seen: false,
                });
            }
            Fact::Seen { number } if !self.paused && self.primary.is_some() => {
                let index = usize::try_from(number.checked_sub(1)?).ok()?;
                let r = self.reviews.get_mut(index)?;
                if r.seen {
                    return None;
                }
                r.seen = true;
            }
            _ => return None,
        }
        Some(())
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub at: Cursor,
    pub bytes: usize,
    pub parts: usize,
    pub digest: String,
}
impl Manifest {
    pub fn new(grant: &Grant, data: &str) -> Option<Self> {
        if !grant.valid() || data.is_empty() || data.len() > MAX_IMAGE || !data.is_ascii() {
            return None;
        }
        let digest = sha256_hex(data.as_bytes());
        Some(Self {
            at: grant.origin(&digest),
            bytes: data.len(),
            parts: data.len().div_ceil(PART_BYTES),
            digest,
        })
    }
    pub fn valid(&self, grant: &Grant) -> bool {
        (1..=MAX_IMAGE).contains(&self.bytes)
            && self.parts == self.bytes.div_ceil(PART_BYTES)
            && digest(&self.digest)
            && self.at == grant.origin(&self.digest)
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Segment {
    pub manifest: Manifest,
    pub index: usize,
    pub body: String,
    pub tag: String,
}
impl Segment {
    pub fn build(manifest: &Manifest, index: usize, data: &str) -> Option<Self> {
        if index >= manifest.parts || data.len() != manifest.bytes {
            return None;
        }
        let from = index.checked_mul(PART_BYTES)?;
        let body = data
            .get(from..data.len().min(from.checked_add(PART_BYTES)?))?
            .to_owned();
        let tag = hash(("view-part-v1", manifest, index, &body));
        Some(Self {
            manifest: manifest.clone(),
            index,
            body,
            tag,
        })
    }
    pub fn valid(&self, grant: &Grant) -> bool {
        let m = &self.manifest;
        m.valid(grant)
            && self.index < m.parts
            && self.body.is_ascii()
            && self.body.len() == PART_BYTES.min(m.bytes - self.index * PART_BYTES)
            && self.tag == hash(("view-part-v1", m, self.index, &self.body))
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Progress {
    pub manifest: Manifest,
    pub next: usize,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pull {
    pub grant: Grant,
    pub saved: Option<Cursor>,
    pub resume: Option<Progress>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Item {
    pub previous: String,
    pub at: Cursor,
    pub change: Fact,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reply {
    pub grant: Grant,
    pub frame: Frame,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Frame {
    Snapshot { segment: Segment },
    Delta { items: Vec<Item> },
    Current { at: Cursor, live: bool },
    Conflict {},
    Closed {},
    Busy {},
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    fn grant() -> Grant {
        Grant {
            version: 1,
            scope: SCOPE.into(),
            project: crate::project::id(),
            history: "b".repeat(64),
            source: "mac".into(),
            reader: "pc".into(),
            epoch: 9,
        }
    }
    #[test]
    fn entire_envelope_has_a_smaller_bound_and_a_closed_grammar() {
        let g = grant();
        let data = "\"".repeat(PART_BYTES);
        let m = Manifest::new(&g, &data).unwrap();
        let segment = Segment::build(&m, 0, &data).unwrap();
        let mut bytes = serde_json::to_vec(&Reply {
            grant: g.clone(),
            frame: Frame::Snapshot { segment },
        })
        .unwrap();
        assert!(fits(&bytes));
        bytes.resize(MAX_FRAME - 1, b' ');
        assert!(fits(&bytes));
        bytes.push(b' ');
        assert!(fits(&bytes));
        assert!(serde_json::from_slice::<Reply>(&bytes).is_ok());
        bytes.push(b' ');
        assert!(!fits(&bytes));
        assert_eq!(crate::MAX_HTTP_BODY_BYTES, 256 * 1024);
        let mut pull = json!(Pull {
            grant: g,
            saved: None,
            resume: None
        });
        for field in [
            "role", "revision", "command", "seen", "token", "action", "body", "folder",
        ] {
            pull[field] = json!("x");
            assert!(serde_json::from_value::<Pull>(pull.clone()).is_err());
            pull.as_object_mut().unwrap().remove(field);
        }
        assert!(serde_json::from_value::<Fact>(json!({"kind":"vacant","role":"owner"})).is_err());
        assert!(serde_json::from_value::<Frame>(json!({"kind":"approve"})).is_err());
    }
    #[test]
    fn project_scope_and_reader_are_part_of_the_chain() {
        let g = grant();
        let cut = g.origin(&"c".repeat(64));
        for f in [
            "project", "history", "reader", "source", "epoch", "scope", "version",
        ] {
            let mut other = json!(g);
            other[f] = match f {
                "epoch" | "version" => json!(10),
                "project" => json!(crate::project::id()),
                "history" => json!("d".repeat(64)),
                _ => json!("elsewhere"),
            };
            let candidate = serde_json::from_value::<Grant>(other).unwrap();
            assert_ne!(candidate.origin(&"c".repeat(64)), cut);
            assert_eq!(candidate.valid(), !matches!(f, "scope" | "version"));
        }
        assert_ne!(history("a", &g.project), history("b", &g.project));
        let mut view = Image::default();
        for change in [
            Fact::Assigned {
                short: "user@example.com".into(),
            },
            Fact::Pending {
                commit: "f".repeat(40),
            },
            Fact::Seen { number: u64::MAX },
            Fact::Vacant {},
        ] {
            assert_eq!(view.apply(&change), None);
        }
        assert!(view
            .apply(&Fact::Assigned {
                short: "0123abcd".into()
            })
            .is_some());
        assert!(view
            .apply(&Fact::Pending {
                commit: "https://invalid".into()
            })
            .is_none());
        assert!(view.apply(&Fact::Seen { number: 0 }).is_none());
        assert!(view.apply(&Fact::Seen { number: u64::MAX }).is_none());
    }
}
