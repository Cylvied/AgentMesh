//! Persistence and state machines for the approved project view. A profile
//! holds one grant. The writer journal is never imported on the reader.
use crate::project::{Error, Seal};
use mesh_protocol::{project_view::*, sha256_hex};
use serde::{Deserialize, Serialize};

type Result<T> = std::result::Result<T, Error>;
const MAX_STEPS: usize = 65536;
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stop {
    Revoked,
    Conflict,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Origin {
    // Only ever stored at the source. This offset is not a shared sequence.
    offset: usize,
    image: Manifest,
    offered: Option<Cursor>,
    ack: Option<Cursor>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CopyState {
    staging: Vec<Segment>,
    tags: Vec<String>,
    image: Option<Image>,
    trail: Vec<String>,
    checked: Option<Cursor>,
    checked_ms: Option<i64>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "role", rename_all = "snake_case", deny_unknown_fields)]
enum Side {
    Source(Origin),
    Reader(CopyState),
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    version: u16,
    grant: Grant,
    // Local fingerprint of this profile, storage identity and pinned endpoint.
    pairing: String,
    stopped: Option<Stop>,
    side: Side,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    record: Record,
    checksum: String,
}
fn encode(r: &Record) -> Result<Vec<u8>> {
    serde_json::to_vec(r).map_err(|_| Error::Invalid)
}
fn decode(raw: &[u8]) -> Result<Record> {
    let File { record, checksum } = serde_json::from_slice(raw).map_err(|_| Error::Invalid)?;
    if record.version != VERSION
        || !record.grant.valid()
        || !digest(&record.pairing)
        || sha256_hex(&encode(&record)?) != checksum
    {
        return Err(Error::Invalid);
    }
    Ok(record)
}
/// A stop has its own preallocated durable record. It must not depend on
/// being able to allocate or rewrite the (potentially large) view image.
pub trait ViewSeal: Seal {
    fn fence(&self) -> Result<Option<(u64, Stop)>>;
    fn restrict(&self, epoch: u64, reason: Stop) -> Result<()>;
}
fn read_record<S: ViewSeal>(seal: &S, raw: &[u8]) -> Result<Record> {
    let mut record = decode(raw)?;
    if let Some((epoch, reason)) = seal.fence()? {
        if epoch > record.grant.epoch {
            return Err(Error::Invalid);
        }
        if epoch == record.grant.epoch && record.stopped != Some(Stop::Conflict) {
            record.stopped = Some(reason);
        }
    }
    Ok(record)
}
struct FileState<S> {
    seal: S,
    previous: Option<String>,
    record: Record,
}
impl<S: ViewSeal> FileState<S> {
    fn open(
        seal: S,
        grant: &Grant,
        pairing: &str,
        source: bool,
        init: impl FnOnce() -> Result<Side>,
    ) -> Result<Self> {
        if !grant.valid() || !digest(pairing) {
            return Err(Error::Denied);
        }
        let raw = seal.load()?;
        let previous = raw.as_deref().map(sha256_hex);
        if let Some(bytes) = raw {
            let record = read_record(&seal, &bytes)?;
            if source != matches!(record.side, Side::Source(_)) {
                return Err(Error::Denied);
            }
            if record.grant.epoch == grant.epoch
                && record.grant == *grant
                && record.pairing == pairing
            {
                return Ok(Self {
                    seal,
                    previous,
                    record,
                });
            }
            if record.grant.project != grant.project || record.grant.epoch >= grant.epoch {
                let mut old = Self {
                    seal,
                    previous,
                    record,
                };
                old.close(Stop::Revoked)?;
                return Err(Error::Denied);
            }
            // Advancing the epoch first fences the previous view, even if a new
            // snapshot cannot be initialized (capacity, disk or interruption).
            let mut old = Self {
                seal,
                previous,
                record,
            };
            old.close(Stop::Revoked)?;
            return Self::create(old.seal, old.previous, grant, pairing, init()?);
        }
        Self::create(seal, previous, grant, pairing, init()?)
    }
    fn create(
        seal: S,
        previous: Option<String>,
        grant: &Grant,
        pairing: &str,
        side: Side,
    ) -> Result<Self> {
        let record = Record {
            version: VERSION,
            grant: grant.clone(),
            pairing: pairing.into(),
            stopped: None,
            side,
        };
        let mut this = Self {
            seal,
            previous,
            record,
        };
        this.save()?;
        Ok(this)
    }
    fn check(&self) -> Result<()> {
        self.matches(self.previous.as_deref())
    }
    fn matches(&self, digest: Option<&str>) -> Result<()> {
        if digest == Some("")
            || self.seal.load()?.as_deref().map(sha256_hex).as_deref() != digest
            || (self.record.stopped.is_none()
                && self
                    .seal
                    .fence()?
                    .is_some_and(|(epoch, _)| epoch >= self.record.grant.epoch))
        {
            return Err(Error::Invalid);
        }
        Ok(())
    }
    fn save(&mut self) -> Result<()> {
        // Invalidate the in-memory view before *any* fallible work. This
        // includes re-reading the old checkpoint and verifying the new one.
        let previous = self.previous.replace(String::new());
        self.matches(previous.as_deref())?;
        let checksum = sha256_hex(&encode(&self.record)?);
        let bytes = serde_json::to_vec(&File {
            record: self.record.clone(),
            checksum,
        })
        .map_err(|_| Error::Invalid)?;
        self.seal.save(&bytes)?;
        let digest = sha256_hex(&bytes);
        self.matches(Some(&digest))?;
        self.previous = Some(digest);
        Ok(())
    }
    fn close(&mut self, reason: Stop) -> Result<()> {
        if self.record.stopped.is_none() {
            self.record.stopped = Some(reason);
            let barrier = self.seal.restrict(self.record.grant.epoch, reason);
            // Also try the ordinary checkpoint when the barrier write fails.
            let checkpoint = self.save();
            barrier.and(checkpoint)?;
        } else if self.previous.as_deref() == Some("") {
            // A still-running reader keeps the terminal state even if both
            // writes failed. A later check may repair only the stop marker.
            let known = self.record.stopped.ok_or(Error::Invalid)?;
            self.seal.restrict(self.record.grant.epoch, known)?;
        }
        Ok(())
    }
}

/// Retain the evidence privately, but make the old epoch and every staging
/// fragment inaccessible through the API, including across process restarts.
pub fn close_existing<S: ViewSeal>(seal: S, reason: Stop) -> Result<()> {
    let Some(raw) = seal.load()? else {
        return Ok(());
    };
    let record = read_record(&seal, &raw)?;
    let mut old = FileState {
        seal,
        previous: Some(sha256_hex(&raw)),
        record,
    };
    old.close(reason)
}

pub struct Publisher<S> {
    file: FileState<S>,
    snapshot: String,
    // Each entry is scoped to the grant and its frozen base, not the private log.
    cursors: Vec<Cursor>,
}
fn snapshot(facts: &[Fact]) -> Result<String> {
    let image = Image::replay(facts).ok_or(Error::Invalid)?;
    let bytes = serde_json::to_string(&image).map_err(|_| Error::Invalid)?;
    if bytes.len() > MAX_IMAGE {
        return Err(Error::Invalid);
    }
    Ok(bytes)
}
impl<S: ViewSeal> Publisher<S> {
    pub fn open(seal: S, grant: &Grant, pairing: &str, facts: &[Fact]) -> Result<Self> {
        let file = FileState::open(seal, grant, pairing, true, || {
            let bytes = snapshot(facts)?;
            let image = Manifest::new(grant, &bytes).ok_or(Error::Invalid)?;
            Ok(Side::Source(Origin {
                offset: facts.len(),
                image,
                offered: None,
                ack: None,
            }))
        })?;
        let mut this = Self {
            file,
            snapshot: String::new(),
            cursors: vec![],
        };
        if this.stopped().is_none() && this.rebuild(facts).is_err() {
            this.file.close(Stop::Conflict)?;
        }
        Ok(this)
    }
    fn origin(&self) -> &Origin {
        let Side::Source(data) = &self.file.record.side else {
            unreachable!()
        };
        data
    }
    fn rebuild(&mut self, facts: &[Fact]) -> Result<()> {
        let base = self.origin();
        let data = snapshot(facts.get(..base.offset).ok_or(Error::Invalid)?)?;
        if Manifest::new(self.grant(), &data).as_ref() != Some(&base.image) {
            return Err(Error::Invalid);
        }
        self.cursors.push(base.image.at.clone());
        self.snapshot = data;
        self.extend(facts)?;
        let base = self.origin();
        for c in [&base.offered, &base.ack].into_iter().flatten() {
            if self.cursor(c.seq) != Some(c) {
                return Err(Error::Invalid);
            }
        }
        Ok(())
    }
    pub fn grant(&self) -> &Grant {
        &self.file.record.grant
    }
    pub fn stopped(&self) -> Option<Stop> {
        self.file.record.stopped
    }
    pub fn close(&mut self, why: Stop) -> Result<()> {
        self.file.close(why)
    }
    pub fn positions(&self) -> Option<(u64, u64)> {
        (self.stopped().is_none() && self.file.previous.as_deref() != Some("")).then(|| {
            (
                self.cursors.len() as u64,
                self.origin().ack.as_ref().map_or(0, |c| c.seq),
            )
        })
    }
    fn cursor(&self, seq: u64) -> Option<&Cursor> {
        self.cursors.get(usize::try_from(seq.checked_sub(1)?).ok()?)
    }
    fn extend(&mut self, facts: &[Fact]) -> Result<()> {
        let from = self
            .origin()
            .offset
            .checked_add(self.cursors.len() - 1)
            .ok_or(Error::Invalid)?;
        let added = facts.get(from..).ok_or(Error::Invalid)?;
        if self.cursors.len() + added.len() > MAX_STEPS {
            return Err(Error::Invalid);
        }
        for f in added {
            let next = self
                .cursors
                .last()
                .and_then(|c| c.next(f))
                .ok_or(Error::Invalid)?;
            self.cursors.push(next);
        }
        Ok(())
    }
    /// Called once per new committed visible event, or on recovery from the
    /// sealed journal. No source writes wait on a remote acknowledgement.
    pub fn update(&mut self, facts: &[Fact]) -> Result<()> {
        self.file.check()?;
        if self.stopped().is_none() && self.extend(facts).is_err() {
            self.close(Stop::Conflict)?;
        }
        Ok(())
    }
    pub fn answer(&mut self, request: &Pull, facts: &[Fact], live: bool) -> Result<Frame> {
        if &request.grant != self.grant() {
            return Ok(Frame::Closed {});
        }
        // A peer can report divergence even on the first acknowledgement.
        // Fence it before any fallible refresh of the ordinary checkpoint.
        if self.stopped().is_none()
            && request.resume.is_none()
            && self.file.previous.as_deref() != Some("")
            && request.saved.as_ref().is_some_and(|saved| {
                digest(&saved.digest)
                    && self
                        .origin()
                        .offered
                        .as_ref()
                        .is_some_and(|o| saved.seq <= o.seq)
                    && self.cursor(saved.seq).is_some_and(|known| known != saved)
            })
        {
            self.close(Stop::Conflict)?;
            return Ok(Frame::Conflict {});
        }
        self.update(facts)?;
        match self.stopped() {
            Some(Stop::Revoked) => return Ok(Frame::Closed {}),
            Some(Stop::Conflict) => return Ok(Frame::Conflict {}),
            None => {}
        }
        let old = self.origin().clone();
        let mut updated = old.clone();
        let frame = if let Some(saved) = &request.saved {
            // Only acknowledge a position previously offered to this reader.
            if request.resume.is_some()
                || self.cursor(saved.seq) != Some(saved)
                || old.offered.as_ref().is_none_or(|o| saved.seq > o.seq)
            {
                return Ok(Frame::Conflict {});
            }
            if old.ack.as_ref().is_none_or(|a| saved.seq > a.seq) {
                updated.ack = Some(saved.clone());
            }
            let start = saved.seq as usize;
            if start == self.cursors.len() {
                Frame::Current {
                    at: saved.clone(),
                    live,
                }
            } else {
                let end = (start + BATCH).min(self.cursors.len());
                let items = (start..end)
                    .map(|i| Item {
                        previous: self.cursors[i - 1].digest.clone(),
                        at: self.cursors[i].clone(),
                        change: facts[old.offset + i - 1].clone(),
                    })
                    .collect();
                if old.offered.as_ref().is_none_or(|o| end as u64 > o.seq) {
                    updated.offered = Some(self.cursors[end - 1].clone());
                }
                Frame::Delta { items }
            }
        } else {
            let index = match &request.resume {
                None => 0,
                Some(p) if p.manifest == old.image && p.next < old.image.parts => p.next,
                _ => return Ok(Frame::Conflict {}),
            };
            let segment =
                Segment::build(&old.image, index, &self.snapshot).ok_or(Error::Invalid)?;
            if index + 1 == old.image.parts && old.offered.is_none() {
                updated.offered = Some(old.image.at.clone());
            }
            Frame::Snapshot { segment }
        };
        if updated != old {
            self.file.record.side = Side::Source(updated);
            self.file.save()?;
        }
        Ok(frame)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Advance,
    Duplicate,
    Gap,
    Current { live: bool },
    Busy,
    Closed,
    Conflict,
}

impl CopyState {
    fn saved(&self) -> Option<Cursor> {
        self.trail.last().map(|digest| Cursor {
            seq: self.trail.len() as u64,
            digest: digest.clone(),
        })
    }
    fn resume(&self) -> Option<Progress> {
        self.staging.first().map(|s| Progress {
            manifest: s.manifest.clone(),
            next: self.staging.len(),
        })
    }
    fn segment(&mut self, grant: &Grant, segment: Segment) -> Outcome {
        if !segment.valid(grant) {
            return Outcome::Conflict;
        }
        let m = &segment.manifest;
        if self.image.is_some() {
            return if self.trail.first() == Some(&m.at.digest)
                && self.tags.get(segment.index) == Some(&segment.tag)
            {
                Outcome::Duplicate
            } else {
                Outcome::Conflict
            };
        }
        if self.staging.first().is_some_and(|s| s.manifest != *m) {
            return Outcome::Conflict;
        }
        if let Some(prior) = self.staging.get(segment.index) {
            return if *prior == segment {
                Outcome::Duplicate
            } else {
                Outcome::Conflict
            };
        }
        if segment.index != self.staging.len() {
            return Outcome::Gap;
        }
        let m = m.clone();
        self.staging.push(segment);
        if self.staging.len() != m.parts {
            return Outcome::Advance;
        }
        let bytes: String = self.staging.iter().map(|s| s.body.as_str()).collect();
        if Manifest::new(grant, &bytes).as_ref() != Some(&m) {
            return Outcome::Conflict;
        }
        let Ok(image) = serde_json::from_str::<Image>(&bytes) else {
            return Outcome::Conflict;
        };
        if !image.valid() || serde_json::to_string(&image).ok().as_ref() != Some(&bytes) {
            return Outcome::Conflict;
        }
        self.tags = self.staging.drain(..).map(|s| s.tag).collect();
        self.trail.push(m.at.digest);
        self.image = Some(image);
        Outcome::Advance
    }
    fn delta(&mut self, items: Vec<Item>) -> Outcome {
        if items.is_empty() || items.len() > BATCH {
            return Outcome::Conflict;
        }
        let Some(image) = self.image.as_mut() else {
            return Outcome::Gap;
        };
        let mut changed = false;
        for item in items {
            let Ok(seq) = usize::try_from(item.at.seq) else {
                return Outcome::Conflict;
            };
            if seq > self.trail.len() + 1 {
                return Outcome::Gap;
            }
            if !(2..=MAX_STEPS).contains(&seq) || self.trail[seq - 2] != item.previous {
                return Outcome::Conflict;
            }
            let prior = Cursor {
                seq: item.at.seq - 1,
                digest: item.previous,
            };
            if prior.next(&item.change).as_ref() != Some(&item.at) {
                return Outcome::Conflict;
            }
            if let Some(known) = self.trail.get(seq - 1) {
                if known != &item.at.digest {
                    return Outcome::Conflict;
                }
                continue;
            }
            if image.apply(&item.change).is_none() {
                return Outcome::Conflict;
            }
            self.trail.push(item.at.digest);
            changed = true;
        }
        if !changed {
            return Outcome::Duplicate;
        }
        if serde_json::to_vec(&image).map_or(true, |v| v.len() > MAX_IMAGE) {
            return Outcome::Conflict;
        }
        Outcome::Advance
    }
}

pub struct Replica<S> {
    file: FileState<S>,
    // Keep the most recent observation in memory for the tray. A restart can
    // conservatively show an earlier verified time for an unchanged cursor.
    recent_ms: Option<i64>,
}
pub struct Page<'a> {
    pub grant: &'a Grant,
    pub image: &'a Image,
    pub saved: Cursor,
    pub checked: Option<&'a Cursor>,
    pub checked_ms: Option<i64>,
}
impl<S: ViewSeal> Replica<S> {
    pub fn open(seal: S, grant: &Grant, pairing: &str) -> Result<Self> {
        let file = FileState::open(seal, grant, pairing, false, || {
            Ok(Side::Reader(CopyState::default()))
        })?;
        Ok(Self {
            file,
            recent_ms: None,
        })
    }
    /// Never create a view or activate a new permission through a status read.
    pub fn cached(seal: S, grant: &Grant, pairing: &str) -> Result<Self> {
        let raw = seal.load()?.ok_or(Error::Invalid)?;
        let record = read_record(&seal, &raw)?;
        if !matches!(record.side, Side::Reader(_)) {
            return Err(Error::Denied);
        }
        let mut file = FileState {
            seal,
            previous: Some(sha256_hex(&raw)),
            record,
        };
        if &file.record.grant != grant || file.record.pairing != pairing {
            file.close(Stop::Revoked)?;
            return Err(Error::Denied);
        }
        Ok(Self {
            file,
            recent_ms: None,
        })
    }
    fn copy(&self) -> &CopyState {
        let Side::Reader(data) = &self.file.record.side else {
            unreachable!()
        };
        data
    }
    pub fn stopped(&self) -> Option<Stop> {
        self.file.record.stopped
    }
    pub fn close(&mut self, why: Stop) -> Result<()> {
        self.file.close(why)
    }
    pub fn pull(&self) -> Result<Pull> {
        self.file.check()?;
        if self.stopped().is_some() {
            return Err(Error::Denied);
        }
        let state = self.copy();
        Ok(Pull {
            grant: self.file.record.grant.clone(),
            saved: state.saved(),
            resume: state.resume(),
        })
    }
    pub fn page(&self) -> Result<Option<Page<'_>>> {
        self.file.check()?;
        if self.stopped().is_some() {
            return Err(Error::Denied);
        }
        let state = self.copy();
        let Some(image) = state.image.as_ref() else {
            return Ok(None);
        };
        Ok(Some(Page {
            grant: &self.file.record.grant,
            image,
            saved: state.saved().ok_or(Error::Invalid)?,
            checked: state.checked.as_ref(),
            checked_ms: self.recent_ms.or(state.checked_ms),
        }))
    }
    /// A batch is indivisible. A gap discards the entire speculative prefix.
    /// The next signed pull is generated only from the committed checkpoint.
    pub fn accept(&mut self, reply: Reply, now_ms: i64) -> Result<Outcome> {
        if self.stopped().is_some() {
            return Err(Error::Denied);
        }
        // A signed terminal response must take effect even if the very
        // first checkpoint read fails. Never defer it to the next poll.
        if reply.grant != self.file.record.grant || matches!(reply.frame, Frame::Conflict {}) {
            self.close(Stop::Conflict)?;
            return Ok(Outcome::Conflict);
        }
        if matches!(reply.frame, Frame::Closed {}) {
            self.close(Stop::Revoked)?;
            return Ok(Outcome::Closed);
        }
        self.file.check()?;
        // A steady five-second poll must not rewrite a multi-MiB snapshot.
        // Persist every new cursor, and checkpoint unchanged time at most
        // every five minutes while this process continues to verify it.
        if let Frame::Current { at, live } = &reply.frame {
            let state = self.copy();
            if reply.grant == self.file.record.grant
                && state.checked.as_ref() == Some(at)
                && state.saved().as_ref() == Some(at)
                && (!*live || state.image.as_ref().is_some_and(|i| i.primary.is_some()))
                && state
                    .checked_ms
                    .is_some_and(|prior| (0..300_000).contains(&now_ms.saturating_sub(prior)))
            {
                self.recent_ms = Some(now_ms);
                return Ok(Outcome::Current { live: *live });
            }
        }
        let mut candidate = self.copy().clone();
        let outcome = if self.file.record.grant != reply.grant
            || !serde_json::to_vec(&reply).is_ok_and(|raw| fits(&raw))
        {
            Outcome::Conflict
        } else {
            match reply.frame {
                Frame::Snapshot { segment } => candidate.segment(&reply.grant, segment),
                Frame::Delta { items } => candidate.delta(items),
                Frame::Current { at, live }
                    if candidate.saved().as_ref() == Some(&at)
                        && (!live
                            || candidate
                                .image
                                .as_ref()
                                .is_some_and(|i| i.primary.is_some())) =>
                {
                    candidate.checked = Some(at);
                    candidate.checked_ms = Some(now_ms);
                    Outcome::Current { live }
                }
                Frame::Busy {} => Outcome::Busy,
                Frame::Closed {} => Outcome::Closed,
                _ => Outcome::Conflict,
            }
        };
        match outcome {
            Outcome::Closed => self.close(Stop::Revoked)?,
            Outcome::Conflict => self.close(Stop::Conflict)?,
            Outcome::Current { .. } | Outcome::Advance => {
                if matches!(outcome, Outcome::Current { .. }) {
                    self.recent_ms = None;
                } else if let Some(t) = self.recent_ms.take() {
                    candidate.checked_ms = Some(t);
                }
                self.file.record.side = Side::Reader(candidate);
                self.file.save()?;
            }
            _ => {}
        }
        Ok(outcome)
    }
}

/// Profiles initialized as mirrors can never double as a project writer, even
/// after their original authorization file was removed.
pub fn is_source<S: ViewSeal>(seal: &S) -> Result<bool> {
    let raw = seal.load()?.ok_or(Error::Invalid)?;
    Ok(matches!(read_record(seal, &raw)?.side, Side::Source(_)))
}
#[cfg(test)]
mod tests;

/// A switch to the standalone tray must not clear a recorded history hold.
pub fn disputed<S: ViewSeal>(seal: &S, project: &str) -> Result<bool> {
    let Some(raw) = seal.load()? else {
        return Ok(false);
    };
    let record = read_record(seal, &raw)?;
    if !matches!(record.side, Side::Source(_)) {
        return Err(Error::Denied);
    }
    Ok(record.grant.project == project && record.stopped == Some(Stop::Conflict))
}
