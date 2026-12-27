//! Local project journal. One owner thread and one private WAL, independent of the inbox.
//! The short external checkpoint is written before delivery. On interruption the only
//! permitted actions are recognizing the commit or fencing that operation as cancelled.
pub mod handoff;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::Duration;

use mesh_protocol::project::{
    id, valid_commit, valid_id, Binding, Change, Owner, Receipt, Record, Review, Version,
};
use mesh_protocol::{project_view::Fact, sha256_hex};
use rusqlite::{params, Connection, OpenFlags, TransactionBehavior};
use serde::{Deserialize, Serialize};
use thiserror::Error;

const APP: i64 = 0x414d5031;
const SCHEMA: &str = "CREATE TABLE events(seq INTEGER PRIMARY KEY, body TEXT NOT NULL CHECK(length(body)<=2048)) STRICT";

#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum Error {
    #[error("project binding or operation rejected")]
    Denied,
    #[error("project changed")]
    Changed,
    #[error("project database or checkpoint incompatible")]
    Invalid,
    #[error("project storage unavailable, check operation before continuing")]
    Uncertain,
}
impl From<rusqlite::Error> for Error {
    fn from(_: rusqlite::Error) -> Self {
        Self::Uncertain
    }
}
type Result<T> = std::result::Result<T, Error>;

/// Provided by the platform layer under an exclusive user-level lock. None is valid
/// only on creation, never when one of the two files has disappeared.
pub trait Seal {
    fn load(&self) -> Result<Option<Vec<u8>>>;
    fn save(&self, bytes: &[u8]) -> Result<()>;
}

#[derive(Serialize, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
struct Pending {
    operation: String,
    expected: Version,
    restrict: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    background: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    peer_restricted: bool,
    next: String,
}
impl Pending {
    fn cancellation(&self) -> Record {
        Record {
            operation: self.operation.clone(),
            expected: self.expected.clone(),
            change: Change::Cancelled {
                restrict: self.restrict,
                background: self.background,
                peer_restricted: self.peer_restricted,
            },
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Pin {
    version: u16,
    device: String,
    head: String,
    pending: Option<Pending>,
}

#[derive(Clone, Debug)]
pub struct State {
    pub binding: Binding,
    pub control: Option<handoff::Control>,
    pub version: Version,
    pub owner: Option<Owner>,
    pub paused: bool,
    pub reviews: Vec<Review>,
    pub last: Receipt,
    // Derived from the committed event itself, also on WAL replay. No second
    // transaction or asynchronous outbox can lose a change between commits.
    pub visible: Vec<Fact>,
}

#[derive(Default)]
struct Book {
    projects: BTreeMap<String, State>,
    receipts: BTreeMap<String, Receipt>,
    used_threads: BTreeSet<String>,
    used_instances: BTreeSet<String>,
}

fn digest(v: &str) -> bool {
    v.len() == 64 && valid_commit(v)
}

// Filter BEFORE allocating any view sequence or digest. In particular the
// only externally visible consequence of a fenced control can be a pause.
fn visible_change(change: &Change, was_paused: bool) -> Option<Fact> {
    Some(match change {
        Change::Designate { owner } => Fact::Assigned {
            short: owner.thread[..8].into(),
        },
        Change::Revoke => Fact::Vacant {},
        Change::Pause | Change::Cancelled { restrict: true, .. } if !was_paused => {
            Fact::Pause { paused: true }
        }
        Change::Resume => Fact::Pause { paused: false },
        Change::Submit { commit } => Fact::Pending {
            commit: commit.clone(),
        },
        Change::Seen { notice } => Fact::Seen { number: *notice },
        _ => return None,
    })
}

impl Book {
    fn start(&self, binding: &Binding) -> Result<Option<&State>> {
        let mut found = None;
        for state in self.projects.values() {
            if &state.binding == binding {
                found = Some(state);
            } else if state.binding.label == binding.label
                || state.binding.directory == binding.directory
            {
                return Err(Error::Denied);
            }
        }
        Ok(found)
    }

    fn check(&self, r: &Record) -> Result<()> {
        let v = &r.expected;
        if !valid_id(&r.operation)
            || !valid_id(&v.project)
            || self.receipts.contains_key(&r.operation)
        {
            return Err(Error::Denied);
        }
        if r.change.peer_restricted()
            && !self
                .projects
                .get(&v.project)
                .and_then(|s| s.control.as_ref())
                .is_some_and(|c| c.recovery || c.dispatch.is_some())
        {
            return Err(Error::Denied);
        }
        let Some(s) = self.projects.get(&v.project) else {
            if (v.revision, v.term, v.permissions) != (0, 0, 0) {
                return Err(Error::Changed);
            }
            return match &r.change {
                Change::EnrollDispatch { input, .. } if !input.valid() => Err(Error::Denied),
                Change::Enroll {
                    history,
                    permission,
                    ..
                }
                | Change::EnrollRecovery {
                    history,
                    permission,
                    ..
                }
                | Change::EnrollDispatch {
                    history,
                    permission,
                    ..
                } if !digest(history) || !digest(permission) => Err(Error::Denied),
                Change::Register { binding: b }
                | Change::Enroll { binding: b, .. }
                | Change::EnrollRecovery { binding: b, .. }
                | Change::EnrollDispatch { binding: b, .. }
                    if digest(&b.label)
                        && digest(&b.directory)
                        && digest(&b.host)
                        && self.start(b)?.is_none() =>
                {
                    Ok(())
                }
                Change::Cancelled {
                    restrict: false, ..
                } => Ok(()),
                _ => Err(Error::Denied),
            };
        };
        if *v != s.version {
            return Err(Error::Changed);
        }
        if s.control.as_ref().is_some_and(|c| !c.allows(&r.change)) {
            return Err(Error::Denied);
        }
        match &r.change {
            Change::Transfer { event } => self.check_transfer(s, event),
            Change::Recovery { event } => self.check_recovery(s, event),
            Change::Dispatch { event } => self.check_dispatch(s, event),
            Change::Designate { owner: o } if s.can_designate() && self.unused(o) => Ok(()),
            Change::Revoke if s.owner.is_some() => Ok(()),
            Change::Pause if !s.paused => Ok(()),
            Change::Resume if s.paused => Ok(()),
            Change::Submit { commit }
                if !s.paused
                    && s.owner.is_some()
                    && !handoff::capped(s)
                    && valid_commit(commit)
                    && !s.reviews.iter().any(|a| &a.commit == commit) =>
            {
                Ok(())
            }
            Change::Seen { notice }
                if !s.paused
                    && s.owner.is_some()
                    && s.reviews.iter().any(|a| a.number == *notice && !a.seen) =>
            {
                Ok(())
            }
            Change::Cancelled { .. } => Ok(()),
            _ => Err(Error::Denied),
        }
    }

    // Receipts, role, evidence and unread state are projections of the same durable row.
    fn apply(&mut self, r: Record) -> Result<Receipt> {
        self.check(&r)?;
        let mut effective = r.expected;
        effective.revision += 1;
        match r.change {
            Change::Register { .. }
            | Change::Enroll { .. }
            | Change::EnrollRecovery { .. }
            | Change::EnrollDispatch { .. } => {
                effective.permissions = 1;
            }
            Change::Designate { .. } | Change::Revoke => {
                effective.term += 1;
                effective.permissions += 1;
            }
            _ => {}
        }
        let mut receipt = Receipt {
            operation: r.operation,
            action: r.change.label(),
            effective: effective.clone(),
        };
        let control = match &r.change {
            Change::Enroll {
                history,
                permission,
                side,
                ..
            }
            | Change::EnrollRecovery {
                history,
                permission,
                side,
                ..
            }
            | Change::EnrollDispatch {
                history,
                permission,
                side,
                ..
            } => Some(handoff::Control::new(
                history.clone(),
                permission.clone(),
                *side,
                matches!(r.change, Change::EnrollRecovery { .. }),
                match &r.change {
                    Change::EnrollDispatch { input, .. } => Some(input.clone()),
                    _ => None,
                },
            )),
            _ => None,
        };
        if let Change::Register { binding }
        | Change::Enroll { binding, .. }
        | Change::EnrollRecovery { binding, .. }
        | Change::EnrollDispatch { binding, .. } = r.change
        {
            self.projects.insert(
                effective.project.clone(),
                State {
                    binding,
                    control,
                    version: effective,
                    owner: None,
                    paused: false,
                    reviews: Vec::new(),
                    last: receipt.clone(),
                    visible: Vec::new(),
                },
            );
        } else if let Some(s) = self.projects.get_mut(&effective.project) {
            let manual = !r.change.background();
            if let Some(c) = &mut s.control {
                if r.change.peer_restricted() {
                    // Apply this to a normal record AND the cancellation row
                    // recovered after a crash with only the intent on disk.
                    c.hold_for_peer();
                    s.paused = true;
                } else if r.change.restricts() {
                    c.restrict();
                }
                if matches!(r.change, Change::Designate { .. } | Change::Revoke) {
                    c.checkpoint = None;
                }
            } else if let Some(fact) = visible_change(&r.change, s.paused) {
                s.visible.push(fact);
            }
            match r.change {
                Change::Designate { owner } => {
                    self.used_threads.insert(owner.thread.clone());
                    self.used_instances.insert(owner.instance.clone());
                    s.owner = Some(owner);
                }
                Change::Revoke => s.owner = None,
                Change::Pause | Change::Cancelled { restrict: true, .. } => s.paused = true,
                Change::Resume => s.paused = false,
                Change::Submit { commit } => s.reviews.push(Review {
                    number: s.reviews.len() as u64 + 1,
                    commit,
                    seen: false,
                    submitted_at: effective.revision,
                }),
                Change::Seen { notice } => s.reviews[(notice - 1) as usize].seen = true,
                Change::Cancelled {
                    restrict: false, ..
                } => {}
                Change::Transfer { event } => {
                    if let mesh_protocol::handoff::Step::Reserve { owner, .. } = &*event {
                        self.used_threads.insert(owner.thread.clone());
                        self.used_instances.insert(owner.instance.clone());
                    }
                    handoff::apply(s, &mut effective, *event)?;
                    receipt.effective = effective.clone();
                }
                Change::Recovery { event } => {
                    if let mesh_protocol::recovery::Event::Take { owner, .. } = &*event {
                        self.used_threads.insert(owner.thread.clone());
                        self.used_instances.insert(owner.instance.clone());
                    }
                    handoff::recovery::apply(s, &mut effective, *event)?;
                    receipt.effective = effective.clone();
                }
                Change::Dispatch { event } => handoff::dispatch::apply(s, *event)?,
                Change::Register { .. }
                | Change::Enroll { .. }
                | Change::EnrollRecovery { .. }
                | Change::EnrollDispatch { .. } => {
                    return Err(Error::Invalid);
                }
            }
            if let Some(c) = s.control.as_mut().filter(|_| manual) {
                c.last_user = Some(receipt.clone());
            }
            s.version = effective;
            s.last = receipt.clone();
        }
        self.receipts
            .insert(receipt.operation.clone(), receipt.clone());
        Ok(receipt)
    }
}

pub struct Journal<S> {
    db: Connection,
    seal: S,
    pin: Pin,
    count: i64,
    data_version: i64,
    book: Book,
    writable: bool,
}

fn chain(previous: &str, body: &str) -> String {
    sha256_hex(format!("agent-mesh/project/1/{previous}/{body}").as_bytes())
}
fn body(record: &Record) -> Result<String> {
    serde_json::to_string(record).map_err(|_| Error::Invalid)
}

impl<S: Seal> Journal<S> {
    pub fn open(path: &Path, seal: S) -> Result<Self> {
        if rusqlite::version_number() < crate::schema::MIN_SQLITE_VERSION_NUMBER {
            return Err(Error::Invalid);
        }
        let saved = seal.load()?;
        let new = saved.is_none();
        if !new && path.metadata().map_err(|_| Error::Invalid)?.len() == 0 {
            return Err(Error::Invalid);
        }
        let db = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX
                | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        db.busy_timeout(Duration::from_millis(350))?;
        db.execute_batch(
            "PRAGMA trusted_schema=OFF; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;",
        )?;
        let pragma = |q| db.query_row(q, [], |row| row.get::<_, i64>(0));
        // Only an explicit first-boot marker permits an unsealed, empty schema.
        if new
            && pragma("PRAGMA application_id")? == 0
            && pragma("PRAGMA user_version")? == 0
            && pragma("SELECT count(*) FROM sqlite_schema")? == 0
        {
            db.execute_batch(&format!("BEGIN IMMEDIATE; PRAGMA application_id={APP}; PRAGMA user_version=1; {SCHEMA}; COMMIT;"))?;
        }
        if pragma("PRAGMA application_id")? != APP
            || pragma("PRAGMA user_version")? != 1
            || pragma("SELECT count(*) FROM sqlite_schema")? != 1
            || db.query_row(
                "SELECT sql FROM sqlite_schema WHERE type='table' AND name='events'",
                [],
                |r| r.get::<_, String>(0),
            )? != SCHEMA
            || db.query_row("PRAGMA quick_check", [], |r| r.get::<_, String>(0))? != "ok"
        {
            return Err(Error::Invalid);
        }
        if db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get::<_, String>(0))? != "wal" {
            return Err(Error::Invalid);
        }
        if new && pragma("SELECT count(*) FROM events")? != 0 {
            return Err(Error::Invalid);
        }
        let data_version = pragma("PRAGMA data_version")?;
        let pin: Pin = match saved {
            None => {
                let device = id();
                Pin {
                    version: 1,
                    head: chain(&device, "origin"),
                    device,
                    pending: None,
                }
            }
            Some(raw) => serde_json::from_slice(&raw).map_err(|_| Error::Invalid)?,
        };
        if pin.version != 1 || !valid_id(&pin.device) || !digest(&pin.head) {
            return Err(Error::Invalid);
        }
        let mut head = chain(&pin.device, "origin");
        let mut before_last = None;
        let mut book = Book::default();
        let mut count = 0;
        {
            let mut stmt = db.prepare("SELECT seq,body FROM events ORDER BY seq")?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                count += 1;
                if row.get::<_, i64>(0)? != count {
                    return Err(Error::Invalid);
                }
                let raw: String = row.get(1)?;
                let record: Record = serde_json::from_str(&raw).map_err(|_| Error::Invalid)?;
                if body(&record)? != raw {
                    return Err(Error::Invalid);
                }
                book.apply(record).map_err(|_| Error::Invalid)?;
                let next = chain(&head, &raw);
                before_last = Some(head);
                head = next;
            }
        }
        let mut this = Self {
            db,
            seal,
            pin,
            count,
            book,
            data_version,
            writable: true,
        };
        match this.pin.pending.take() {
            None if head != this.pin.head => return Err(Error::Invalid),
            None if new => this.save_pin()?,
            None => {}
            Some(p) if head == this.pin.head => {
                // This process owns the lock. No old producer can deliver a late write.
                let cancelled = p.cancellation();
                this.book.check(&cancelled)?;
                this.insert(cancelled, || true)?;
            }
            Some(p) => {
                let cancelled = chain(&this.pin.head, &body(&p.cancellation())?);
                if before_last.as_ref() != Some(&this.pin.head)
                    || (head != p.next && head != cancelled)
                    || this.receipt(&p.expected.project, &p.operation).is_none()
                {
                    return Err(Error::Invalid);
                }
                this.pin.head = head;
                this.save_pin()?;
            }
        }
        Ok(this)
    }

    pub fn device(&self) -> &str {
        &self.pin.device
    }
    /// Another writer or a changed checkpoint invalidates the entire live projection.
    pub fn check(&self) -> Result<()> {
        let bytes = serde_json::to_vec(&self.pin).map_err(|_| Error::Invalid)?;
        if !self.writable
            || self.seal.load()?.as_ref() != Some(&bytes)
            || self
                .db
                .query_row("PRAGMA data_version", [], |r| r.get::<_, i64>(0))?
                != self.data_version
        {
            return Err(Error::Invalid);
        }
        Ok(())
    }
    pub fn find(&self, b: &Binding) -> Result<Option<&State>> {
        self.book.start(b)
    }
    pub fn receipt(&self, project: &str, operation: &str) -> Option<&Receipt> {
        self.book
            .receipts
            .get(operation)
            .filter(|r| r.effective.project == project)
    }
    #[cfg(test)]
    fn register(&mut self, binding: Binding) -> Result<Receipt> {
        self.register_if(binding, || true)
    }
    pub fn register_if(
        &mut self,
        binding: Binding,
        allowed: impl FnMut() -> bool,
    ) -> Result<Receipt> {
        self.commit(
            Record {
                operation: id(),
                expected: Version {
                    project: id(),
                    revision: 0,
                    term: 0,
                    permissions: 0,
                },
                change: Change::Register { binding },
            },
            allowed,
        )
    }

    /// A local stop from an older screen may only fence its own number and pause.
    /// It cannot revoke the new owner, grant authority or impersonate a current request.
    pub fn fence_stale_stop(&mut self, operation: String, observed: &Version) -> Result<Receipt> {
        let current = &self
            .book
            .projects
            .get(&observed.project)
            .ok_or(Error::Denied)?
            .version;
        if observed.revision >= current.revision {
            return Err(Error::Changed);
        }
        let cancelled = Record {
            operation,
            expected: current.clone(),
            change: Change::Cancelled {
                restrict: true,
                background: false,
                peer_restricted: false,
            },
        };
        self.append(cancelled, || true)
    }
    fn save_pin(&self) -> Result<()> {
        let data = serde_json::to_vec(&self.pin).map_err(|_| Error::Uncertain)?;
        self.seal.save(&data)
    }

    /// Called only by the coordinator. A failed write poisons this instance until reopen.
    /// Recheck local files and gates before insert. Never wait for a host reply.
    pub fn commit(&mut self, r: Record, still_allowed: impl FnMut() -> bool) -> Result<Receipt> {
        if matches!(r.change, Change::Cancelled { .. }) {
            return Err(Error::Denied);
        }
        self.append(r, still_allowed)
    }
    fn append(&mut self, r: Record, mut still_allowed: impl FnMut() -> bool) -> Result<Receipt> {
        if !self.writable {
            return Err(Error::Uncertain);
        }
        self.check()?;
        self.book.check(&r)?;
        if body(&r)?.len() > 2048 {
            return Err(Error::Denied);
        }
        if !still_allowed() {
            return Err(Error::Changed);
        }
        self.writable = false;
        self.pin.pending = Some(Pending {
            operation: r.operation.clone(),
            expected: r.expected.clone(),
            restrict: r.change.restricts(),
            background: r.change.background(),
            peer_restricted: r.change.peer_restricted(),
            next: chain(&self.pin.head, &body(&r)?),
        });
        self.save_pin().map_err(|_| Error::Uncertain)?;
        let receipt = self
            .insert(r, still_allowed)
            .map_err(|_| Error::Uncertain)?;
        self.writable = true;
        Ok(receipt)
    }

    fn insert(&mut self, mut r: Record, mut allowed: impl FnMut() -> bool) -> Result<Receipt> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if tx.query_row("PRAGMA data_version", [], |r| r.get::<_, i64>(0))? != self.data_version
            || tx.query_row("SELECT coalesce(max(seq),0) FROM events", [], |row| {
                row.get::<_, i64>(0)
            })? != self.count
        {
            return Err(Error::Invalid);
        }
        if !allowed() {
            r.change = Change::Cancelled {
                restrict: r.change.restricts(),
                background: r.change.background(),
                peer_restricted: r.change.peer_restricted(),
            };
        }
        let raw = body(&r)?;
        tx.execute(
            "INSERT INTO events(seq,body) VALUES(?1,?2)",
            params![self.count + 1, raw],
        )?;
        tx.commit()?;
        self.count += 1;
        self.pin.pending = None;
        self.pin.head = chain(&self.pin.head, &raw);
        self.save_pin()?;
        self.book.apply(r)
    }
}

#[cfg(test)]
mod tests {
    mod transfers;
    use super::*;
    use std::cell::Cell;
    use std::fs;
    use std::path::PathBuf;
    use std::rc::Rc;
    use tempfile::TempDir;

    #[derive(Clone)]
    struct TestSeal {
        path: PathBuf,
        // Simulate loss after the intent, or after the transaction.
        stop: Rc<Cell<u8>>,
    }
    impl Seal for TestSeal {
        fn load(&self) -> Result<Option<Vec<u8>>> {
            Ok(self.path.exists().then(|| fs::read(&self.path).unwrap()))
        }
        fn save(&self, data: &[u8]) -> Result<()> {
            let fault = self.stop.replace(0);
            if fault == 2 {
                self.stop.set(3);
            }
            if fault == 3 {
                return Err(Error::Uncertain);
            }
            fs::write(&self.path, data).unwrap();
            if fault == 1 {
                return Err(Error::Uncertain);
            }
            Ok(())
        }
    }
    fn test_dir() -> (TempDir, PathBuf, TestSeal) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap().join("projects.sqlite");
        fs::File::create_new(&path).unwrap();
        let seal = TestSeal {
            path: dir.path().join("seal"),
            stop: Rc::default(),
        };
        (dir, path, seal)
    }
    fn binding(n: u8) -> Binding {
        Binding {
            label: sha256_hex(&[1, n]),
            directory: sha256_hex(&[2, n]),
            host: sha256_hex(b"host"),
        }
    }
    fn appoint(n: u8) -> Change {
        Change::Designate {
            owner: Owner {
                thread: sha256_hex(&[3, n]),
                instance: sha256_hex(&[4, n]),
            },
        }
    }
    fn command(j: &Journal<TestSeal>, n: u8, change: Change) -> Record {
        Record {
            operation: id(),
            expected: j.find(&binding(n)).unwrap().unwrap().version.clone(),
            change,
        }
    }
    fn apply(j: &mut Journal<TestSeal>, n: u8, change: Change) -> Result<Receipt> {
        j.commit(command(j, n, change), || true)
    }
    fn submit() -> Change {
        Change::Submit {
            commit: "a".repeat(40),
        }
    }

    #[test]
    fn project_view_filters_private_events_and_recovers_an_unpublished_commit() {
        let (_d, db, seal) = test_dir();
        let mut j = Journal::open(&db, seal.clone()).unwrap();
        j.register(binding(1)).unwrap();
        j.register(binding(2)).unwrap();
        apply(&mut j, 1, appoint(1)).unwrap();
        let before = j.find(&binding(1)).unwrap().unwrap().visible.clone();
        let mut calls = 0;
        let hidden = j
            .commit(command(&j, 1, submit()), || {
                calls += 1;
                calls == 1
            })
            .unwrap();
        assert_eq!(hidden.action, "cancelled");
        apply(&mut j, 2, appoint(2)).unwrap();
        apply(&mut j, 2, submit()).unwrap();
        assert_eq!(j.find(&binding(1)).unwrap().unwrap().visible, before);
        apply(&mut j, 1, submit()).unwrap();
        // Crash after the SQLite commit, before publishing the source seal.
        seal.stop.set(2);
        assert!(apply(&mut j, 1, Change::Seen { notice: 1 }).is_err());
        drop(j);
        let mut j = Journal::open(&db, seal).unwrap();
        let state = j.find(&binding(1)).unwrap().unwrap();
        assert_eq!(state.visible.len(), 3);
        assert_eq!(state.version.revision, 5);
        let raw = serde_json::to_string(&state.visible).unwrap();
        for secret in [
            hidden.operation.as_str(),
            state.owner.as_ref().unwrap().thread.as_str(),
            &state.binding.directory,
            &state.last.operation,
            "revision",
            "operation",
            "submitted_at",
            "cancelled",
        ] {
            assert!(!raw.contains(secret));
        }
        let mut calls = 0;
        j.commit(command(&j, 1, Change::Pause), || {
            calls += 1;
            calls == 1
        })
        .unwrap();
        assert_eq!(
            j.find(&binding(1)).unwrap().unwrap().visible.last(),
            Some(&Fact::Pause { paused: true })
        );
        let mut calls = 0;
        j.commit(command(&j, 1, Change::Revoke), || {
            calls += 1;
            calls == 1
        })
        .unwrap();
        assert_eq!(j.find(&binding(1)).unwrap().unwrap().visible.len(), 4);
    }

    #[test]
    fn only_an_unsealed_empty_first_schema_can_finish_initialization() {
        let (_dir, path, s) = test_dir();
        s.stop.set(3);
        assert!(matches!(
            Journal::open(&path, s.clone()),
            Err(Error::Uncertain)
        ));
        assert!(path.metadata().unwrap().len() > 0);
        assert!(!s.path.exists());
        let mut j = Journal::open(&path, s.clone()).unwrap();
        assert!(j.find(&binding(1)).unwrap().is_none());
        j.register(binding(1)).unwrap();
        drop(j);
        fs::remove_file(&s.path).unwrap();
        assert!(matches!(Journal::open(&path, s), Err(Error::Invalid)));
    }

    #[test]
    fn same_number_different_projects_and_history_are_isolated() {
        let (_dir, path, s) = test_dir();
        let mut j = Journal::open(&path, s.clone()).unwrap();
        for n in [1, 2] {
            j.register(binding(n)).unwrap();
            assert_eq!(apply(&mut j, n, submit()), Err(Error::Denied));
            if n == 2 {
                assert_eq!(apply(&mut j, 2, appoint(1)), Err(Error::Denied));
            }
            apply(&mut j, n, appoint(n)).unwrap();
            apply(&mut j, n, submit()).unwrap();
            assert_eq!(apply(&mut j, n, submit()), Err(Error::Denied));
        }
        let mut changed = binding(1);
        changed.directory = binding(2).directory;
        assert!(matches!(j.find(&changed), Err(Error::Denied)));
        let old = command(&j, 1, Change::Seen { notice: 1 });
        let receipt = j.commit(old.clone(), || true).unwrap();
        assert_eq!(j.commit(old, || true), Err(Error::Denied));
        assert_eq!(
            apply(&mut j, 1, Change::Seen { notice: 1 }),
            Err(Error::Denied)
        );
        drop(j);
        let j = Journal::open(&path, s).unwrap();
        let a = j.find(&binding(1)).unwrap().unwrap();
        let b = j.find(&binding(2)).unwrap().unwrap();
        assert_eq!(a.reviews.len(), 1);
        assert!(a.reviews[0].seen);
        assert!(!b.reviews[0].seen);
        assert_eq!(
            j.receipt(&a.version.project, &receipt.operation),
            Some(&receipt)
        );
        assert!(j.receipt(&b.version.project, &receipt.operation).is_none());
    }
    #[test]
    fn pause_revoke_and_reopen_never_grant_old_authority() {
        let (_dir, path, s) = test_dir();
        let mut j = Journal::open(&path, s.clone()).unwrap();
        j.register(binding(1)).unwrap();
        let stale = command(&j, 1, appoint(2));
        apply(&mut j, 1, appoint(1)).unwrap();
        assert_eq!(j.commit(stale, || true), Err(Error::Changed));
        let old = command(&j, 1, submit());
        apply(&mut j, 1, Change::Pause).unwrap();
        assert_eq!(apply(&mut j, 1, submit()), Err(Error::Denied));
        apply(&mut j, 1, Change::Revoke).unwrap();
        drop(j);
        let mut j = Journal::open(&path, s).unwrap();
        assert_eq!(apply(&mut j, 1, appoint(2)), Err(Error::Denied));
        apply(&mut j, 1, Change::Resume).unwrap();
        assert_eq!(apply(&mut j, 1, appoint(1)), Err(Error::Denied));
        let current = apply(&mut j, 1, appoint(2)).unwrap();
        assert_eq!(current.effective.term, 3);
        assert_eq!(j.commit(old, || true), Err(Error::Changed));
        assert!(j.find(&binding(1)).unwrap().unwrap().reviews.is_empty());
    }
    #[test]
    fn stale_revoke_is_never_applied_to_a_later_owner() {
        let (_dir, path, seal) = test_dir();
        let mut j = Journal::open(&path, seal.clone()).unwrap();
        j.register(binding(1)).unwrap();
        apply(&mut j, 1, appoint(1)).unwrap();
        let stale = command(&j, 1, Change::Revoke);
        apply(&mut j, 1, Change::Revoke).unwrap();
        apply(&mut j, 1, appoint(2)).unwrap();
        let before = j.find(&binding(1)).unwrap().unwrap().clone();
        let r = j
            .fence_stale_stop(stale.operation.clone(), &stale.expected)
            .unwrap();
        assert_eq!(r.action, "cancelled");
        assert_eq!(
            j.fence_stale_stop(stale.operation, &stale.expected),
            Err(Error::Denied)
        );
        drop(j);
        let j = Journal::open(&path, seal).unwrap();
        let state = j.find(&binding(1)).unwrap().unwrap();
        assert!(state.paused);
        assert_eq!(state.owner, before.owner);
        assert_eq!(state.version.term, before.version.term);
        assert_eq!(state.last, r);
    }

    #[test]
    fn recover_only_by_original_number_on_both_sides_of_commit() {
        for fault in [1, 2] {
            let (_dir, path, s) = test_dir();
            let mut j = Journal::open(&path, s.clone()).unwrap();
            j.register(binding(1)).unwrap();
            apply(&mut j, 1, appoint(1)).unwrap();
            let req = command(&j, 1, submit());
            s.stop.set(fault);
            assert_eq!(j.commit(req.clone(), || true), Err(Error::Uncertain));
            assert_eq!(apply(&mut j, 1, submit()), Err(Error::Uncertain));
            drop(j);
            for _ in 0..2 {
                let mut j = Journal::open(&path, s.clone()).unwrap();
                let receipt = j.receipt(&req.expected.project, &req.operation).unwrap();
                assert_eq!(
                    receipt.action,
                    if fault == 1 { "cancelled" } else { "submit" }
                );
                assert_eq!(
                    j.find(&binding(1)).unwrap().unwrap().reviews.len(),
                    usize::from(fault == 2)
                );
                assert_eq!(j.commit(req.clone(), || true), Err(Error::Denied));
            }
        }
    }

    #[test]
    fn interrupted_pause_fences_late_writes_even_if_fence_itself_is_interrupted() {
        let (_dir, path, s) = test_dir();
        let mut j = Journal::open(&path, s.clone()).unwrap();
        j.register(binding(1)).unwrap();
        apply(&mut j, 1, appoint(1)).unwrap();
        s.stop.set(1);
        assert_eq!(apply(&mut j, 1, Change::Pause), Err(Error::Uncertain));
        drop(j);
        s.stop.set(3);
        assert!(matches!(
            Journal::open(&path, s.clone()),
            Err(Error::Uncertain)
        ));
        let mut j = Journal::open(&path, s).unwrap();
        assert!(j.find(&binding(1)).unwrap().unwrap().paused);
        assert_eq!(apply(&mut j, 1, submit()), Err(Error::Denied));
    }
    #[test]
    fn stale_file_edited_schema_and_missing_checkpoint_stop_writes() {
        for corruption in 0..5 {
            let (_dir, path, s) = test_dir();
            let mut j = Journal::open(&path, s.clone()).unwrap();
            j.register(binding(1)).unwrap();
            let old = fs::read(&s.path).unwrap();
            apply(&mut j, 1, appoint(1)).unwrap();
            drop(j);
            match corruption {
                0 => fs::write(&s.path, old).unwrap(),
                1 => fs::remove_file(&s.path).unwrap(),
                2 => Connection::open(&path)
                    .unwrap()
                    .execute_batch("PRAGMA user_version=2")
                    .unwrap(),
                3 => Connection::open(&path)
                    .unwrap()
                    .execute_batch("CREATE TABLE other(x)")
                    .unwrap(),
                _ => Connection::open(&path)
                    .unwrap()
                    .execute_batch("DELETE FROM events WHERE seq=2")
                    .unwrap(),
            }
            assert!(matches!(Journal::open(&path, s), Err(Error::Invalid)));
        }
    }
    #[test]
    fn changed_files_while_running_block_the_next_commit() {
        for replace_pin in [true, false] {
            let (_dir, path, s) = test_dir();
            let mut j = Journal::open(&path, s.clone()).unwrap();
            j.register(binding(1)).unwrap();
            if replace_pin {
                fs::write(&s.path, b"stale").unwrap();
            } else {
                Connection::open(&path)
                    .unwrap()
                    .execute_batch("PRAGMA user_version=2")
                    .unwrap();
            }
            assert_eq!(j.check(), Err(Error::Invalid));
            assert_eq!(apply(&mut j, 1, appoint(1)), Err(Error::Invalid));
        }
    }
    #[test]
    fn second_gate_check_is_durable_and_cannot_be_replayed() {
        let (_dir, path, s) = test_dir();
        let mut j = Journal::open(&path, s.clone()).unwrap();
        j.register(binding(1)).unwrap();
        let req = command(&j, 1, appoint(1));
        let open = Cell::new(true);
        assert_eq!(
            j.commit(req.clone(), || open.replace(false))
                .unwrap()
                .action,
            "cancelled"
        );
        drop(j);
        let mut j = Journal::open(&path, s).unwrap();
        assert_eq!(j.commit(req, || true), Err(Error::Denied));
        assert!(j.find(&binding(1)).unwrap().unwrap().owner.is_none());
    }
}
