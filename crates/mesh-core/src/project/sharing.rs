//! An explicit local grant binds a pair of *pinned* devices to one project and
//! one projection. Re-read both files for every disclosure, including retries.
use super::{Controller, Gate, Policy};
use mesh_platform::{
    load_verified_config,
    project_view::{grant_bytes, initialized, ViewHome, GRANT_FILE},
};
use mesh_protocol::{
    project_view::{history, Frame, Grant, Pull, Reply},
    sha256_hex, MeshConfig,
};
use mesh_store::{
    project::{Error, Seal},
    project_view::{close_existing, Publisher, Stop, ViewSeal},
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    path::Path,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
};

pub(super) struct LocalFile(pub ViewHome);
impl Seal for LocalFile {
    fn load(&self) -> Result<Option<Vec<u8>>, Error> {
        self.0.load().map_err(|_| Error::Invalid)
    }
    fn save(&self, bytes: &[u8]) -> Result<(), Error> {
        self.0.save(bytes).map_err(|_| Error::Uncertain)
    }
}

impl ViewSeal for LocalFile {
    fn fence(&self) -> Result<Option<(u64, Stop)>, Error> {
        let guard = self.0.fence().map_err(|_| Error::Invalid)?;
        Ok(guard.map(|(epoch, conflict)| {
            (
                epoch,
                if conflict {
                    Stop::Conflict
                } else {
                    Stop::Revoked
                },
            )
        }))
    }
    fn restrict(&self, epoch: u64, why: Stop) -> Result<(), Error> {
        self.0
            .restrict(epoch, why == Stop::Conflict)
            .map_err(|_| Error::Uncertain)
    }
}

// A publisher can be discarded and re-opened by the actor. Its only
// in-memory stop must outlive that publisher if *both* disk writes fail.
#[derive(Clone)]
struct PendingStop {
    identity: String,
    epoch: u64,
    reason: Stop,
}
#[derive(Default, Clone)]
struct Stops(Arc<Mutex<Option<PendingStop>>>);
impl Stops {
    fn record(&self, pending: Option<PendingStop>) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = pending;
    }
    fn flush(&self, data: &Path) -> Result<(), Error> {
        // Never hold the in-memory latch over a file operation. Only the
        // single project actor records or completes a stop.
        let pending = self.0.lock().unwrap_or_else(|e| e.into_inner()).clone();
        if let Some(stop) = pending {
            let home = ViewHome::open(data, false).map_err(|_| Error::Invalid)?;
            if home.identity() != stop.identity {
                return Err(Error::Invalid);
            }
            let file = LocalFile(home);
            file.restrict(stop.epoch, stop.reason)?;
            if file.fence()? != Some((stop.epoch, stop.reason)) {
                return Err(Error::Uncertain);
            }
            self.record(None);
        }
        Ok(())
    }
}
struct SourceFile {
    disk: LocalFile,
    stops: Stops,
}
impl Seal for SourceFile {
    fn load(&self) -> Result<Option<Vec<u8>>, Error> {
        self.disk.load()
    }
    fn save(&self, bytes: &[u8]) -> Result<(), Error> {
        self.disk.save(bytes)
    }
}
impl ViewSeal for SourceFile {
    fn fence(&self) -> Result<Option<(u64, Stop)>, Error> {
        self.disk.fence()
    }
    fn restrict(&self, epoch: u64, reason: Stop) -> Result<(), Error> {
        self.stops.record(Some(PendingStop {
            identity: self.disk.0.identity().into(),
            epoch,
            reason,
        }));
        self.disk.restrict(epoch, reason)?;
        self.stops.record(None);
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Permission {
    grant: Grant,
    source_node: String,
    reader_node: String,
}
#[derive(Clone, PartialEq, Eq)]
pub(super) struct Pair {
    source: bool,
    pub(super) grant: Grant,
    pub(super) endpoint: String,
}
pub(crate) fn endpoint(cfg: &MeshConfig, peer: &str) -> Option<String> {
    let other = cfg.peers.get(peer)?;
    // Bind to the actual configuration used for authentication, not just a
    // string host name that may have been reassigned on reload.
    Some(sha256_hex(
        &serde_json::to_vec(&(
            "project-pair-1",
            &cfg.host,
            &cfg.bind_tailscale_ip,
            cfg.port,
            &cfg.self_node_id,
            peer,
            other,
        ))
        .ok()?,
    ))
}
impl Pair {
    pub(super) fn load(data: &Path, source: bool) -> Option<(Self, MeshConfig)> {
        if !super::pair::separate(data) {
            return None;
        }
        let permission: Permission = serde_json::from_slice(&grant_bytes(data).ok()?).ok()?;
        let cfg = load_verified_config(&data.join("config.json")).ok()?;
        let Permission {
            grant,
            source_node,
            reader_node,
        } = permission;
        if !grant.valid()
            || source_node.trim().is_empty()
            || reader_node.trim().is_empty()
            || source_node == reader_node
        {
            return None;
        }
        let (us, peer, local, remote) = if source {
            (&grant.source, &grant.reader, source_node, reader_node)
        } else {
            (&grant.reader, &grant.source, reader_node, source_node)
        };
        if us != &cfg.host
            || cfg.self_node_id.as_ref() != Some(&local)
            || cfg.peers.get(peer)?.node_id.as_ref() != Some(&remote)
        {
            return None;
        }
        if !source
            && (!cfg.allowed_folders.is_empty()
                || cfg.allow_start_session
                || cfg.allow_codex_exec_resume
                || data.join("state.sqlite").try_exists().unwrap_or(true))
        {
            return None;
        }
        let endpoint = endpoint(&cfg, peer)?;
        Some((
            Self {
                grant,
                endpoint,
                source,
            },
            cfg,
        ))
    }
    pub(super) fn open(&self, data: &Path) -> Result<(LocalFile, String), Error> {
        let home = if self.source {
            ViewHome::open(data, true)
        } else {
            ViewHome::open_reader(data, true)
        }
        .map_err(|_| Error::Invalid)?;
        let pin =
            sha256_hex(format!("view-location-1/{}/{}", home.identity(), self.endpoint).as_bytes());
        Ok((LocalFile(home), pin))
    }
}
pub(super) fn revoke(data: &Path) -> Result<(), Error> {
    if initialized(data) {
        let home = ViewHome::open(data, false).map_err(|_| Error::Invalid)?;
        close_existing(LocalFile(home), Stop::Revoked)?;
    }
    Ok(())
}

#[derive(Default, PartialEq, Eq, Clone)]
enum Status {
    #[default]
    Off,
    OtherProject,
    Closed,
    Conflict,
    Active {
        reader: String,
        epoch: u64,
        current: u64,
        ack: u64,
    },
}
struct Active {
    pair: Pair,
    publisher: Publisher<SourceFile>,
    // One live flag per activation. A queued reply can never acquire a
    // replacement flag when the same bytes reappear in the grant file.
    available: Arc<AtomicBool>,
}
impl Drop for Active {
    fn drop(&mut self) {
        self.available.store(false, Ordering::Release);
    }
}
#[derive(Default)]
pub(super) struct Sharing {
    active: Option<Active>,
    stops: Stops,
    revoke_pending: bool,
    status: Status,
}
fn disputed(data: &Path, project: &str) -> Result<bool, Error> {
    if !initialized(data) {
        return Ok(false);
    }
    let file = LocalFile(ViewHome::open(data, false).map_err(|_| Error::Invalid)?);
    mesh_store::project_view::disputed(&file, project)
}
impl Sharing {
    pub(super) fn frozen(&self) -> bool {
        self.status == Status::Conflict
    }
    pub(super) fn status(&self) -> Value {
        match &self.status {
            Status::Off | Status::OtherProject => json!({"state":"off"}),
            Status::Closed => json!({"state":"closed"}),
            Status::Conflict => json!({"state":"conflict"}),
            Status::Active {
                reader,
                epoch,
                current,
                ack,
            } => json!({
                "state":"sharing","reader":reader,"epoch":epoch,
                "visible":current,"confirmed":ack,"outstanding":current-ack,"takeover":false
            }),
        }
    }
    pub(super) fn line(&self) -> Option<String> {
        match &self.status {
            Status::Off | Status::OtherProject => None,
            Status::Closed => Some("只读同步已关闭 · 请核对两端授权版本".into()),
            Status::Conflict => Some("历史待核实 · 已挡住新增动作，请保留两端记录".into()),
            Status::Active {
                reader,
                epoch,
                current,
                ack,
            } => Some(format!(
                "{reader} 只读 · 授权 {epoch} · 已确认 {ack} · 待同步 {}",
                current - ack
            )),
        }
    }
    fn refresh(
        &mut self,
        policy: &Policy,
        project: &str,
        lineage: &str,
        facts: &[mesh_protocol::project_view::Fact],
    ) -> Result<Status, Error> {
        // Even if the old grant has already been put back, finish the
        // observed stop before considering any permission or issuing a reply.
        self.stops.flush(&policy.data)?;
        if self.revoke_pending {
            revoke(&policy.data)?;
            self.revoke_pending = false;
        }
        let Some(router) = &policy.router else {
            return Ok(if disputed(&policy.data, project)? {
                Status::Conflict
            } else {
                Status::Off
            });
        };
        let data = &policy.data;
        let supplied = Pair::load(data, true).map(|p| p.0);
        let other = supplied
            .as_ref()
            .is_some_and(|p| p.grant.project != project);
        let valid = supplied.filter(|pair| {
            pair.grant.project == project
                && pair.grant.history == lineage
                && endpoint(&router.config(), &pair.grant.reader).as_ref() == Some(&pair.endpoint)
        });
        if self.active.as_ref().is_some_and(|a| {
            Some(&a.pair) != valid.as_ref()
                || (a.publisher.stopped().is_none() && !a.available.load(Ordering::Acquire))
        }) {
            let mut old = self.active.take().ok_or(Error::Invalid)?;
            old.available.store(false, Ordering::Release);
            old.publisher.close(Stop::Revoked)?;
        }
        // An already registered local project can share the profile. Its
        // selection neither revokes the other project nor publishes our rows.
        if other {
            return Ok(if disputed(data, project)? {
                Status::Conflict
            } else {
                Status::OtherProject
            });
        }
        let Some(pair) = valid else {
            if !data.join(GRANT_FILE).try_exists().unwrap_or(true) && !initialized(data) {
                return Ok(Status::Off);
            }
            if self.status != Status::Closed {
                self.revoke_pending = true;
                revoke(data)?;
                self.revoke_pending = false;
                if disputed(data, project)? {
                    return Ok(Status::Conflict);
                }
            }
            return Ok(Status::Closed);
        };
        if self.active.is_none() {
            let (home, pin) = pair.open(data)?;
            let publisher = match Publisher::open(
                SourceFile {
                    disk: home,
                    stops: self.stops.clone(),
                },
                &pair.grant,
                &pin,
                facts,
            ) {
                Ok(p) => p,
                Err(Error::Denied) => {
                    return Ok(if disputed(data, project)? {
                        Status::Conflict
                    } else {
                        Status::Closed
                    })
                }
                Err(e) => return Err(e),
            };
            self.active = Some(Active {
                pair,
                publisher,
                available: Arc::new(AtomicBool::new(true)),
            });
        }
        let Active {
            pair: p,
            publisher,
            available,
        } = self.active.as_mut().ok_or(Error::Invalid)?;
        publisher.update(facts)?;
        if publisher.stopped().is_some() {
            available.store(false, Ordering::Release);
        }
        Ok(match publisher.stopped() {
            Some(Stop::Conflict) => Status::Conflict,
            Some(Stop::Revoked) => Status::Closed,
            None => {
                let (current, ack) = publisher.positions().ok_or(Error::Invalid)?;
                Status::Active {
                    reader: p.grant.reader.clone(),
                    epoch: p.grant.epoch,
                    current,
                    ack,
                }
            }
        })
    }
}

/// A grant can change while the authenticated request is in the actor queue or
/// while the reply is crossing threads. Re-check at the HTTP publication point.
pub(crate) struct Release {
    policy: Policy,
    pair: Pair,
    gate: Gate,
    available: Arc<AtomicBool>,
    rejected: AtomicBool,
}
impl Release {
    pub(crate) fn current(&self) -> bool {
        self.available.load(Ordering::Acquire) && !self.rejected.load(Ordering::Acquire)
    }
    pub(crate) fn allowed(&self) -> bool {
        if !self.current() {
            return false;
        }
        if Pair::load(&self.policy.data, true).is_none_or(|p| p.0 != self.pair) {
            self.available.store(false, Ordering::Release);
            return false;
        }
        let valid = self.policy.router.as_ref().is_some_and(|r| {
            let cfg = r.config();
            r.is_tailscale_healthy()
                && r.verified_project_pair(&cfg, &self.pair.grant.reader)
                && endpoint(&cfg, &self.pair.grant.reader).as_ref() == Some(&self.pair.endpoint)
        }) && self.policy.gate() == Some(self.gate)
            && !self.gate.blocked;
        if !valid {
            self.rejected.store(true, Ordering::Release);
        }
        self.current()
    }
}
pub(crate) type Answer = (Reply, Option<Release>);

impl<S: Seal> Controller<S> {
    pub(super) fn refresh_share(&mut self) -> Result<bool, Error> {
        if self.policy.pair.is_some() {
            return Ok(false);
        }
        let s = self
            .journal
            .find(&self.policy.binding)?
            .ok_or(Error::Denied)?;
        let id = &s.version.project;
        let lineage = history(self.journal.device(), id);
        let new = self
            .sharing
            .refresh(&self.policy, id, &lineage, &s.visible)
            .unwrap_or_else(|_| {
                self.sharing.active = None;
                Status::Conflict
            });
        let changed = new != self.sharing.status;
        self.sharing.status = new;
        Ok(changed)
    }
    pub(super) fn answer(&mut self, pull: Pull, auth: &str, gate: Gate, held: bool) -> Answer {
        let live = self.current();
        let response = |frame, permit| {
            (
                Reply {
                    grant: pull.grant.clone(),
                    frame,
                },
                permit,
            )
        };
        let Some(Active {
            pair,
            publisher,
            available,
        }) = self.sharing.active.as_mut()
        else {
            return response(
                if self.sharing.status == Status::OtherProject {
                    Frame::Busy {}
                } else if self.sharing.frozen() {
                    Frame::Conflict {}
                } else {
                    Frame::Closed {}
                },
                None,
            );
        };
        if pair.endpoint != auth || pair.grant != pull.grant {
            return response(Frame::Closed {}, None);
        }
        if publisher.stopped() == Some(Stop::Conflict) {
            return response(Frame::Conflict {}, None);
        }
        if publisher.stopped() == Some(Stop::Revoked) {
            return response(Frame::Closed {}, None);
        }
        if held || gate.blocked {
            return response(Frame::Busy {}, None);
        }
        let permit = Release {
            policy: self.policy.clone(),
            pair: pair.clone(),
            gate,
            available: available.clone(),
            rejected: AtomicBool::new(false),
        };
        if !permit.allowed() {
            return response(Frame::Busy {}, None);
        }
        let Ok(Some(state)) = self.journal.find(&self.policy.binding) else {
            return response(Frame::Busy {}, None);
        };
        match publisher.answer(&pull, &state.visible, live) {
            Ok(frame) if publisher.stopped().is_some() => {
                available.store(false, Ordering::Release);
                response(frame, None)
            }
            Ok(frame) => response(frame, Some(permit)),
            Err(_) => {
                self.sharing.active = None;
                self.sharing.status = Status::Conflict;
                response(Frame::Conflict {}, None)
            }
        }
    }
}

pub(super) fn writer_profile(data: &Path) -> bool {
    if initialized(data) {
        // Only an intact, source-bound first-use header may have no checkpoint.
        let Ok(h) = ViewHome::open(data, false) else {
            return false;
        };
        match h.load() {
            Ok(Some(_)) => return mesh_store::project_view::is_source(&LocalFile(h)) == Ok(true),
            Err(_) => return false,
            Ok(None) => {}
        }
    }
    !data.join(GRANT_FILE).try_exists().unwrap_or(true) || Pair::load(data, true).is_some()
}
