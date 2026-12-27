//! Explicit enrollment of a fresh pair. A read-only grant, a project alias
//! or a matching host name by itself is never a management relationship.
use super::*;
use mesh_platform::project_view::{checklist_bytes, handoff_bytes};
use mesh_protocol::handoff::{Grant, Side, Station, FILE};
use mesh_protocol::{checklist::Checklist, dispatch::Input};
use std::sync::Mutex;

pub(super) struct Pair {
    pub config: MeshConfig,
    pub grant: Grant,
    pub side: Side,
    pub checklist: Option<Checklist>,
    permission: String,
    nodes: Mutex<Option<Instant>>,
}

fn profile(cfg: &MeshConfig, policy: &Policy) -> bool {
    cfg.peers.len() == 1
        && cfg.allowed_folders.len() == 1
        && cfg
            .self_node_id
            .as_ref()
            .is_some_and(|n| !n.trim().is_empty())
        && cfg
            .peers
            .values()
            .next()
            .and_then(|p| p.node_id.as_ref())
            .is_some_and(|n| !n.trim().is_empty() && Some(n) != cfg.self_node_id.as_ref())
        && policy.matches(cfg)
        && policy.router.is_none()
        && can_start(cfg)
        && !cfg.allow_codex_exec_resume
        && !cfg.share_session_titles
        && !data_has_grant(&policy.data)
        && !policy
            .data
            .join("state.sqlite")
            .try_exists()
            .unwrap_or(true)
}

pub(super) fn station(cfg: &MeshConfig, policy: &Policy, device: &str) -> Option<Station> {
    if !profile(cfg, policy) {
        return None;
    }
    let peer = cfg.peers.keys().next()?;
    let pin = sha256_hex(
        &serde_json::to_vec(&(
            "handoff-station-v1",
            device,
            &policy.binding,
            sharing::endpoint(cfg, peer)?,
        ))
        .ok()?,
    );
    Some(Station {
        host: cfg.host.clone(),
        node: cfg.self_node_id.clone()?,
        pin,
    })
}

/// Local setup prints only this station. Optional compatibility check creates
/// and closes one empty, isolated pipe. It never enters the appointment path.
pub fn station_info(data: &Path, folder: &str, preflight: bool) -> Result<Station, &'static str> {
    let policy = Policy::load(folder, data, None).ok_or(INVALID)?;
    let cfg = load_verified_config(&data.join("config.json")).map_err(|_| INVALID)?;
    let gate = policy.gate().ok_or(INVALID)?;
    if !profile(&cfg, &policy) || gate.blocked || !gate.start {
        return Err(INVALID);
    }
    let home = Arc::new(ProjectHome::acquire().map_err(|_| STOPPED)?);
    let journal =
        Journal::open(&home.database(), PrivateSeal(home.clone())).map_err(|_| STOPPED)?;
    if journal
        .find(&policy.binding)
        .map_err(|_| INVALID)?
        .is_some()
    {
        return Err("请为交接选择尚未建档的项目");
    }
    let result = station(&cfg, &policy, journal.device()).ok_or(INVALID)?;
    if preflight {
        let p = policy.clone();
        let expected = cfg.clone();
        let permit = Admission {
            cancelled: Arc::default(),
            check: Box::new(move || {
                p.gate() == Some(gate)
                    && load_verified_config(&p.data.join("config.json"))
                        .as_ref()
                        .ok()
                        == Some(&expected)
            }),
        };
        let mut live = codex::prepare(
            policy.path.clone(),
            home.scratch().map_err(|_| STOPPED)?,
            journal.device().to_owned(),
            permit,
        )?;
        if !live.verify() {
            return Err("空会话核验未完成");
        }
    }
    if policy.gate() != Some(gate)
        || load_verified_config(&data.join("config.json"))
            .as_ref()
            .ok()
            != Some(&cfg)
    {
        return Err(INVALID);
    }
    journal.check().map_err(|_| STOPPED)?;
    Ok(result)
}

pub(super) fn separate(data: &Path) -> bool {
    !data.join(FILE).try_exists().unwrap_or(true)
}

// Pin both files locally. Only the normalized checklist digest and count
// are shared. A missing or replaced file must not select another task on restart.
fn attach(data: &Path, grant: &Grant, pin: String) -> Option<(Option<Checklist>, String)> {
    if !grant.dispatch() {
        return Some((None, pin));
    }
    let (bytes, list_pin) = checklist_bytes(data).ok()?;
    let list = Checklist::parse(&bytes)?;
    Some((Some(list), label(&format!("dispatch-v3/{pin}/{list_pin}"))))
}

impl Pair {
    pub fn load(folder: &str, data: &Path) -> Option<Policy> {
        let mut p = Policy::read(folder, data, None)?;
        let cfg = load_verified_config(&data.join("config.json")).ok()?;
        let (bytes, permission) = handoff_bytes(data).ok()?;
        let grant: Grant = serde_json::from_slice(&bytes).ok()?;
        if !grant.valid() || !profile(&cfg, &p) {
            return None;
        }
        let side = if grant.origin.host == cfg.host {
            Side::Origin
        } else {
            Side::Partner
        };
        let me = grant.station(side);
        let peer = grant.station(side.peer());
        if cfg.host != me.host
            || cfg.self_node_id.as_ref() != Some(&me.node)
            || cfg.peers.get(&peer.host)?.node_id.as_ref() != Some(&peer.node)
        {
            return None;
        }
        let (checklist, permission) = attach(data, &grant, permission)?;
        p.pair = Some(Arc::new(Self {
            checklist,
            config: cfg,
            grant,
            side,
            permission,
            nodes: Mutex::default(),
        }));
        Some(p)
    }
    pub fn intact(&self, cfg: &MeshConfig, policy: &Policy) -> bool {
        cfg == &self.config
            && profile(cfg, policy)
            && handoff_bytes(&policy.data).is_ok_and(|(bytes, pin)| {
                serde_json::from_slice::<Grant>(&bytes).as_ref().ok() == Some(&self.grant)
                    && attach(&policy.data, &self.grant, pin)
                        .is_some_and(|(list, pin)| pin == self.permission && list == self.checklist)
            })
    }
    pub fn peer(&self) -> &str {
        &self.grant.station(self.side.peer()).host
    }
    pub fn set_verified(&self, ok: bool) {
        *self.nodes.lock().unwrap_or_else(|e| e.into_inner()) = ok.then(Instant::now);
    }
    pub fn verified(&self) -> bool {
        self.nodes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some_and(|t| t.elapsed() < Duration::from_secs(20))
    }
    pub fn enroll<S: Seal>(
        &self,
        journal: &mut Journal<S>,
        policy: &Policy,
        gate: Gate,
        ready: impl Fn() -> bool,
    ) -> Result<(), Error> {
        let history = self.grant.history();
        let project = self.grant.project();
        if station(&self.config, policy, journal.device()).as_ref()
            != Some(self.grant.station(self.side))
        {
            return Err(Error::Denied);
        }
        if let Some(s) = journal.find(&policy.binding)? {
            return if s.version.project == project
                && s.control.as_ref().is_some_and(|c| {
                    c.history == history
                        && c.side == self.side
                        && c.permission == self.permission
                        && c.recovery == self.grant.recovery()
                        && c.dispatch.as_ref().map(|d| &d.input)
                            == self.checklist.as_ref().map(Input::new).as_ref()
                }) {
                Ok(())
            } else {
                Err(Error::Denied)
            };
        }
        if gate.blocked || !gate.start {
            return Err(Error::Denied);
        }
        let change = if let Some(list) = &self.checklist {
            Change::EnrollDispatch {
                binding: policy.binding.clone(),
                history,
                permission: self.permission.clone(),
                side: self.side,
                input: Input::new(list),
            }
        } else if self.grant.recovery() {
            Change::EnrollRecovery {
                binding: policy.binding.clone(),
                history,
                permission: self.permission.clone(),
                side: self.side,
            }
        } else {
            Change::Enroll {
                binding: policy.binding.clone(),
                history,
                permission: self.permission.clone(),
                side: self.side,
            }
        };
        let label = change.label();
        let receipt = journal.commit(
            Record {
                operation: id(),
                expected: Version {
                    project,
                    revision: 0,
                    term: 0,
                    permissions: 0,
                },
                change,
            },
            || policy.gate() == Some(gate) && ready(),
        )?;
        if receipt.action != label {
            return Err(Error::Changed);
        }
        Ok(())
    }
}
