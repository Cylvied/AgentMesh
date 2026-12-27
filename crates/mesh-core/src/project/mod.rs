//! Opt-in, local, single-project coordination. The private IPC endpoint is read-only.
//! The only write path is a revision-bound, one-use action from the native tray.
mod codex;
mod dispatch;
mod pair;
pub use pair::{check_codex_worker, station_info};
mod delivery;
pub(crate) mod link;
pub mod mirror;
mod recovery;
mod runtime;
pub(crate) mod sharing;
mod transfer;
mod view;
mod worker;
use crate::{MeshRouter, RuntimeStateFile};
use mesh_platform::{
    load_verified_config,
    project::{directory_identity, ProjectHome},
    verify_allowed_folder,
};
use mesh_protocol::{
    project::{id, valid_alias, valid_commit, Binding, Change, Owner, Record, Version},
    sha256_hex, ClientKind, MeshConfig,
};
use mesh_store::project::{Error, Journal, Seal, State};
pub use runtime::{ProjectPort, Service};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};
pub use view::{Panel, Row};

struct Admission {
    cancelled: Arc<std::sync::atomic::AtomicBool>,
    check: Box<dyn Fn() -> bool + Send>,
}
impl Admission {
    fn active(&self) -> bool {
        !self.cancelled.load(std::sync::atomic::Ordering::SeqCst) && (self.check)()
    }
}
const TTL: Duration = Duration::from_secs(120);
const OP_LIMIT: Duration = Duration::from_secs(2);
const INVALID: &str = "未获准访问此项目，请核对配置和目录";
const STOPPED: &str = "项目已停止写入，请重启并核对原回执";

#[derive(Clone)]
pub struct Settings {
    pub folder: String,
    /// An untrusted, full commit identifier offered at launch. Never imported as work.
    pub review_commit: Option<String>,
}

impl Settings {
    pub fn valid(&self) -> bool {
        valid_alias(&self.folder) && self.review_commit.as_deref().is_none_or(valid_commit)
    }
}
struct PrivateSeal(Arc<ProjectHome>);
impl Seal for PrivateSeal {
    fn load(&self) -> Result<Option<Vec<u8>>, Error> {
        self.0.checkpoint().map_err(|_| Error::Invalid)
    }
    fn save(&self, bytes: &[u8]) -> Result<(), Error> {
        self.0.publish(bytes).map_err(|_| Error::Uncertain)
    }
}

trait Live: Send {
    fn owner(&self) -> Owner;
    fn alive(&mut self) -> bool;
    fn verify(&mut self) -> bool;
}

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
struct Gate {
    epoch: u64,
    blocked: bool,
    start: bool,
}

#[derive(Clone)]
struct Policy {
    data: PathBuf,
    folder: String,
    path: PathBuf,
    router: Option<Arc<MeshRouter>>,
    host: String,
    binding: Binding,
    pair: Option<Arc<pair::Pair>>,
}
fn data_has_grant(data: &Path) -> bool {
    data.join(mesh_platform::project_view::GRANT_FILE)
        .try_exists()
        .unwrap_or(true)
        || mesh_platform::project_view::initialized(data)
}
fn can_start(config: &MeshConfig) -> bool {
    config.allow_start_session
        && config
            .clients
            .get(&ClientKind::Codex)
            .is_none_or(|v| v.enabled)
}
fn label(s: &str) -> String {
    sha256_hex(s.as_bytes())
}
impl Policy {
    fn load(folder: &str, data: &Path, router: Option<Arc<MeshRouter>>) -> Option<Self> {
        if !pair::separate(data) {
            return None;
        }
        Self::read(folder, data, router)
    }
    fn read(folder: &str, data: &Path, router: Option<Arc<MeshRouter>>) -> Option<Self> {
        if !valid_alias(folder) || !sharing::writer_profile(data) {
            return None;
        }
        let cfg = load_verified_config(&data.join("config.json")).ok()?;
        let raw = cfg.allowed_folders.get(folder)?;
        let path = verify_allowed_folder(raw).ok()?;
        let profile = mesh_platform::resolve_local_dir_for_config(data).ok()?;
        let binding = Binding {
            label: label(&format!("folder/{folder}")),
            directory: label(&directory_identity(raw).ok()?),
            host: label(&format!(
                "host/{}/{}",
                cfg.host,
                directory_identity(&profile).ok()?
            )),
        };
        Some(Self {
            data: data.to_owned(),
            folder: folder.into(),
            path,
            router,
            host: cfg.host,
            binding,
            pair: None,
        })
    }
    fn link_disabled(&self) -> bool {
        self.pair
            .as_ref()
            .is_some_and(|p| p.grant.recovery() || p.grant.dispatch())
            && mesh_platform::project_view::recovery::offline(&self.data)
    }
    fn matches(&self, cfg: &MeshConfig) -> bool {
        cfg.host == self.host
            && cfg
                .allowed_folders
                .get(&self.folder)
                .is_some_and(|raw| Path::new(raw) == self.path)
    }
    fn gate(&self) -> Option<Gate> {
        let cfg = load_verified_config(&self.data.join("config.json")).ok()?;
        let folder = cfg.allowed_folders.get(&self.folder)?;
        let profile = mesh_platform::resolve_local_dir_for_config(&self.data).ok()?;
        if !self
            .pair
            .as_ref()
            .map_or_else(|| pair::separate(&self.data), |p| p.intact(&cfg, self))
            || !self.matches(&cfg)
            || label(&directory_identity(folder).ok()?) != self.binding.directory
            || label(&format!(
                "host/{}/{}",
                cfg.host,
                directory_identity(&profile).ok()?
            )) != self.binding.host
        {
            return None;
        }
        let start = can_start(&cfg);
        if let Some(router) = &self.router {
            let active = router.config();
            if !self.matches(&active) || active.host != cfg.host {
                return None;
            }
            let status = router.pause_gate().snapshot();
            Some(Gate {
                epoch: status.pause_epoch,
                blocked: status.shutting_down || status.is_effectively_paused(),
                start: start && can_start(&active),
            })
        } else {
            // A stand-alone tray has its own data-dir instance lock and never edits this file.
            let marker = self.data.join("runtime-state.json");
            if marker.try_exists().ok()? {
                mesh_platform::verify_private_file(&marker).ok()?;
                let status: RuntimeStateFile =
                    serde_json::from_slice(&std::fs::read(marker).ok()?).ok()?;
                Some(Gate {
                    epoch: status.pause_epoch,
                    blocked: status.paused,
                    start,
                })
            } else {
                Some(Gate {
                    start,
                    ..Gate::default()
                })
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Action {
    Prepare,
    DropCandidate,
    Designate(Owner),
    Reserve(Owner, mesh_protocol::handoff::Leader),
    Withdraw,
    Retire,
    Take(Owner, Box<mesh_protocol::recovery::Stop>),
    Give(mesh_protocol::handoff::Offer),
    Task(dispatch::Decision),
    Abort,
    Pause,
    Resume,
    Revoke,
    Submit(String),
    Seen(u64),
    Page(usize),
    Check,
}
impl Action {
    fn restricts(&self) -> bool {
        matches!(
            self,
            Self::Pause | Self::Revoke | Self::Task(dispatch::Decision::Cancel(_))
        )
    }
    fn control(&self) -> bool {
        !matches!(
            self,
            Self::Submit(_) | Self::Seen(_) | Self::Page(_) | Self::Check
        )
    }
    fn change(&self) -> Option<Change> {
        Some(match self {
            Self::Pause => Change::Pause,
            Self::Resume => Change::Resume,
            Self::Revoke => Change::Revoke,
            Self::Designate(owner) => Change::Designate {
                owner: owner.clone(),
            },
            Self::Submit(commit) => Change::Submit {
                commit: commit.clone(),
            },
            Self::Seen(notice) => Change::Seen { notice: *notice },
            _ => return None,
        })
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
struct Choice {
    operation: String,
    version: Version,
    gate: Gate,
    action: Action,
    prepare_proof: Option<Box<mesh_protocol::recovery::Stop>>,
}

struct Controller<S> {
    journal: Journal<S>,
    policy: Policy,
    settings: Settings,
    live: Option<Box<dyn Live>>,
    candidate_until: Option<Instant>,
    page: usize,
    choices: Vec<Choice>,
    message: String,
    preparing: bool,
    last_gate: Gate,
    sharing: sharing::Sharing,
    exchange: transfer::Exchange,
    recovery: recovery::Local,
    dispatch: dispatch::Local,
    delivery: Option<delivery::Delivery>,
}

impl<S: Seal> Controller<S> {
    #[cfg(test)]
    fn new(journal: Journal<S>, policy: Policy, settings: Settings) -> Result<Self, Error> {
        Self::open_if(journal, policy, settings, || true)
    }
    fn open_if(
        mut journal: Journal<S>,
        policy: Policy,
        settings: Settings,
        ready: impl Fn() -> bool,
    ) -> Result<Self, Error> {
        if !settings.valid() || settings.folder != policy.folder {
            return Err(Error::Denied);
        }
        let gate = policy.gate().ok_or(Error::Denied)?;
        let mut delivery = None;
        if let Some(pair) = &policy.pair {
            delivery = pair.enroll(&mut journal, &policy, gate, ready)?;
        } else if let Some(s) = journal.find(&policy.binding)? {
            if s.control.is_some() {
                return Err(Error::Denied);
            }
        } else {
            if gate.blocked || data_has_grant(&policy.data) {
                return Err(Error::Denied);
            }
            let r = journal.register_if(policy.binding.clone(), || {
                policy.gate() == Some(gate) && ready()
            })?;
            if r.action != "register" {
                return Err(Error::Changed);
            }
        }
        let mut actor = Self {
            journal,
            policy,
            settings,
            live: None,
            candidate_until: None,
            page: 0,
            choices: vec![],
            message: String::new(),
            preparing: false,
            last_gate: gate,
            sharing: sharing::Sharing::default(),
            exchange: transfer::Exchange::default(),
            recovery: recovery::Local::default(),
            dispatch: dispatch::Local::new(),
            delivery,
        };
        actor.reconcile_delivery()?;
        Ok(actor)
    }
    fn state(&self) -> Result<&State, Error> {
        self.journal
            .find(&self.policy.binding)?
            .ok_or(Error::Denied)
    }
    fn drop_live(&mut self) {
        self.live = None;
        self.candidate_until = None;
    }
    fn current(&self) -> bool {
        self.candidate_until.is_none()
            && self.live.as_ref().is_some_and(|live| {
                self.state().ok().and_then(|s| s.owner.as_ref()) == Some(&live.owner())
            })
    }
    fn refresh(&mut self, gate: Gate) -> bool {
        let changed = gate != self.last_gate;
        self.last_gate = gate;
        if self.live.is_some()
            && (!gate.start
                || self
                    .candidate_until
                    .is_some_and(|t| Instant::now() >= t || gate.blocked || changed)
                || self.live.as_mut().is_none_or(|h| !h.alive()))
        {
            self.drop_live();
            self.message = "会话已失效，原指定不会转给其他窗口".into();
            return true;
        }
        changed
    }

    fn save(&mut self, c: Choice, allowed: impl Fn() -> bool) -> Result<(), Error> {
        if self.state()?.version != c.version {
            return Err(Error::Changed);
        }
        let change = c.action.change().ok_or(Error::Denied)?;
        let restricted = c.action.restricts();
        let deadline = self.candidate_until;
        if !restricted {
            if !self.reconciled()
                || !allowed()
                || self.policy.gate() != Some(c.gate)
                || c.gate.blocked
            {
                return Err(Error::Changed);
            }
            let verify = match &change {
                Change::Designate { owner } => {
                    if deadline.is_none_or(|t| Instant::now() >= t)
                        || self.live.as_ref().map(|h| h.owner()).as_ref() != Some(owner)
                    {
                        return Err(Error::Denied);
                    }
                    true
                }
                Change::Submit { .. } | Change::Seen { .. } => {
                    if !self.current() {
                        return Err(Error::Denied);
                    }
                    true
                }
                _ => false,
            };
            if matches!(change, Change::Designate { .. }) && !self.appointment_allowed()? {
                return Err(Error::Denied);
            }
            if verify && (!c.gate.start || !self.live.as_mut().is_some_and(|h| h.verify())) {
                self.drop_live();
                return Err(Error::Denied);
            }
        }
        let gate = self.policy.gate().ok_or(Error::Denied)?;
        if !restricted && (gate != c.gate || gate.blocked) {
            return Err(Error::Changed);
        }
        let policy = &self.policy;
        let online_appointment = matches!(change, Change::Designate { .. })
            && policy
                .pair
                .as_ref()
                .is_some_and(|p| p.grant.recovery() || p.grant.dispatch());
        let link = &self.exchange;
        let live = &mut self.live;
        let need_live = matches!(
            change,
            Change::Designate { .. } | Change::Submit { .. } | Change::Seen { .. }
        );
        let receipt = self.journal.commit(
            Record {
                operation: c.operation,
                expected: c.version,
                change,
            },
            || {
                // Run again after the durable intent, including in a stand-alone tray.
                // No client request, network call or Rust lock spans this local read.
                let current = policy.gate();
                if restricted {
                    return current.is_some();
                }
                current == Some(gate)
                    && (!online_appointment
                        || (policy.pair.as_ref().is_some_and(|p| p.verified())
                            && link.online()
                            && !policy.link_disabled()))
                    && (!need_live || live.as_mut().is_some_and(|h| h.alive()))
                    && deadline.is_none_or(|t| Instant::now() < t)
                    && allowed()
            },
        )?;
        if matches!(receipt.action, "revoke" | "pause" | "cancelled") {
            self.dispatch.disarm();
        }
        self.message = match receipt.action {
            "cancelled" => "操作已取消，原号已封存",
            "designate" => {
                self.candidate_until = None;
                if self
                    .policy
                    .pair
                    .as_ref()
                    .is_some_and(|p| p.grant.dispatch())
                {
                    "已指定本机主控"
                } else {
                    "已指定，仅限本机登记"
                }
            }
            "pause" => {
                if self.candidate_until.is_some() {
                    self.drop_live();
                }
                "已暂停项目"
            }
            "resume" => "已解除项目暂停",
            "revoke" => {
                self.drop_live();
                "已撤销，历史和待复核项保留"
            }
            "submit" => {
                self.page = 0;
                "已人工登记索引，等待复核"
            }
            "seen" => "已读，仍待复核",
            _ => "已保存",
        }
        .into();
        Ok(())
    }
}
