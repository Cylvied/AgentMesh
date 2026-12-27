use super::*;
use mesh_platform::{IpcHandler, LocalIpcServer};
use mesh_protocol::project::{Query, CHANNEL, VERSION};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Mutex,
};
use tokio::sync::{mpsc, oneshot, watch};

type Lookup = (Query, oneshot::Sender<Value>);
type PreparedResult = Result<Box<dyn Live>, &'static str>;
struct Prepared {
    version: Version,
    proof: Option<Box<mesh_protocol::recovery::Stop>>,
    gate: Gate,
    answer: oneshot::Receiver<PreparedResult>,
    cancelled: Arc<AtomicBool>,
    worker: Option<std::thread::JoinHandle<()>>,
}
impl Drop for Prepared {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::SeqCst);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}
type Slots = Arc<Mutex<BTreeSet<String>>>;
type Launch = Arc<dyn Fn(PathBuf, String, Admission) -> PreparedResult + Send + Sync>;

// Each accepted stop owns a separate latch until its own terminal record is durable.
// A full queue is not an acknowledgement. An explicit persisted pause clears that
// local refusal, but never another accepted operation.
#[derive(Default)]
struct Stops {
    pending: Mutex<BTreeSet<String>>,
    rejected: AtomicBool,
}
impl Stops {
    fn held(&self) -> bool {
        self.rejected.load(Ordering::SeqCst)
            || !self
                .pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty()
    }
    fn add(&self, token: &str) {
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(token.to_owned());
    }
    fn finish(&self, token: &str, paused: bool) {
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(token);
        if paused {
            self.rejected.store(false, Ordering::SeqCst);
        }
    }
}

struct Click {
    stop: Option<Choice>,
    token: String,
    arrived: Instant,
    slots: Slots,
}
impl Drop for Click {
    fn drop(&mut self) {
        self.slots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.token);
    }
}
enum Event {
    Click(Click),
    Read(Lookup),
    Exchange(
        Box<(
            Option<mesh_protocol::handoff::Frame>,
            oneshot::Sender<Option<mesh_protocol::handoff::Frame>>,
        )>,
    ),
    Pull(
        Box<(
            mesh_protocol::project_view::Pull,
            String,
            oneshot::Sender<sharing::Answer>,
        )>,
    ),
}

#[derive(Clone)]
pub struct ProjectPort {
    tray: watch::Sender<Option<bool>>,
    failed: Arc<AtomicBool>,
    control: mpsc::Sender<Click>,
    ordinary: mpsc::Sender<Event>,
    panels: watch::Sender<Panel>,
    hold: Arc<Stops>,
    slots: Slots,
    displayed_stops: Arc<Mutex<BTreeMap<String, std::sync::Weak<Choice>>>>,
}
impl ProjectPort {
    // Native menus can remain on an older panel during tracking. Keep only
    // restrictive tickets, and only while a corresponding snapshot is alive.
    // Reuse the same allocation across redraws of an unchanged stop token.
    fn publish(&self, mut panel: Panel) {
        {
            let mut stops = self
                .displayed_stops
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            stops.retain(|_, v| v.strong_count() != 0);
            for ticket in panel.rows.iter_mut().filter_map(|r| r.stop.as_mut()) {
                if let Some(old) = stops
                    .get(&ticket.operation)
                    .and_then(std::sync::Weak::upgrade)
                {
                    *ticket = old;
                } else {
                    stops.insert(ticket.operation.clone(), Arc::downgrade(ticket));
                }
            }
        }
        self.panels.send_replace(panel);
    }
    pub fn tray_ready(&self, ready: bool) {
        if !ready {
            self.failed.store(true, Ordering::SeqCst);
        }
        self.tray.send_if_modified(|old| {
            if old.is_none() || (*old == Some(true) && !ready) {
                *old = Some(ready);
                true
            } else {
                false
            }
        });
    }
    pub fn failed(&self) -> bool {
        self.failed.load(Ordering::SeqCst)
    }
    pub fn subscribe(&self) -> watch::Receiver<Panel> {
        self.panels.subscribe()
    }

    /// Called directly by the native menu. No work, SQLite or host I/O on that thread.
    pub fn click(&self, token: &str) {
        let current = self
            .panels
            .borrow()
            .rows
            .iter()
            .find(|r| r.token.as_deref() == Some(token))
            .map(|r| (r.control, r.stop.clone()));
        let (control, stop) = if let Some(row) = current {
            row
        } else {
            let Some(old) = self
                .displayed_stops
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(token)
                .and_then(std::sync::Weak::upgrade)
            else {
                return;
            };
            (true, Some(old))
        };
        if !self
            .slots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(token.to_owned())
        {
            return;
        }
        let restricts = stop.is_some();
        if restricts {
            self.hold.add(token);
        }
        let click = Click {
            stop: stop.as_deref().cloned(),
            token: token.to_owned(),
            arrived: Instant::now(),
            slots: self.slots.clone(),
        };
        let sent = if control {
            self.control.try_send(click).is_ok()
        } else {
            self.ordinary.try_send(Event::Click(click)).is_ok()
        };
        if restricts && !sent {
            self.hold.rejected.store(true, Ordering::SeqCst);
            self.hold.finish(token, false);
        }
        self.panels.send_if_modified(|panel| {
            if !restricts && !panel.rows.iter().any(|r| r.token.as_deref() == Some(token)) {
                return false;
            }
            let status = if sent {
                "结果待核实"
            } else if restricts {
                "已挡住新动作，暂停未入账，请重试"
            } else {
                "未受理，请稍后重试"
            };
            panel.title = format!("{status} #{}", &token[..8]);
            true
        });
    }
    pub(crate) fn may_publish(&self) -> bool {
        !self.failed() && !self.hold.held() && !self.ordinary.is_closed()
    }
    pub(crate) async fn pull(
        &self,
        request: mesh_protocol::project_view::Pull,
        authenticated: String,
    ) -> Option<sharing::Answer> {
        let (tx, rx) = oneshot::channel();
        self.ordinary
            .try_send(Event::Pull(Box::new((request, authenticated, tx))))
            .ok()?;
        tokio::time::timeout(Duration::from_millis(1800), rx)
            .await
            .ok()?
            .ok()
    }

    pub(super) async fn exchange(
        &self,
        frame: Option<mesh_protocol::handoff::Frame>,
    ) -> Option<mesh_protocol::handoff::Frame> {
        if !self.may_publish() {
            return None;
        }
        let (tx, rx) = oneshot::channel();
        self.ordinary
            .try_send(Event::Exchange(Box::new((frame, tx))))
            .ok()?;
        tokio::time::timeout(Duration::from_millis(1800), rx)
            .await
            .ok()?
            .ok()?
    }
    async fn query(&self, value: Value) -> Value {
        let fail = |code| json!({"version":VERSION,"ok":false,"code":code});
        let Ok(query) = serde_json::from_value::<Query>(value) else {
            return fail("DENIED");
        };
        if query.version != VERSION {
            return fail("INCOMPATIBLE");
        }
        let (tx, rx) = oneshot::channel();
        if self.ordinary.try_send(Event::Read((query, tx))).is_err() {
            return fail("BUSY");
        }
        match tokio::time::timeout(Duration::from_millis(1600), rx).await {
            Ok(Ok(v)) => v,
            _ => fail("UNKNOWN"),
        }
    }
}
struct Queues {
    port: ProjectPort,
    control: mpsc::Receiver<Click>,
    ordinary: mpsc::Receiver<Event>,
    stop: watch::Receiver<bool>,
    tray: watch::Receiver<Option<bool>>,
}
fn queues() -> (Queues, watch::Sender<bool>) {
    let (priority, control) = mpsc::channel(8);
    let (normal, ordinary) = mpsc::channel(64);
    let (panels, _) = watch::channel(Panel::notice("正在核对本机登记…"));
    let (tx, stop) = watch::channel(false);
    let (ready, tray) = watch::channel(None);
    let port = ProjectPort {
        tray: ready,
        failed: Arc::default(),
        control: priority,
        ordinary: normal,
        panels,
        hold: Arc::default(),
        slots: Arc::default(),
        displayed_stops: Arc::default(),
    };
    (
        Queues {
            port,
            control,
            ordinary,
            stop,
            tray,
        },
        tx,
    )
}

pub struct Service {
    pub port: ProjectPort,
    stop: watch::Sender<bool>,
    worker: Option<std::thread::JoinHandle<()>>,
}
impl Service {
    /// Starting or losing the project runtime must not block daemon startup or recovery.
    pub fn start(data: PathBuf, settings: Settings, router: Option<Arc<MeshRouter>>) -> Self {
        Self::start_mode(data, settings, router, false)
    }
    pub fn handoff(data: PathBuf, settings: Settings) -> Self {
        Self::start_mode(data, settings, None, true)
    }
    fn start_mode(
        data: PathBuf,
        settings: Settings,
        router: Option<Arc<MeshRouter>>,
        paired: bool,
    ) -> Self {
        let (queues, stop) = queues();
        let port = queues.port.clone();
        let out = port.panels.clone();
        let failed = port.failed.clone();
        let worker = std::thread::Builder::new()
            .name("mesh-project-writer".into())
            .spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    serve(data, settings, router, queues, paired)
                }));
                if !matches!(result, Ok(Ok(()))) {
                    let msg = match result {
                        Ok(Err(msg)) => msg,
                        _ => STOPPED,
                    };
                    failed.store(true, Ordering::SeqCst);
                    out.send_replace(Panel::notice(msg));
                }
            })
            .ok();
        if worker.is_none() {
            port.failed.store(true, Ordering::SeqCst);
            port.panels.send_replace(Panel::notice(STOPPED));
        }
        Self { port, stop, worker }
    }
}
impl Drop for Service {
    fn drop(&mut self) {
        self.stop.send_replace(true);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

async fn ready_endpoint(
    queues: &mut Queues,
    data: &std::path::Path,
) -> Result<LocalIpcServer, &'static str> {
    const NO_TRAY: &str = "原生托盘没有就绪，未启动项目";
    if *queues.stop.borrow() {
        return Err(NO_TRAY);
    }
    let ready = tokio::select! {biased;
        _=queues.stop.changed()=>false,
        result=tokio::time::timeout(Duration::from_secs(10),queues.tray.wait_for(|v|v.is_some()))=>
            matches!(result,Ok(Ok(ready)) if *ready==Some(true)),
    };
    if !ready || *queues.stop.borrow() {
        return Err(NO_TRAY);
    }
    endpoint(data, queues.port.clone()).map_err(|_| "项目接口不可用，请核对私有配置目录和路径长度")
}

// The menu and the IPC server must both exist before touching the account register.
// A failed endpoint must never permanently claim a project alias.
async fn open_ready<T>(
    queues: &mut Queues,
    data: &std::path::Path,
    init: impl FnOnce() -> Result<T, &'static str>,
) -> Result<(LocalIpcServer, T), &'static str> {
    let ipc = ready_endpoint(queues, data).await?;
    if *queues.stop.borrow() || *queues.tray.borrow() != Some(true) {
        return Err(STOPPED);
    }
    Ok((ipc, init()?))
}

fn serve(
    data: PathBuf,
    settings: Settings,
    router: Option<Arc<MeshRouter>>,
    mut queues: Queues,
    paired: bool,
) -> Result<(), &'static str> {
    if !settings.valid() {
        return Err(INVALID);
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .map_err(|_| STOPPED)?;
    rt.block_on(async move {
        let policy = if paired {
            pair::Pair::load(&settings.folder, &data)
        } else {
            Policy::load(&settings.folder, &data, router)
        }
        .ok_or(INVALID)?;
        let tray = queues.tray.clone();
        let stop = queues.stop.clone();
        let (mut ipc, (home, mut controller)) = open_ready(&mut queues, &data, || {
            let home = Arc::new(ProjectHome::acquire().map_err(|e| match e {
                mesh_platform::PlatformError::AlreadyRunning => {
                    "本机已有项目协调器，此处不取得写入权"
                }
                _ => "本机登记不可用，请检查私有目录",
            })?);
            let journal =
                Journal::open(&home.database(), PrivateSeal(home.clone())).map_err(|_| STOPPED)?;
            let c = Controller::open_if(journal, policy, settings, || {
                *tray.borrow() == Some(true) && !*stop.borrow()
            })
            .map_err(|e| if e == Error::Denied { INVALID } else { STOPPED })?;
            Ok((home, c))
        })
        .await?;
        if let Some(d) = controller.delivery.as_mut() {
            let root = home.clone();
            d.launch = Some(Arc::new(move |permit| {
                worker::prepare(root.scratch().map_err(|_| "无法建立临时工作目录")?, permit)
            }));
        }
        let launch = Arc::new(move |cwd, device, permit| {
            let scratch = home.scratch().map_err(|_| "无法创建会话的私有目录")?;
            codex::prepare(cwd, scratch, device, permit)
        });
        let _link = if paired {
            Some(
                link::start(controller.policy.clone(), queues.port.clone())
                    .await
                    .ok_or("交接链路不可用，请检查两端配对和专用端口")?,
            )
        } else {
            None
        };
        let result = controller.run(queues, launch).await;
        ipc.stop();
        match result {
            Ok(()) => Ok(()),
            Err(Error::Denied) => Err(INVALID),
            Err(_) => Err(STOPPED),
        }
    })
}

fn endpoint(
    data: &std::path::Path,
    queries: ProjectPort,
) -> Result<LocalIpcServer, mesh_platform::PlatformError> {
    let handler: IpcHandler = Arc::new(move |v| {
        let queries = queries.clone();
        Box::pin(async move { queries.query(v).await })
    });
    LocalIpcServer::start(data, CHANNEL, handler)
}

impl<S: Seal> Controller<S> {
    fn click(
        &mut self,
        click: Click,
        q: &Queues,
        launch: &Launch,
        preparing: &mut Option<Prepared>,
    ) -> Result<(), Error> {
        // A queued stop keeps the entire choice from the displayed revision. Once
        // superseded it may only leave a cancellation and a protective pause.
        if let Some(stop) = &click.stop {
            let current = &self.state()?.version;
            if current.project != stop.version.project
                || !stop.action.restricts()
                || stop.operation != click.token
            {
                return Err(Error::Invalid);
            }
            if self
                .journal
                .receipt(&current.project, &click.token)
                .is_some()
            {
                q.port.hold.finish(&click.token, self.state()?.paused);
                self.message = "此操作已有原回执".into();
                return Ok(());
            }
            // An old menu can still tighten the project. Invalidate any
            // not-yet-sent start even if the next click immediately resumes.
            if *current != stop.version {
                self.dispatch.disarm();
                self.journal
                    .fence_stale_stop(click.token.clone(), &stop.version)?;
                self.message = if self
                    .state()?
                    .control
                    .as_ref()
                    .is_some_and(|c| c.pending_stop)
                {
                    "交权已推进，限制只记在本机，现管理端未确认。请到现管理端核实"
                } else {
                    match stop.action {
                        Action::Task(dispatch::Decision::Cancel(_)) => {
                            "任务已变化，取消未确认。项目已暂停，请核对执行记录"
                        }
                        Action::Revoke => {
                            "版本已变，未撤销当前负责人。项目已暂停，请重新核对撤销对象"
                        }
                        _ => "旧暂停请求已取消，项目已保护性暂停。请核对后再恢复",
                    }
                }
                .into();
                if self.candidate_until.is_some() {
                    self.drop_live();
                }
                self.preparing = false;
                *preparing = None;
                q.port.hold.finish(&click.token, true);
                return Ok(());
            }
        }
        let Some(c) = click.stop.clone().or_else(|| {
            self.choices
                .iter()
                .find(|c| c.operation == click.token)
                .cloned()
        }) else {
            self.message = "画面已更新，请核对当前状态".into();
            return Ok(());
        };
        let allowed = || {
            !q.port.hold.held()
                && !q.port.failed()
                && !*q.stop.borrow()
                && click.arrived.elapsed() < OP_LIMIT
        };
        if self.state()?.version != c.version
            || (!c.action.restricts()
                && !matches!(c.action, Action::Check | Action::Page(_))
                && (!allowed() || self.last_gate != c.gate))
        {
            return Err(Error::Changed);
        }
        self.message.clear();
        match c.action {
            Action::Task(_) => {
                let restrict = c.action.restricts();
                self.dispatch_click(c, &allowed)?;
                if restrict {
                    q.port.hold.finish(&click.token, self.state()?.paused);
                }
            }
            Action::Retire | Action::Take(..) => self.recovery_click(c, allowed)?,
            Action::Page(offset) => self.page = offset,
            Action::Check => self.check_last()?,
            Action::DropCandidate => self.drop_live(),
            Action::Reserve(..) | Action::Give(_) | Action::Abort | Action::Withdraw => {
                self.handoff_click(c, allowed)?;
            }
            Action::Prepare => {
                if !c.gate.start
                    || c.gate.blocked
                    || !self.can_prepare()?
                    || c.prepare_proof.as_deref() != self.proof()
                    || !recovery::proof_intact(&self.policy, c.prepare_proof.as_deref())
                    || self.live.is_some()
                    || self.preparing
                {
                    return Err(Error::Denied);
                }
                let cwd = self.policy.path.clone();
                let launch = launch.clone();
                let device = self.journal.device().to_owned();
                let policy = self.policy.clone();
                let hold = q.port.hold.clone();
                let stop = q.stop.clone();
                let failed = q.port.failed.clone();
                let (tx, rx) = oneshot::channel();
                let cancelled = Arc::new(AtomicBool::new(false));
                let gate = c.gate;
                let proof = c.prepare_proof.clone();
                let permit = Admission {
                    cancelled: cancelled.clone(),
                    check: Box::new(move || {
                        !*stop.borrow()
                            && !failed.load(Ordering::SeqCst)
                            && !hold.held()
                            && policy.gate() == Some(gate)
                            && recovery::proof_intact(&policy, proof.as_deref())
                    }),
                };
                let worker = std::thread::Builder::new()
                    .name("mesh-project-prepare".into())
                    .spawn(move || {
                        if !permit.active() {
                            return;
                        }
                        let _ = tx.send(launch(cwd, device, permit));
                    })
                    .map_err(|_| Error::Denied)?;
                self.preparing = true;
                *preparing = Some(Prepared {
                    version: c.version,
                    proof: c.prepare_proof,
                    gate,
                    answer: rx,
                    cancelled,
                    worker: Some(worker),
                });
            }
            _ => {
                let restrict = c.action.restricts();
                self.save(c, allowed)?;
                if restrict {
                    q.port.hold.finish(&click.token, self.state()?.paused);
                    self.preparing = false;
                    *preparing = None;
                }
            }
        }
        Ok(())
    }

    fn finish_prepare(
        &mut self,
        pending: &mut Option<Prepared>,
        gate: Gate,
        held: bool,
    ) -> Result<bool, Error> {
        let Some(p) = pending else {
            return Ok(false);
        };
        match p.answer.try_recv() {
            Err(oneshot::error::TryRecvError::Empty) => return Ok(false),
            Ok(Ok(live))
                if !held
                    && p.gate == gate
                    && self.state()?.version == p.version
                    && p.proof.as_deref() == self.proof()
                    && recovery::proof_intact(&self.policy, p.proof.as_deref()) =>
            {
                self.live = Some(live);
                self.candidate_until = Some(Instant::now() + TTL);
            }
            Ok(Err(reason)) => self.message = format!("{reason}，未指定主控"),
            _ => self.message = "候选已失效，未指定主控".into(),
        }
        *pending = None;
        self.preparing = false;
        Ok(true)
    }
    // An acknowledgement changes one informational row only. It must not
    // invalidate an operator's still-current, one-use local choice.
    fn refresh_menu_share(&mut self, port: &ProjectPort) -> Result<bool, Error> {
        let old = self.sharing.line();
        let was_frozen = self.sharing.frozen();
        if !self.refresh_share()? {
            return Ok(false);
        }
        if was_frozen != self.sharing.frozen() {
            return Ok(true);
        }
        let (Some(before), Some(after)) = (old, self.sharing.line()) else {
            return Ok(true);
        };
        Ok(!port.panels.send_if_modified(|p| {
            if let Some(row) = p
                .rows
                .iter_mut()
                .find(|r| r.token.is_none() && r.text == before)
            {
                row.text = after;
                true
            } else {
                false
            }
        }))
    }
    async fn run(&mut self, mut q: Queues, launch: Launch) -> Result<(), Error> {
        if let Some(router) = &self.policy.router {
            router
                .project_view
                .set(q.port.clone())
                .map_err(|_| Error::Denied)?;
        }
        if let Some(d) = self.delivery.as_mut() {
            let port = q.port.clone();
            let stop = q.stop.clone();
            d.enabled = Arc::new(move || port.may_publish() && !*stop.borrow());
        }
        let mut tick = tokio::time::interval(Duration::from_millis(400));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut preparing: Option<Prepared> = None;
        let mut redraw = true;
        let mut held = false;
        loop {
            if *q.stop.borrow() {
                break;
            }
            redraw |= self.refresh_menu_share(&q.port)?;
            if redraw {
                let mut visible_gate = self.last_gate;
                visible_gate.blocked |= self.sharing.frozen();
                let panel = self.render(visible_gate, held)?;
                q.port.publish(panel);
                redraw = false;
            }
            let event = tokio::select! {biased;
                _=q.stop.changed()=>break,
                _=q.tray.changed()=>return Err(Error::Denied),
                Some(click)=q.control.recv()=>Some(Event::Click(click)),
                _=tick.tick()=>None,
                Some(event)=q.ordinary.recv()=>Some(event),
            };
            self.journal.check()?;
            redraw |= self.refresh_menu_share(&q.port)?;
            let policy_gate = self.policy.gate().ok_or(Error::Denied)?;
            let mut gate = policy_gate;
            gate.blocked |= self.sharing.frozen();
            let hold = q.port.hold.held();
            redraw |= held != hold;
            held = hold;
            redraw |= self.refresh_link(gate);
            redraw |= self.refresh(gate);
            if !held && (event.is_none() || redraw) {
                redraw |= self.refresh_recovery();
            }
            if preparing.as_ref().is_some_and(|p| {
                p.gate != gate
                    || held
                    || p.proof.as_deref() != self.proof()
                    || !recovery::proof_intact(&self.policy, p.proof.as_deref())
            }) {
                preparing = None;
                self.preparing = false;
                self.message = "准备已停止，未指定主控".into();
                redraw = true;
            }
            redraw |= self.finish_prepare(&mut preparing, gate, held)?;
            redraw |= self.refresh_delivery()?;
            match event {
                Some(Event::Exchange(request)) => {
                    let (incoming, tx) = *request;
                    if !tx.is_closed() && !held {
                        let revision = self.state()?.version.revision;
                        let before = self.menu_stamp();
                        let work_before = self.dispatch_stamp();
                        let restricted = self.peer_restricted();
                        let feedback = self.message.clone();
                        let live = self.live.is_some();
                        let allowed =
                            || !tx.is_closed() && !*q.stop.borrow() && q.port.may_publish();
                        let answer = match self.exchange(incoming, allowed) {
                            Ok(frame) => frame,
                            Err(Error::Denied | Error::Changed) => None,
                            Err(e) => return Err(e),
                        };
                        redraw |= revision != self.state()?.version.revision
                            || before != self.menu_stamp()
                            || work_before != self.dispatch_stamp()
                            || restricted != self.peer_restricted()
                            || feedback != self.message
                            || live != self.live.is_some();
                        let _ = tx.send(answer);
                    }
                }
                Some(Event::Pull(request)) => {
                    let (pull, auth, tx) = *request;
                    if !tx.is_closed() {
                        let frozen = self.sharing.frozen();
                        let answer = self.answer(pull, &auth, gate, held);
                        redraw |= frozen != self.sharing.frozen();
                        let _ = tx.send(answer);
                    }
                }
                Some(Event::Read((query, tx))) => {
                    if !tx.is_closed() {
                        let result = self.read(query, policy_gate, held).unwrap_or_else(
                            |_| json!({"ok":false,"version":VERSION,"code":"DENIED"}),
                        );
                        let _ = tx.send(result);
                    }
                }
                Some(Event::Click(click)) => {
                    match self.click(click, &q, &launch, &mut preparing) {
                        Ok(()) => {}
                        Err(Error::Denied | Error::Changed) => {
                            self.message = "未受理，项目或会话状态已改变".into()
                        }
                        Err(e) => return Err(e),
                    }
                    held = q.port.hold.held();
                    redraw = true;
                }
                None => {}
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
