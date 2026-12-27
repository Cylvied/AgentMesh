//! Dedicated receiver. No writer, session adapter, remote listener, MCP,
//! inbox, Bark or task service is initialized on this path.
use super::{
    sharing::{LocalFile, Pair},
    Panel,
};
use crate::{now_epoch_ms, PeerHttpClient, RuntimeStateFile, TransportError};
use mesh_platform::{
    project_view::{initialized, ViewHome},
    tailscale::query_and_verify_tailscale,
    verify_private_file, InstanceLock,
};
use mesh_protocol::{
    project::PAGE,
    project_view::{Cursor, Grant, Review},
    MeshConfig,
};
use mesh_store::{
    project::Error,
    project_view::{close_existing, Outcome, Replica, Stop},
};
use serde::{Deserialize, Serialize};
use std::{
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, oneshot};

pub const CHANNEL: &str = "mirror-v1";
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Query {
    Status {},
    Pending { token: String, offset: usize },
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Connection {
    Confirmed,
    Cached,
    CatchingUp,
    Offline,
    NetworkUnverified,
    PeerOffline,
    Paused,
    Unavailable,
}

#[derive(Serialize)]
pub struct Report {
    pub connection: Connection,
    pub grant: Grant,
    pub saved: Cursor,
    pub confirmed: Option<Cursor>,
    pub last_confirmed_ms: Option<i64>,
    pub age_seconds: Option<i64>,
    pub primary: Option<String>,
    pub live_at_check: Option<bool>,
    pub paused: bool,
    pub pending: usize,
    pub unread: usize,
    pub offset: usize,
    pub items: Vec<Review>,
    pub next_offset: Option<usize>,
    pub read_only: bool,
    pub takeover: bool,
}
impl Report {
    pub fn panel(&self) -> Panel {
        let mut p = Panel::notice(&format!(
            "{} → 本机 · 只读副本 · 不可接管",
            self.grant.source
        ));
        p.title = format!("待复核 {} · 未读 {}", self.pending, self.unread);
        p.info(format!(
            "项目 #{} · 授权 {} · 已保存至 {}",
            &self.grant.project[..8],
            self.grant.epoch,
            self.saved.seq
        ));
        let checked = self.confirmed.as_ref().map_or(0, |c| c.seq);
        p.info(match self.connection {
            Connection::Confirmed => format!("授权视图已同步至 {checked} · 仅限已核准字段"),
            _ => {
                let age = self
                    .age_seconds
                    .map_or("时间未知".into(), |v| format!("{v} 秒前"));
                let reason = match self.connection {
                    Connection::Paused => "本机暂停",
                    Connection::CatchingUp => "正在追赶",
                    Connection::Offline => "连接中断",
                    Connection::NetworkUnverified => "本机私网身份未核实",
                    Connection::PeerOffline => "对端设备离线",
                    Connection::Unavailable => "对端暂不可用",
                    _ => "本机缓存",
                };
                format!("{reason} · 上次确认 {checked}（{age}）· 可能有新变化")
            }
        });
        let who = self.primary.as_ref().map_or("未指定主控".into(), |s| {
            let live = match self.live_at_check {
                Some(true) => "核对时在线",
                Some(false) => "核对时离线",
                None => "在线状态未知",
            };
            format!("主控 Codex #{s} · {live}")
        });
        p.info(format!(
            "{} · {who}",
            if self.paused {
                "项目已暂停"
            } else {
                "项目未暂停"
            }
        ));
        p.info(format!("待复核 {} · 未读 {}", self.pending, self.unread));
        for (i, item) in self.items.iter().enumerate() {
            p.info(format!(
                "#{} · {} · {}",
                self.offset + i + 1,
                &item.commit[..8],
                if item.seen { "已读" } else { "未读" }
            ));
        }
        if self.pending > PAGE {
            p.info("更多待复核项可用 mirror-status 分页核对");
        }
        p
    }
}
pub type Lookup = (Query, oneshot::Sender<Option<Report>>);

/// The actor is the only owner of the replica. During slow node checks and
/// HTTP requests it can read the same committed page without a second cache.
pub(super) struct Display<'a> {
    queries: &'a mut mpsc::Receiver<Lookup>,
    redraw: &'a mut (dyn FnMut(Panel) + Send),
    tick: tokio::time::Interval,
}
impl<'a> Display<'a> {
    pub(super) fn new(
        queries: &'a mut mpsc::Receiver<Lookup>,
        redraw: &'a mut (dyn FnMut(Panel) + Send),
    ) -> Self {
        let mut tick = tokio::time::interval(Duration::from_millis(500));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        Self {
            queries,
            redraw,
            tick,
        }
    }
    fn respond(&mut self, mirror: &mut Mirror, (query, tx): Lookup) {
        if !tx.is_closed() {
            let _ = tx.send(mirror.report(query).ok().flatten());
        }
    }
}

pub struct Mirror {
    data: PathBuf,
    pair: Pair,
    cfg: MeshConfig,
    replica: Replica<LocalFile>,
    connection: Connection,
    live: Option<bool>,
    _lock: InstanceLock,
}
fn invalidate_reader(data: &Path) -> Result<(), Error> {
    if initialized(data) {
        let file = LocalFile(ViewHome::open_reader(data, false).map_err(|_| Error::Invalid)?);
        close_existing(file, Stop::Revoked)?;
    }
    Ok(())
}
fn permitted(data: &Path) -> Option<u64> {
    let path = data.join("runtime-state.json");
    if !path.try_exists().ok()? {
        return Some(0);
    }
    verify_private_file(&path).ok()?;
    let state: RuntimeStateFile = serde_json::from_slice(&std::fs::read(path).ok()?).ok()?;
    (!state.paused).then_some(state.pause_epoch)
}
impl Mirror {
    pub fn open(data: &Path, cache_only: bool) -> Result<Self, Error> {
        if !data.is_dir()
            || (!initialized(data)
                && (cache_only || !data.join(mesh_platform::project_view::GRANT_FILE).is_file()))
        {
            return Err(Error::Denied);
        }
        let lock = InstanceLock::acquire(data).map_err(|_| Error::Changed)?;
        let Some((pair, cfg)) = Pair::load(data, false) else {
            invalidate_reader(data)?;
            return Err(Error::Denied);
        };
        let (file, pin) = pair.open(data)?;
        let replica = if cache_only {
            Replica::cached(file, &pair.grant, &pin)?
        } else {
            Replica::open(file, &pair.grant, &pin)?
        };
        Ok(Self {
            data: data.into(),
            pair,
            cfg,
            replica,
            connection: Connection::Cached,
            live: None,
            _lock: lock,
        })
    }
    fn verify(&mut self) -> Result<(), Error> {
        if let Some(reason) = self.replica.stopped() {
            self.replica.close(reason)?;
            return Err(Error::Denied);
        }
        if Pair::load(&self.data, false).is_none_or(|(p, _)| p != self.pair) {
            self.replica.close(Stop::Revoked)?;
            return Err(Error::Denied);
        }
        Ok(())
    }
    pub fn stopped(&self) -> Option<Stop> {
        self.replica.stopped()
    }
    pub fn report(&mut self, query: Query) -> Result<Option<Report>, Error> {
        self.verify()?;
        let Some(page) = self.replica.page()? else {
            return Ok(None);
        };
        let offset = match query {
            Query::Status {} => 0,
            Query::Pending { token, offset }
                if token == page.saved.digest
                    && offset.is_multiple_of(PAGE)
                    && offset < page.image.reviews.len() =>
            {
                offset
            }
            _ => return Err(Error::Denied),
        };
        let age_seconds = page
            .checked_ms
            .and_then(|at| now_epoch_ms().checked_sub(at).filter(|v| *v >= 0))
            .map(|ms| ms / 1000);
        let connection =
            if self.connection == Connection::Confirmed && age_seconds.is_none_or(|v| v > 10) {
                Connection::Cached
            } else {
                self.connection
            };
        let report = Report {
            connection,
            grant: page.grant.clone(),
            saved: page.saved,
            confirmed: page.checked.cloned(),
            last_confirmed_ms: page.checked_ms,
            age_seconds,
            primary: page.image.primary.clone(),
            live_at_check: self.live.filter(|_| connection == Connection::Confirmed),
            paused: page.image.paused,
            pending: page.image.reviews.len(),
            unread: page.image.reviews.iter().filter(|r| !r.seen).count(),
            offset,
            next_offset: (offset + PAGE < page.image.reviews.len()).then_some(offset + PAGE),
            items: page
                .image
                .reviews
                .iter()
                .skip(offset)
                .take(PAGE)
                .cloned()
                .collect(),
            read_only: true,
            takeover: false,
        };
        self.verify()?;
        Ok(Some(report))
    }
    pub fn panel(&mut self) -> Panel {
        match self.report(Query::Status {}) {
            Ok(Some(r)) => r.panel(),
            Ok(None) => Panel::notice(match self.connection {
                Connection::Offline => "只读副本 · 连接中断，尚无完整快照",
                Connection::PeerOffline => "只读副本 · 对端离线，尚无完整快照",
                Connection::NetworkUnverified => "只读副本 · 本机未核实私网身份",
                Connection::Paused => "只读副本 · 同步已暂停",
                Connection::Unavailable => "只读副本 · 对端暂不可用",
                _ => "只读副本 · 正在核对完整快照…",
            }),
            Err(_) => Panel::notice(match self.stopped() {
                Some(Stop::Revoked) => "只读授权已关闭，请核对双方新授权后重启",
                _ => "历史待核实 · 已关闭查看，请保留两端记录",
            }),
        }
    }
    /// One bounded catch-up cycle. Never retry an effect; the only outgoing
    /// operation is a signed read with the last *durable* cursor.
    pub async fn sync(&mut self) -> Result<Connection, Error> {
        self.cycle(&mut None).await
    }
    pub async fn serve(
        &mut self,
        mut queries: mpsc::Receiver<Lookup>,
        mut redraw: impl FnMut(Panel) + Send,
    ) {
        let mut display = Some(Display::new(&mut queries, &mut redraw));
        loop {
            let next = tokio::time::Instant::now() + Duration::from_secs(5);
            let _ = self.cycle(&mut display).await;
            if let Some(d) = display.as_mut() {
                (d.redraw)(self.panel());
            }
            let next = next.max(tokio::time::Instant::now() + Duration::from_millis(200));
            self.during(tokio::time::sleep_until(next), &mut display)
                .await;
        }
    }
    pub(super) async fn during<T>(
        &mut self,
        task: impl std::future::Future<Output = T>,
        display: &mut Option<Display<'_>>,
    ) -> T {
        let Some(display) = display else {
            return task.await;
        };
        tokio::pin!(task);
        loop {
            tokio::select! {biased;
                result=&mut task=>return result,
                _=display.tick.tick()=> (display.redraw)(self.panel()),
                Some(q)=display.queries.recv()=>display.respond(self,q)
            }
        }
    }
    async fn cycle(&mut self, display: &mut Option<Display<'_>>) -> Result<Connection, Error> {
        self.verify()?;
        self.live = None;
        self.connection = Connection::CatchingUp;
        let Some(gate) = permitted(&self.data) else {
            return self.finish(Connection::Paused);
        };
        let cfg = self.cfg.clone();
        let check = self
            .during(
                tokio::task::spawn_blocking(move || query_and_verify_tailscale(&cfg)),
                display,
            )
            .await;
        let Ok(Ok(verified)) = check else {
            return self.finish(Connection::NetworkUnverified);
        };
        if !verified
            .peers
            .get(&self.pair.grant.source)
            .is_some_and(|node| node.online)
        {
            return self.finish(Connection::PeerOffline);
        }
        let client = PeerHttpClient::from_config(&self.cfg).map_err(|_| Error::Denied)?;
        self.transfer(&client, gate, display).await
    }
    fn finish(&mut self, status: Connection) -> Result<Connection, Error> {
        self.verify()?;
        self.connection = status;
        if status != Connection::Confirmed {
            self.live = None;
        }
        Ok(status)
    }
    #[cfg(test)]
    pub(super) async fn pull(
        &mut self,
        client: &PeerHttpClient,
        gate: u64,
    ) -> Result<Connection, Error> {
        self.transfer(client, gate, &mut None).await
    }
    pub(super) async fn transfer(
        &mut self,
        client: &PeerHttpClient,
        gate: u64,
        display: &mut Option<Display<'_>>,
    ) -> Result<Connection, Error> {
        self.connection = Connection::CatchingUp;
        let started = Instant::now();
        self.live = None;
        for _ in 0..128 {
            if started.elapsed() > Duration::from_secs(30) {
                break;
            }
            self.verify()?;
            if permitted(&self.data) != Some(gate) {
                return self.finish(Connection::Paused);
            }
            let request = self.replica.pull()?;
            let result = self.during(client.pull_view(&request), display).await;
            self.verify()?;
            let reply = match result {
                Ok(v) => v,
                Err(TransportError::RemoteStatus { status: 403, .. }) => {
                    self.replica.close(Stop::Revoked)?;
                    return Err(Error::Denied);
                }
                Err(
                    TransportError::RemoteStatus {
                        status: 400 | 404 | 409 | 413 | 426,
                        ..
                    }
                    | TransportError::InvalidView
                    | TransportError::Json(_),
                ) => {
                    self.replica.close(Stop::Conflict)?;
                    return Err(Error::Invalid);
                }
                Err(TransportError::RemoteStatus { .. }) => {
                    return self.finish(Connection::Unavailable)
                }
                Err(_) => return self.finish(Connection::Offline),
            };
            // A pause may discard uncommitted data but must never mask a
            // signed notification that the remote permission was withdrawn.
            if permitted(&self.data) != Some(gate)
                && !matches!(
                    reply.frame,
                    mesh_protocol::project_view::Frame::Closed {}
                        | mesh_protocol::project_view::Frame::Conflict {}
                )
            {
                return self.finish(Connection::Paused);
            }
            match self.replica.accept(reply, now_epoch_ms())? {
                Outcome::Advance => {
                    // Also give a waiting local query a turn when every batch
                    // happens to be ready on its first poll.
                    if let Some(d) = display.as_mut() {
                        if let Ok(q) = d.queries.try_recv() {
                            d.respond(self, q);
                        }
                    }
                }
                Outcome::Current { live } => {
                    self.live = Some(live);
                    return self.finish(Connection::Confirmed);
                }
                Outcome::Busy => return self.finish(Connection::Unavailable),
                Outcome::Gap | Outcome::Duplicate => return self.finish(Connection::CatchingUp),
                Outcome::Closed => return Err(Error::Denied),
                Outcome::Conflict => return Err(Error::Invalid),
            }
        }
        self.finish(Connection::CatchingUp)
    }
}
