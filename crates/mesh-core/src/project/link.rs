//! One private transport for both directions. The initial partner polls the
//! origin. Neither station starts a daemon, adapter, mailbox or MCP endpoint.
use super::*;
use crate::{PeerHttpClient, PeerHttpServer};
use mesh_platform::tailscale::query_and_verify_tailscale;
use mesh_protocol::{
    handoff::{Frame, Side},
    NONCE_TTL_MS,
};
use std::{collections::BTreeMap, sync::Mutex};
use tokio::task::JoinHandle;

pub(crate) struct Link {
    policy: Policy,
    pair: Arc<pair::Pair>,
    port: ProjectPort,
    nonces: Mutex<BTreeMap<String, Instant>>,
}

impl Link {
    pub(super) fn new(policy: Policy, port: ProjectPort) -> Option<Arc<Self>> {
        let pair = policy.pair.clone()?;
        Some(Arc::new(Self {
            policy,
            pair,
            port,
            nonces: Mutex::default(),
        }))
    }
    pub(crate) fn config(&self) -> &MeshConfig {
        &self.pair.config
    }
    pub(crate) fn allowed(&self) -> bool {
        self.port.may_publish()
            && self.pair.verified()
            && !self.policy.link_disabled()
            && self.policy.gate().is_some_and(|g| g.start && !g.blocked)
    }
    pub(crate) async fn answer(&self, from: &str, nonce: String, frame: Frame) -> Option<Frame> {
        if self.pair.side != Side::Origin
            || from != self.pair.peer()
            || !frame.valid()
            || !self.allowed()
        {
            return None;
        }
        // Application challenges are independently single-use, including
        // across listener restarts and replay of otherwise valid HTTP bodies.
        {
            let mut set = self.nonces.lock().ok()?;
            set.retain(|_, t| t.elapsed() < Duration::from_millis(NONCE_TTL_MS as u64));
            if set.len() >= 4096 || set.contains_key(&nonce) {
                return None;
            }
            set.insert(nonce, Instant::now());
        }
        self.port.exchange(Some(frame)).await
    }
    async fn monitor(self: Arc<Self>) {
        loop {
            let cfg = self.pair.config.clone();
            let ok = tokio::task::spawn_blocking(move || query_and_verify_tailscale(&cfg))
                .await
                .ok()
                .and_then(Result::ok)
                .is_some_and(|s| s.peers.get(self.pair.peer()).is_some_and(|n| n.online));
            self.pair.set_verified(ok);
            tokio::time::sleep(Duration::from_secs(if ok { 10 } else { 3 })).await;
        }
    }
    pub(super) async fn poll(&self, client: &PeerHttpClient) -> bool {
        if !self.allowed() || self.pair.side != Side::Partner {
            return false;
        }
        let Some(frame) = self.port.exchange(None).await else {
            return false;
        };
        if !self.allowed() {
            return false;
        }
        let Ok(answer) = client.handoff(self.pair.peer(), &frame).await else {
            return false;
        };
        if !self.allowed() || !answer.valid() {
            return false;
        }
        let _ = self.port.exchange(Some(answer)).await;
        true
    }
}

pub(super) struct Connection {
    _server: Option<PeerHttpServer>,
    monitor: JoinHandle<()>,
    connector: Option<JoinHandle<()>>,
}
impl Drop for Connection {
    fn drop(&mut self) {
        self.monitor.abort();
        if let Some(c) = &self.connector {
            c.abort()
        }
    }
}
pub(super) async fn start(policy: Policy, port: ProjectPort) -> Option<Connection> {
    let link = Link::new(policy, port)?;
    let mut server = None;
    let mut connector = None;
    if link.pair.side == Side::Origin {
        server = Some(PeerHttpServer::start_handoff(link.clone()).await.ok()?);
    } else {
        let client = PeerHttpClient::from_config(link.config()).ok()?;
        let client_link = link.clone();
        connector = Some(tokio::spawn(async move {
            loop {
                let ok = client_link.poll(&client).await;
                tokio::time::sleep(Duration::from_millis(if ok { 450 } else { 1100 })).await;
            }
        }));
    }
    Some(Connection {
        _server: server,
        monitor: tokio::spawn(link.monitor()),
        connector,
    })
}
