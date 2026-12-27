use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use mesh_protocol::{
    parse_canonical_uuid, parse_tailscale_ipv4, sign_request, sign_response, validate_timestamp,
    verify_request, verify_response, Envelope, HealthResponse, MeshConfig, PeerSessionsResponse,
    Receipt, RequestSigFields, ResponseSigFields, StartRequest, HDR_FROM_HOST, HDR_NONCE,
    HDR_RESPONSE_SIGNATURE, HDR_SIGNATURE, HDR_TIMESTAMP_MS, HDR_TO_HOST, MAX_HTTP_BODY_BYTES,
};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::json;
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use uuid::Uuid;

use crate::inbox::now_epoch_ms;
use crate::project::link::Link;
use crate::router::{MeshRouter, RouterError};
use mesh_protocol::{handoff, project_view as view};

pub const PEER_HTTP_TIMEOUT: Duration = Duration::from_secs(20);
pub const PEER_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
pub const PEER_QUERY_TIMEOUT: Duration = Duration::from_secs(4);

#[derive(Debug, Error)]
pub enum TransportError {
    #[error("tailscale bind IP validation failed: {0}")]
    InvalidBindIp(String),
    #[error("unknown peer host: {0}")]
    UnknownPeer(String),
    #[error("http transport failed: {0}")]
    Http(String),
    #[error("peer response signature missing or invalid")]
    InvalidResponseSignature,
    #[error("peer returned error HTTP {status}: {body}")]
    RemoteStatus { status: u16, body: String },
    #[error("incompatible or oversized project view")]
    InvalidView,
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

/// Cross-host authenticated HTTP client (no system proxy, no redirects, bidirectional HMAC).
#[derive(Clone)]
pub struct PeerHttpClient {
    self_host: String,
    client: reqwest::Client,
    peers: BTreeMap<String, PeerEndpoint>,
}

#[derive(Clone)]
pub struct PeerEndpoint {
    pub ip: String,
    pub port: u16,
    pub key: [u8; 32],
}

impl PeerHttpClient {
    pub fn from_config(config: &MeshConfig) -> Result<Self, TransportError> {
        let mut peers = BTreeMap::new();
        for (host, pcfg) in &config.peers {
            let key = config
                .peer_key(host)
                .map_err(|e| TransportError::Http(e.to_string()))?;
            peers.insert(
                host.clone(),
                PeerEndpoint {
                    ip: pcfg.ip.clone(),
                    port: pcfg.port,
                    key,
                },
            );
        }
        Self::with_endpoints(config.host.clone(), peers)
    }

    pub fn with_endpoints(
        self_host: String,
        peers: BTreeMap<String, PeerEndpoint>,
    ) -> Result<Self, TransportError> {
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(PEER_CONNECT_TIMEOUT)
            .timeout(PEER_HTTP_TIMEOUT)
            .build()
            .map_err(|e| TransportError::Http(e.to_string()))?;
        Ok(Self {
            self_host,
            client,
            peers,
        })
    }

    pub fn override_peer_addr(&mut self, peer_host: &str, addr: SocketAddr) {
        if let Some(ep) = self.peers.get_mut(peer_host) {
            ep.ip = addr.ip().to_string();
            ep.port = addr.port();
        }
    }

    pub async fn get_health(&self, peer_host: &str) -> Result<HealthResponse, TransportError> {
        self.send_signed_get(peer_host, "/v1/health", PEER_QUERY_TIMEOUT)
            .await
    }

    pub async fn get_sessions(
        &self,
        peer_host: &str,
    ) -> Result<PeerSessionsResponse, TransportError> {
        self.send_signed_get(peer_host, "/v1/sessions", PEER_QUERY_TIMEOUT)
            .await
    }

    pub async fn get_receipt(
        &self,
        peer_host: &str,
        msg_id: &str,
    ) -> Result<Option<Receipt>, TransportError> {
        let target = format!("/v1/receipt/{msg_id}");
        match self
            .send_signed_get::<Receipt>(peer_host, &target, PEER_HTTP_TIMEOUT)
            .await
        {
            Ok(r) => Ok(Some(r)),
            Err(TransportError::RemoteStatus { status: 404, .. }) => Ok(None),
            Err(e) => Err(e),
        }
    }

    pub async fn post_deliver(
        &self,
        peer_host: &str,
        envelope: &Envelope,
    ) -> Result<Receipt, TransportError> {
        self.send_signed_post(peer_host, "/v1/deliver", envelope)
            .await
    }

    pub async fn post_start(
        &self,
        peer_host: &str,
        req: &StartRequest,
    ) -> Result<Receipt, TransportError> {
        self.send_signed_post(peer_host, "/v1/start", req).await
    }

    pub(crate) async fn handoff(
        &self,
        peer: &str,
        frame: &handoff::Frame,
    ) -> Result<handoff::Frame, TransportError> {
        let bytes = serde_json::to_vec(frame)?;
        if bytes.len() > handoff::MAX_FRAME || !frame.valid() {
            return Err(TransportError::InvalidView);
        }
        self.send_signed(peer, "POST", handoff::ROUTE, &bytes, PEER_QUERY_TIMEOUT)
            .await
    }
    pub(crate) async fn pull_view(
        &self,
        request: &view::Pull,
    ) -> Result<view::Reply, TransportError> {
        let bytes = serde_json::to_vec(request)?;
        if !view::fits(&bytes) || !request.grant.valid() || request.grant.reader != self.self_host {
            return Err(TransportError::InvalidView);
        }
        self.send_signed(
            &request.grant.source,
            "POST",
            view::ROUTE,
            &bytes,
            PEER_QUERY_TIMEOUT,
        )
        .await
    }

    async fn send_signed_get<R: DeserializeOwned>(
        &self,
        peer_host: &str,
        raw_target: &str,
        timeout: Duration,
    ) -> Result<R, TransportError> {
        self.send_signed(peer_host, "GET", raw_target, &[], timeout)
            .await
    }

    async fn send_signed_post<B: Serialize, R: DeserializeOwned>(
        &self,
        peer_host: &str,
        raw_target: &str,
        body: &B,
    ) -> Result<R, TransportError> {
        let bytes = serde_json::to_vec(body)?;
        self.send_signed(peer_host, "POST", raw_target, &bytes, PEER_HTTP_TIMEOUT)
            .await
    }

    async fn send_signed<R: DeserializeOwned>(
        &self,
        peer_host: &str,
        method: &str,
        raw_target: &str,
        raw_body: &[u8],
        timeout: Duration,
    ) -> Result<R, TransportError> {
        let ep = self
            .peers
            .get(peer_host)
            .ok_or_else(|| TransportError::UnknownPeer(peer_host.to_owned()))?;
        let nonce = Uuid::new_v4().hyphenated().to_string();
        let ts_ms = now_epoch_ms();
        let fields = RequestSigFields {
            method,
            raw_target,
            from_host: &self.self_host,
            to_host: peer_host,
            timestamp_ms: ts_ms,
            nonce: &nonce,
            raw_body,
        };
        let sig = sign_request(&ep.key, &fields);
        let url = format!("http://{}:{}{}", ep.ip, ep.port, raw_target);

        let mut builder = match method {
            "GET" => self.client.get(&url),
            "POST" => self
                .client
                .post(&url)
                .header("content-type", "application/json")
                .body(raw_body.to_vec()),
            other => return Err(TransportError::Http(format!("unsupported method {other}"))),
        };
        builder = builder
            .timeout(timeout)
            .header(HDR_FROM_HOST, &self.self_host)
            .header(HDR_TO_HOST, peer_host)
            .header(HDR_TIMESTAMP_MS, ts_ms.to_string())
            .header(HDR_NONCE, &nonce)
            .header(HDR_SIGNATURE, sig);

        let mut resp = builder
            .send()
            .await
            .map_err(|e| TransportError::Http(e.to_string()))?;
        let status = resp.status().as_u16();
        let resp_sig = resp
            .headers()
            .get(HDR_RESPONSE_SIGNATURE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
            .ok_or(TransportError::InvalidResponseSignature)?;
        let envelope = match raw_target {
            handoff::ROUTE => Some(handoff::MAX_FRAME),
            view::ROUTE => Some(view::MAX_FRAME),
            _ => None,
        };
        let resp_bytes = if let Some(limit) = envelope {
            let mut bytes = Vec::new();
            while let Some(chunk) = resp
                .chunk()
                .await
                .map_err(|_| TransportError::Http("view unavailable".into()))?
            {
                // No authenticated response exists at this point. Never retire a
                // grant based on a transport failure before signature validation.
                if chunk.len() > limit - bytes.len() {
                    return Err(TransportError::InvalidResponseSignature);
                }
                bytes.extend_from_slice(&chunk);
            }
            Bytes::from(bytes)
        } else {
            resp.bytes()
                .await
                .map_err(|e| TransportError::Http(e.to_string()))?
        };

        // Verify peer response HMAC bound to echoed request nonce & status!
        let resp_fields = ResponseSigFields {
            status,
            echo_nonce: &nonce,
            from_host: peer_host,
            to_host: &self.self_host,
            raw_body: &resp_bytes,
        };
        verify_response(&ep.key, &resp_fields, &resp_sig)
            .map_err(|_| TransportError::InvalidResponseSignature)?;

        if !(200..300).contains(&status) {
            return Err(TransportError::RemoteStatus {
                status,
                body: if envelope.is_some() {
                    String::new()
                } else {
                    String::from_utf8_lossy(&resp_bytes).into_owned()
                },
            });
        }
        Ok(serde_json::from_slice(&resp_bytes)?)
    }
}

/// Optional peer IP overrides for loopback integration tests (always empty in production).
#[derive(Clone, Default)]
pub struct PeerServerOptions {
    pub peer_ip_overrides: BTreeMap<String, IpAddr>,
}

#[derive(Clone)]
enum Listener {
    Mesh(Arc<MeshRouter>),
    Handoff(Arc<Link>),
}
pub struct PeerHttpServer {
    local_addr: SocketAddr,
    shutdown_tx: Option<oneshot::Sender<()>>,
}

impl PeerHttpServer {
    /// Production bind: strictly enforces `bind_tailscale_ip` is a valid Tailscale CGNAT IPv4
    /// (hard-refuses `0.0.0.0`, `127.0.0.1`, LAN IPs) and enforces exact peer source IP matching.
    pub async fn start_tailscale(router: Arc<MeshRouter>) -> Result<Self, TransportError> {
        let cfg = router.config();
        let bind_ip = parse_tailscale_ipv4(&cfg.bind_tailscale_ip)
            .map_err(|e| TransportError::InvalidBindIp(e.to_string()))?;
        let addr = SocketAddr::new(IpAddr::V4(bind_ip), cfg.port);
        Self::bind_internal(addr, Listener::Mesh(router), PeerServerOptions::default()).await
    }
    pub(crate) async fn start_handoff(link: Arc<Link>) -> Result<Self, TransportError> {
        let cfg = link.config();
        let ip = parse_tailscale_ipv4(&cfg.bind_tailscale_ip)
            .map_err(|e| TransportError::InvalidBindIp(e.to_string()))?;
        let addr = SocketAddr::new(IpAddr::V4(ip), cfg.port);
        Self::bind_internal(addr, Listener::Handoff(link), PeerServerOptions::default()).await
    }
    #[cfg(test)]
    pub(crate) async fn test_handoff(
        addr: SocketAddr,
        link: Arc<Link>,
        options: PeerServerOptions,
    ) -> Result<Self, TransportError> {
        Self::bind_internal(addr, Listener::Handoff(link), options).await
    }

    /// Loopback test bind helper (still verifies full HMAC, duplicate headers, body cap,
    /// timestamp window, replay nonces, ACLs, and optional peer IP enforcement).
    pub async fn start_bound_for_test(
        addr: SocketAddr,
        router: Arc<MeshRouter>,
        options: PeerServerOptions,
    ) -> Result<Self, TransportError> {
        Self::bind_internal(addr, Listener::Mesh(router), options).await
    }

    async fn bind_internal(
        addr: SocketAddr,
        service: Listener,
        options: PeerServerOptions,
    ) -> Result<Self, TransportError> {
        let listener = TcpListener::bind(addr).await?;
        let local_addr = listener.local_addr()?;
        let (tx, mut rx) = oneshot::channel::<()>();
        let options = Arc::new(options);

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut rx => break,
                    accept_res = listener.accept() => {
                        let Ok((stream, remote_addr)) = accept_res else {
                            continue;
                        };
                        let io = TokioIo::new(stream);
                        let r = service.clone();
                        let opts = Arc::clone(&options);
                        tokio::spawn(async move {
                            let svc = service_fn(move |req| {
                                let r = r.clone();
                                let opts = Arc::clone(&opts);
                                async move {
                                    Ok::<_, std::convert::Infallible>(
                                        handle_http_request(req, remote_addr, r, opts).await
                                    )
                                }
                            });
                            let _ = http1::Builder::new().serve_connection(io, svc).await;
                        });
                    }
                }
            }
        });

        Ok(Self {
            local_addr,
            shutdown_tx: Some(tx),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn stop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}

impl Drop for PeerHttpServer {
    fn drop(&mut self) {
        self.stop();
    }
}

async fn handle_http_request(
    req: Request<Incoming>,
    remote_addr: SocketAddr,
    service: Listener,
    options: Arc<PeerServerOptions>,
) -> Response<Full<Bytes>> {
    let config = match &service {
        Listener::Mesh(router) => router.config(),
        Listener::Handoff(link) => link.config().clone(),
    };
    let method = req.method().clone();
    let raw_target = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str().to_owned())
        .unwrap_or_else(|| "/".to_owned());

    if matches!(service, Listener::Handoff(_))
        && (method != Method::POST || raw_target != handoff::ROUTE)
    {
        return plain_json_response(StatusCode::NOT_FOUND, &json!({"error":"UNAVAILABLE"}), None);
    }

    // Reject duplicate `X-Mesh-*` headers immediately (400).
    for name in req.headers().keys() {
        let lower = name.as_str().to_ascii_lowercase();
        if lower.starts_with("x-mesh-") && req.headers().get_all(name).iter().count() > 1 {
            return plain_json_response(
                StatusCode::BAD_REQUEST,
                &json!({ "error": "DUPLICATE_MESH_HEADER" }),
                None,
            );
        }
    }

    let get_hdr = |key: &str| -> Option<String> {
        req.headers()
            .get(key)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
    };

    let (Some(from_host), Some(to_host), Some(ts_str), Some(nonce), Some(sig)) = (
        get_hdr(HDR_FROM_HOST),
        get_hdr(HDR_TO_HOST),
        get_hdr(HDR_TIMESTAMP_MS),
        get_hdr(HDR_NONCE),
        get_hdr(HDR_SIGNATURE),
    ) else {
        return plain_json_response(
            StatusCode::UNAUTHORIZED,
            &json!({ "error": "MISSING_AUTH_HEADERS" }),
            None,
        );
    };

    if to_host != config.host {
        return plain_json_response(
            StatusCode::UNAUTHORIZED,
            &json!({ "error": "TARGET_HOST_MISMATCH" }),
            None,
        );
    }

    let Some(peer_cfg) = config.peers.get(&from_host) else {
        return plain_json_response(
            StatusCode::UNAUTHORIZED,
            &json!({ "error": "UNKNOWN_PEER" }),
            None,
        );
    };

    let Ok(peer_key) = config.peer_key(&from_host) else {
        return plain_json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &json!({ "error": "INVALID_PEER_KEY" }),
            None,
        );
    };

    // Enforce remote TCP peer IP equals configured peer IP (or explicit test override).
    let expected_ip: Option<IpAddr> = options
        .peer_ip_overrides
        .get(&from_host)
        .copied()
        .or_else(|| peer_cfg.ip.parse().ok());
    if expected_ip != Some(remote_addr.ip()) {
        return plain_json_response(
            StatusCode::FORBIDDEN,
            &json!({ "error": "PEER_IP_MISMATCH" }),
            None,
        );
    }

    // Validate canonical UUID nonce & timestamp skew window (±120s).
    if parse_canonical_uuid(&nonce).is_err() {
        return plain_json_response(
            StatusCode::BAD_REQUEST,
            &json!({ "error": "INVALID_NONCE" }),
            None,
        );
    }
    let Ok(ts_ms) = ts_str.parse::<i64>() else {
        return plain_json_response(
            StatusCode::BAD_REQUEST,
            &json!({ "error": "INVALID_TIMESTAMP" }),
            None,
        );
    };
    let now_ms = now_epoch_ms();
    if validate_timestamp(ts_ms, now_ms).is_err() {
        return plain_json_response(
            StatusCode::UNAUTHORIZED,
            &json!({ "error": "TIMESTAMP_OUT_OF_WINDOW" }),
            None,
        );
    }

    // Apply the smaller project envelope bound before allocation as well.
    let limit = if raw_target == handoff::ROUTE {
        handoff::MAX_FRAME
    } else if raw_target == view::ROUTE {
        view::MAX_FRAME
    } else {
        MAX_HTTP_BODY_BYTES
    };
    let limited = Limited::new(req.into_body(), limit);
    let raw_body = match limited.collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(err) => {
            if err
                .downcast_ref::<http_body_util::LengthLimitError>()
                .is_some()
            {
                return plain_json_response(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    &json!({ "error": "BODY_TOO_LARGE" }),
                    None,
                );
            }
            return plain_json_response(
                StatusCode::BAD_REQUEST,
                &json!({ "error": "BODY_READ_ERROR" }),
                None,
            );
        }
    };

    // Constant-time HMAC verification over method, raw target, hosts, timestamp, nonce, body SHA-256.
    let sig_fields = RequestSigFields {
        method: method.as_str(),
        raw_target: &raw_target,
        from_host: &from_host,
        to_host: &to_host,
        timestamp_ms: ts_ms,
        nonce: &nonce,
        raw_body: &raw_body,
    };
    if verify_request(&peer_key, &sig_fields, &sig).is_err() {
        return plain_json_response(
            StatusCode::UNAUTHORIZED,
            &json!({ "error": "INVALID_SIGNATURE" }),
            None,
        );
    }

    // From this point on, the request is authenticated; sign EVERY response back to `from_host`!
    let sign_ctx = Some(ResponseSignCtx {
        key: peer_key,
        echo_nonce: nonce.clone(),
        self_host: config.host.clone(),
        peer_host: from_host.clone(),
    });

    let router = match service {
        Listener::Mesh(router) => router,
        Listener::Handoff(link) => {
            let reject = || {
                plain_json_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    &json!({"error":"UNAVAILABLE"}),
                    sign_ctx.as_ref(),
                )
            };
            let Ok(frame) = serde_json::from_slice::<handoff::Frame>(&raw_body) else {
                return reject();
            };
            let Some(answer) = link.answer(&from_host, nonce, frame).await else {
                return reject();
            };
            if !answer.valid()
                || !serde_json::to_vec(&answer).is_ok_and(|v| v.len() <= handoff::MAX_FRAME)
            {
                return reject();
            }
            let response = plain_json_response(StatusCode::OK, &answer, sign_ctx.as_ref());
            return if link.allowed() { response } else { reject() };
        }
    };
    if !router.is_tailscale_healthy() {
        return plain_json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            &json!({ "error": "TAILSCALE_UNHEALTHY" }),
            sign_ctx.as_ref(),
        );
    }

    let path = raw_target.split('?').next().unwrap_or(&raw_target);
    match (method, path) {
        (Method::POST, view::ROUTE) if raw_target == view::ROUTE => {
            let st = router.store().clone();
            let fh = from_host.clone();
            match tokio::task::spawn_blocking(move || st.record_read_nonce(&fh, &nonce, now_ms))
                .await
            {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    return router_error_response(RouterError::Store(e), sign_ctx.as_ref())
                }
                Err(_) => {
                    return router_error_response(
                        RouterError::Store(mesh_store::StoreError::ActorClosed),
                        sign_ctx.as_ref(),
                    )
                }
            }
            let reject = |status| {
                plain_json_response(
                    status,
                    &json!({"error":"VIEW_UNAVAILABLE"}),
                    sign_ctx.as_ref(),
                )
            };
            let Ok(pull) = serde_json::from_slice::<view::Pull>(&raw_body) else {
                return reject(StatusCode::BAD_REQUEST);
            };
            if !pull.grant.valid()
                || pull.grant.source != config.host
                || pull.grant.reader != from_host
            {
                return reject(StatusCode::FORBIDDEN);
            }
            let Some(auth) = crate::project::sharing::endpoint(&config, &from_host) else {
                return reject(StatusCode::FORBIDDEN);
            };
            let Some(port) = router.project_view.get() else {
                return reject(StatusCode::SERVICE_UNAVAILABLE);
            };
            let Some((answer, permit)) = port.pull(pull, auth).await else {
                return reject(StatusCode::SERVICE_UNAVAILABLE);
            };
            if !serde_json::to_vec(&answer).is_ok_and(|v| view::fits(&v)) {
                return reject(StatusCode::PAYLOAD_TOO_LARGE);
            }
            let response = plain_json_response(StatusCode::OK, &answer, sign_ctx.as_ref());
            if let Some(release) = permit {
                let check =
                    tokio::task::spawn_blocking(move || release.allowed().then_some(release)).await;
                if !matches!(check, Ok(Some(permit)) if port.may_publish() && permit.current()) {
                    return reject(StatusCode::SERVICE_UNAVAILABLE);
                }
            }
            response
        }
        (Method::GET, "/v1/health") => {
            let st = router.store().clone();
            let fh = from_host.clone();
            let nc = nonce.clone();
            match tokio::task::spawn_blocking(move || st.record_read_nonce(&fh, &nc, now_ms)).await
            {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    return router_error_response(RouterError::Store(e), sign_ctx.as_ref())
                }
                Err(_) => {
                    return router_error_response(
                        RouterError::Store(mesh_store::StoreError::ActorClosed),
                        sign_ctx.as_ref(),
                    );
                }
            }
            let body = router.health_response(now_ms);
            plain_json_response(StatusCode::OK, &body, sign_ctx.as_ref())
        }
        (Method::GET, "/v1/sessions") => {
            let st = router.store().clone();
            let fh = from_host.clone();
            let nc = nonce.clone();
            match tokio::task::spawn_blocking(move || st.record_read_nonce(&fh, &nc, now_ms)).await
            {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    return router_error_response(RouterError::Store(e), sign_ctx.as_ref())
                }
                Err(_) => {
                    return router_error_response(
                        RouterError::Store(mesh_store::StoreError::ActorClosed),
                        sign_ctx.as_ref(),
                    );
                }
            }
            let body = router.peer_sessions_response_async().await;
            plain_json_response(StatusCode::OK, &body, sign_ctx.as_ref())
        }
        (Method::POST, "/v1/deliver") => {
            let envelope: Envelope = match serde_json::from_slice(&raw_body) {
                Ok(e) => e,
                Err(_) => {
                    return plain_json_response(
                        StatusCode::BAD_REQUEST,
                        &json!({ "error": "INVALID_ENVELOPE_JSON" }),
                        sign_ctx.as_ref(),
                    );
                }
            };
            match router
                .handle_inbound_deliver(&from_host, &nonce, envelope, now_ms)
                .await
            {
                Ok(receipt) => plain_json_response(StatusCode::OK, &receipt, sign_ctx.as_ref()),
                Err(err) => router_error_response(err, sign_ctx.as_ref()),
            }
        }
        (Method::POST, "/v1/start") => {
            let start_req: StartRequest = match serde_json::from_slice(&raw_body) {
                Ok(r) => r,
                Err(_) => {
                    return plain_json_response(
                        StatusCode::BAD_REQUEST,
                        &json!({ "error": "INVALID_START_JSON" }),
                        sign_ctx.as_ref(),
                    );
                }
            };
            match router
                .handle_inbound_start(&from_host, &nonce, start_req, now_ms)
                .await
            {
                Ok(receipt) => plain_json_response(StatusCode::OK, &receipt, sign_ctx.as_ref()),
                Err(err) => router_error_response(err, sign_ctx.as_ref()),
            }
        }
        (Method::GET, p) if p.starts_with("/v1/receipt/") => {
            let msg_id = &p["/v1/receipt/".len()..];
            if parse_canonical_uuid(msg_id).is_err() {
                return plain_json_response(
                    StatusCode::BAD_REQUEST,
                    &json!({ "error": "INVALID_MSG_ID" }),
                    sign_ctx.as_ref(),
                );
            }
            let st = router.store().clone();
            let fh = from_host.clone();
            let nc = nonce.clone();
            let mid = msg_id.to_owned();
            let res = tokio::task::spawn_blocking(move || {
                st.record_read_nonce(&fh, &nc, now_ms)?;
                st.get_receipt_for_peer(&mid, &fh)
            })
            .await;
            match res {
                Ok(Ok(Some(receipt))) => {
                    plain_json_response(StatusCode::OK, &receipt, sign_ctx.as_ref())
                }
                Ok(Ok(None)) => plain_json_response(
                    StatusCode::NOT_FOUND,
                    &json!({ "error": "RECEIPT_NOT_FOUND" }),
                    sign_ctx.as_ref(),
                ),
                Ok(Err(e)) => router_error_response(RouterError::Store(e), sign_ctx.as_ref()),
                Err(_) => router_error_response(
                    RouterError::Store(mesh_store::StoreError::ActorClosed),
                    sign_ctx.as_ref(),
                ),
            }
        }
        _ => plain_json_response(
            StatusCode::NOT_FOUND,
            &json!({ "error": "NOT_FOUND" }),
            sign_ctx.as_ref(),
        ),
    }
}

struct ResponseSignCtx {
    key: [u8; 32],
    echo_nonce: String,
    self_host: String,
    peer_host: String,
}

fn router_error_response(
    err: RouterError,
    sign: Option<&ResponseSignCtx>,
) -> Response<Full<Bytes>> {
    let (status, code) = match &err {
        RouterError::Store(mesh_store::StoreError::ReplyAuthorizationFailed(_))
        | RouterError::Store(mesh_store::StoreError::UnauthorizedAccess)
        | RouterError::Forbidden(_) => (StatusCode::FORBIDDEN, "FORBIDDEN"),
        RouterError::Store(mesh_store::StoreError::ReplayDetected) => {
            (StatusCode::UNAUTHORIZED, "REPLAY_DETECTED")
        }
        RouterError::Store(mesh_store::StoreError::IdempotencyConflict) => {
            (StatusCode::CONFLICT, "IDEMPOTENCY_CONFLICT")
        }
        RouterError::Store(mesh_store::StoreError::MeshPaused)
        | RouterError::Gate(_)
        | RouterError::TailscaleUnavailable => {
            (StatusCode::SERVICE_UNAVAILABLE, "PAUSED_OR_UNAVAILABLE")
        }
        RouterError::Store(mesh_store::StoreError::RateLimitExceeded(_))
        | RouterError::Store(mesh_store::StoreError::HopBudgetExhausted)
        | RouterError::Store(mesh_store::StoreError::ChainAmbiguous) => {
            (StatusCode::TOO_MANY_REQUESTS, "BUDGET_OR_RATE_LIMIT")
        }
        RouterError::InvalidRequest(_) | RouterError::Protocol(_) => {
            (StatusCode::BAD_REQUEST, "INVALID_REQUEST")
        }
        _ => (StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR"),
    };
    plain_json_response(status, &json!({ "error": code }), sign)
}

fn plain_json_response<T: Serialize>(
    status: StatusCode,
    value: &T,
    sign: Option<&ResponseSignCtx>,
) -> Response<Full<Bytes>> {
    let raw = serde_json::to_vec(value).unwrap_or_else(|_| b"{}".to_vec());
    let mut builder = Response::builder()
        .status(status)
        .header("content-type", "application/json");
    if let Some(ctx) = sign {
        let fields = ResponseSigFields {
            status: status.as_u16(),
            echo_nonce: &ctx.echo_nonce,
            from_host: &ctx.self_host,
            to_host: &ctx.peer_host,
            raw_body: &raw,
        };
        let rsig = sign_response(&ctx.key, &fields);
        builder = builder.header(HDR_RESPONSE_SIGNATURE, rsig);
    }
    builder
        .body(Full::new(Bytes::from(raw)))
        .expect("valid http response")
}
