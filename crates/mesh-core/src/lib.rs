pub mod adapters;
pub mod http_transport;
pub mod inbox;
pub mod mcp;
pub mod pause_gate;
pub mod project;
pub mod router;

pub use adapters::{
    is_opencode_heartbeat_supported, is_opencode_version_supported,
    parse_language_server_from_wrapper, parse_semver_triple, resolve_language_server_binary,
    AntigravityAdapter, AntigravityAdapterConfig, AntigravityConversationSummary,
    AntigravityHostFlavor, AntigravityLocalExecutor, AntigravitySidecarConfig, CodexAdapter,
    CodexAdapterConfig, CodexAppServerClient, CodexQueueItem, CodexQueueSubmitOutcome, DshCallNote,
    DshCallerResolution, MailboxPluginAdapter, MailboxPluginAdapterConfig, PluginPresenceHeartbeat,
    PluginPresenceRegistry, PluginSessionInfo, SidecarCommand, SidecarCommandResult,
    SidecarRegistration, SidecarRegistry, SIDECAR_TTL_MS,
};
pub use http_transport::{
    PeerEndpoint, PeerHttpClient, PeerHttpServer, PeerServerOptions, TransportError,
};
pub use inbox::{
    now_epoch_ms, validate_local_inbox_root, ActiveLockFile, ClaimFile, DispatchingFile,
    InboxEngine, InboxError, InboxHealth, InboxMessageFile, RecoveryOutcome, ResultFile,
};
pub use mcp::{
    extract_caller_context, handle_stateless_jsonrpc, jsonrpc_error, jsonrpc_tool_ok,
    static_tool_definitions, McpError,
};
pub use pause_gate::{
    GateError, GateSnapshot, PauseGate, PauseReport, PermitGrant, PermitPhase, RuntimeStateFile,
    ShutdownReport,
};
pub use router::{
    AdapterDeliveryResult, AdapterStartResult, ClientAdapter, FullStartupRecovery, IpcRole,
    MeshRouter, RecentMessageSummary, ReplyParams, RouterError, SendParams, SimulatedAdapter,
    SimulatedStartBehavior, StartSessionParams,
};

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::sync::Arc;
    use std::time::Duration;

    use mesh_platform::{
        current_process_identity, resolve_local_dir_for_config, write_private_atomic,
        ProcessIdentity,
    };
    use mesh_protocol::{
        sign_request, Address, CallerContext, ClientKind, DeliveryMode, EvidenceKind, MeshConfig,
        MessageState, PeerConfig, ReasonCode, RequestSigFields, SessionState, WatchConfig,
        HDR_FROM_HOST, HDR_NONCE, HDR_SIGNATURE, HDR_TIMESTAMP_MS, HDR_TO_HOST, MAX_TEXT_BYTES,
    };
    use mesh_store::{InboundDeliverRequest, MeshStore, PauseState};
    use serde_json::json;
    use uuid::Uuid;

    fn make_config(
        host: &str,
        bind_ip: &str,
        peer_host: &str,
        peer_ip: &str,
        shared_key: &str,
    ) -> MeshConfig {
        let mut peers = BTreeMap::new();
        peers.insert(
            peer_host.into(),
            PeerConfig {
                ip: peer_ip.into(),
                port: 18765,
                node_id: None,
                shared_key_hex: shared_key.into(),
            },
        );
        MeshConfig {
            version: 1,
            host: host.into(),
            host_label: host.to_uppercase(),
            bind_tailscale_ip: bind_ip.into(),
            self_node_id: None,
            port: 18765,
            max_hops: 10,
            max_text_bytes: MAX_TEXT_BYTES,
            share_session_titles: false,
            allow_start_session: false,
            allow_codex_exec_resume: false,
            allowed_folders: BTreeMap::new(),
            allowed_models: BTreeMap::new(),
            project_aliases: BTreeMap::new(),
            peers,
            clients: BTreeMap::new(),
            watch: WatchConfig::default(),
        }
    }

    fn make_caller(host: &str, client: ClientKind, sess: &str) -> CallerContext {
        CallerContext {
            host: host.into(),
            client,
            session_id: sess.into(),
            turn_id: Some("turn-1".into()),
            invocation_id: None,
            host_instance_id: "inst-1".into(),
            evidence_source: EvidenceKind::Simulated,
            verified_at_ms: now_epoch_ms(),
        }
    }

    fn uuid_str() -> String {
        Uuid::new_v4().hyphenated().to_string()
    }

    /// Gate 5a: Pause completes <= 2000ms EVEN when SQLite writer is blocked for 5s,
    /// NEVER rolls back memory pause, and stays Fail-Closed for new permits!
    #[tokio::test]
    async fn gate5_pause_bounded_under_blocked_sqlite_and_never_rolls_back() {
        let td = tempfile::tempdir().unwrap();
        let store = MeshStore::open_in_memory().unwrap();
        let gate = PauseGate::new(
            PauseState {
                paused: false,
                pause_epoch: 0,
            },
            &td.path().join("data"),
            now_epoch_ms(),
        )
        .unwrap();

        // Block SQLite writer far longer than 500ms persist budget and 2000ms pause deadline.
        store.inject_next_op_delay(Duration::from_secs(4));

        let report = gate.pause(&store, now_epoch_ms()).await;
        assert!(report.paused);
        assert!(report.persistence_degraded);
        assert!(!report.persisted);
        assert!(
            report.elapsed_ms < 1900,
            "pause exceeded 2s deadline: {}ms",
            report.elapsed_ms
        );

        // Memory pause MUST still hold Fail-Closed!
        assert!(gate.snapshot().paused);
        assert!(matches!(
            gate.acquire_dispatch_permit("m1", None, None),
            Err(GateError::MeshPaused | GateError::RuntimeStateFileMismatch)
        ));
    }

    /// Gate 5b: Pause completes <= 2000ms EVEN when a plugin is hung in InHost or stuck in PreHost;
    /// Graceful shutdown completes <= 3000ms even with blocked DB + hung permit.
    #[tokio::test]
    async fn gate5_pause_and_shutdown_bounded_under_hung_host_and_disconnected_plugin() {
        let td = tempfile::tempdir().unwrap();
        let store = MeshStore::open_in_memory().unwrap();
        let gate = PauseGate::new(
            PauseState {
                paused: false,
                pause_epoch: 0,
            },
            &td.path().join("data"),
            now_epoch_ms(),
        )
        .unwrap();

        // One permit enters InHost (hung forever), another stays PreHost (hung forever),
        // another belongs to a plugin connection that drops.
        let p_inhost = gate
            .acquire_dispatch_permit("msg-inhost", Some("conn-1".into()), Some(0))
            .unwrap();
        gate.report_dispatch_entered(&p_inhost.permit_id);

        let p_disc = gate
            .acquire_dispatch_permit("msg-disc", Some("conn-drop".into()), Some(0))
            .unwrap();
        let _ = p_disc;
        gate.disconnect_connection_permits("conn-drop");

        let _p_prehost_stuck = gate
            .acquire_dispatch_permit("msg-prehost-stuck", Some("conn-2".into()), Some(0))
            .unwrap();

        let report = gate
            .pause_with_budgets(
                &store,
                now_epoch_ms(),
                Duration::from_millis(450),
                Duration::from_millis(150),
            )
            .await;
        assert!(report.elapsed_ms <= 650);
        assert!(report.committed_cannot_revoke.contains(&"msg-inhost".to_owned()));
        assert!(report.committed_cannot_revoke.contains(&"msg-disc".to_owned()));
        assert!(report
            .committed_cannot_revoke
            .contains(&"msg-prehost-stuck".to_owned()));

        // Now test bounded graceful shutdown even with a stalled DB.
        store.inject_next_op_delay(Duration::from_secs(3));
        let shut = gate
            .begin_shutdown_with_budgets(
                &store,
                Duration::from_millis(500),
                Duration::from_millis(200),
                Duration::from_millis(150),
            )
            .await;
        assert!(shut.elapsed_ms <= 700);
        assert!(gate.snapshot().shutting_down);
    }

    /// Gate 2 & 5c: Complete Phase A -> Phase B mailbox recovery suite:
    /// - Corrupt `.claim` + valid terminal `.result.json` MUST preserve terminal (NEVER downgrade to Uncertain!).
    /// - Alive holder `.active` MUST NEVER be auto-unlinked even past lease expiry (`PluginStalled`),
    ///   and manual `reset_session_inbox` cleanly unblocks it.
    /// - Dead holder B2a (has terminal), B2b (has `.dispatching` -> Uncertain), B2c (`.claim` only -> Refused).
    #[test]
    fn gate2_mailbox_two_phase_recovery_b0_b1_b2a_b2b_b2c_and_manual_reset() {
        let td = tempfile::tempdir().unwrap();
        let inbox = InboxEngine::new(td.path().join("inbox")).unwrap();
        let store = MeshStore::open_in_memory().unwrap();
        let now = now_epoch_ms();
        let from = Address::new("win", ClientKind::Codex, "w1").unwrap();
        let to = Address::new("mac", ClientKind::Claude, "s1").unwrap();

        let seed_inbound = |mid: &str| {
            store
                .begin_inbound_deliver(InboundDeliverRequest {
                    authenticated_from_host: "win".into(),
                    nonce: uuid_str(),
                    msg_id: mid.into(),
                    thread_chain_id: uuid_str(),
                    reply_to: None,
                    from: from.clone(),
                    to: to.clone(),
                    budget_grant: 2,
                    idempotency_key: None,
                    fingerprint: format!("fp-{mid}"),
                    memory_paused: false,
                    now_ms: now,
                    expires_at_ms: now + 600_000,
                })
                .unwrap();
            store.mark_inbound_dispatching("win", mid, now).unwrap();
        };

        // Case 1 (Phase A + B0): Corrupt `.claim` alongside valid terminal `.result.json` (`Queued`)
        // -> Phase A syncs `Queued` FIRST; B0 MUST NOT downgrade it to `Uncertain`!
        let m_corrupt_with_res = uuid_str();
        seed_inbound(&m_corrupt_with_res);
        let dir1 = inbox.session_dir(ClientKind::Claude, "s-b0").unwrap();
        write_private_atomic(&dir1.join(format!("{m_corrupt_with_res}.claim")), b"{corrupt").unwrap();
        let rf = ResultFile {
            from_host: "win".into(),
            msg_id: m_corrupt_with_res.clone(),
            permit_id: Some("p1".into()),
            claim_id: "c1".into(),
            state: MessageState::Queued,
            reason: None,
            turn_id: Some("t-ok".into()),
            finished_at_ms: now,
        };
        write_private_atomic(
            &dir1.join(format!("{m_corrupt_with_res}.result.json")),
            &serde_json::to_vec(&rf).unwrap(),
        )
        .unwrap();
        let out_b0 = inbox
            .recover_session_inbox(ClientKind::Claude, "s-b0", &store, true, now)
            .unwrap();
        assert_eq!(out_b0.phase_a_reconciled, 1);
        assert_eq!(out_b0.health, InboxHealth::Corrupt(ReasonCode::InboxCorrupt));
        assert!(out_b0.marked_uncertain.is_empty());
        let rec = store
            .get_receipt_for_peer(&m_corrupt_with_res, "win")
            .unwrap()
            .unwrap();
        assert_eq!(rec.state, MessageState::Queued);

        // Case 2 (B1): Alive holder with expired lease -> NEVER auto-unlinked (`PluginStalled`),
        // until manual `reset_session_inbox` is invoked!
        let m_alive = uuid_str();
        seed_inbound(&m_alive);
        let dir2 = inbox.session_dir(ClientKind::Claude, "s-b1").unwrap();
        let active_alive = ActiveLockFile {
            claim_id: "c-alive".into(),
            from_host: "win".into(),
            msg_id: m_alive.clone(),
            holder: current_process_identity(),
            lease_expires_at_ms: now - 5_000, // expired!
        };
        write_private_atomic(
            &dir2.join("s-b1.active"),
            &serde_json::to_vec(&active_alive).unwrap(),
        )
        .unwrap();
        let out_b1 = inbox
            .recover_session_inbox(ClientKind::Claude, "s-b1", &store, true, now)
            .unwrap();
        assert_eq!(out_b1.health, InboxHealth::Stalled(ReasonCode::PluginStalled));
        assert!(!out_b1.unblocked_dead_active);
        assert!(dir2.join("s-b1.active").exists());

        // Manual escape hatch unblocks B1 and records Uncertain audit!
        let reset_out = inbox
            .reset_session_inbox(ClientKind::Claude, "s-b1", &store, now)
            .unwrap();
        assert!(reset_out.unblocked_dead_active);
        assert!(!dir2.join("s-b1.active").exists());
        assert_eq!(
            store
                .get_receipt_for_peer(&m_alive, "win")
                .unwrap()
                .unwrap()
                .state,
            MessageState::Uncertain
        );

        // Case 3 (B2b): Dead holder + `.dispatching` present -> Uncertain + unblock.
        let dead_holder = ProcessIdentity {
            pid: 999_999,
            birth_ts_ns: 1,
        };
        let m_b2b = uuid_str();
        seed_inbound(&m_b2b);
        let dir3 = inbox.session_dir(ClientKind::Claude, "s-b2b").unwrap();
        write_private_atomic(
            &dir3.join("s-b2b.active"),
            &serde_json::to_vec(&ActiveLockFile {
                claim_id: "c-b2b".into(),
                from_host: "win".into(),
                msg_id: m_b2b.clone(),
                holder: dead_holder.clone(),
                lease_expires_at_ms: now + 30_000,
            })
            .unwrap(),
        )
        .unwrap();
        write_private_atomic(
            &dir3.join(format!("{m_b2b}.dispatching")),
            &serde_json::to_vec(&DispatchingFile {
                claim_id: "c-b2b".into(),
                from_host: "win".into(),
                msg_id: m_b2b.clone(),
                permit_id: "p-b2b".into(),
                started_at_ms: now,
            })
            .unwrap(),
        )
        .unwrap();
        let out_b2b = inbox
            .recover_session_inbox(ClientKind::Claude, "s-b2b", &store, false, now)
            .unwrap();
        assert!(out_b2b.unblocked_dead_active);
        assert!(!dir3.join("s-b2b.active").exists());
        assert_eq!(
            store.get_receipt_for_peer(&m_b2b, "win").unwrap().unwrap().state,
            MessageState::Uncertain
        );

        // Case 4 (B2c): Dead holder + `.claim` only (no `.dispatching`) -> Refused + unblock.
        let m_b2c = uuid_str();
        store
            .begin_inbound_deliver(InboundDeliverRequest {
                authenticated_from_host: "win".into(),
                nonce: uuid_str(),
                msg_id: m_b2c.clone(),
                thread_chain_id: uuid_str(),
                reply_to: None,
                from: from.clone(),
                to: to.clone(),
                budget_grant: 1,
                idempotency_key: None,
                fingerprint: "fp-b2c".into(),
                memory_paused: false,
                now_ms: now,
                expires_at_ms: now + 600_000,
            })
            .unwrap();
        let dir4 = inbox.session_dir(ClientKind::Claude, "s-b2c").unwrap();
        write_private_atomic(
            &dir4.join("s-b2c.active"),
            &serde_json::to_vec(&ActiveLockFile {
                claim_id: "c-b2c".into(),
                from_host: "win".into(),
                msg_id: m_b2c.clone(),
                holder: dead_holder,
                lease_expires_at_ms: now + 30_000,
            })
            .unwrap(),
        )
        .unwrap();
        write_private_atomic(
            &dir4.join(format!("{m_b2c}.claim")),
            &serde_json::to_vec(&ClaimFile {
                claim_id: "c-b2c".into(),
                from_host: "win".into(),
                msg_id: m_b2c.clone(),
                holder: current_process_identity(),
                untaken: false,
                created_at_ms: now,
            })
            .unwrap(),
        )
        .unwrap();
        let out_b2c = inbox
            .recover_session_inbox(ClientKind::Claude, "s-b2c", &store, false, now)
            .unwrap();
        assert!(out_b2c.unblocked_dead_active);
        assert!(!dir4.join("s-b2c.active").exists());
        assert_eq!(
            store.get_receipt_for_peer(&m_b2c, "win").unwrap().unwrap().state,
            MessageState::Refused
        );
    }

    /// Gates 2, 3, 4, 6: Cross-host HTTP end-to-end test covering:
    /// - Bidirectional HMAC request & response verification
    /// - Duplicate X-Mesh-* header -> 400
    /// - Tampered signature -> 401
    /// - Replayed nonce -> 401
    /// - Cross-host send + reply + stored_for_pickup + explicit ack_ids + unauthorized reply ACL -> 403
    /// - start_session policy gate + allowed_folders + allowed_models + bound/retired/frozen escrow
    #[tokio::test]
    async fn gate_cross_host_http_security_acl_pickup_and_start_session() {
        let td = tempfile::tempdir().unwrap();
        let key = "c".repeat(64);
        let cfg_mac = make_config("mac", "100.64.0.10", "win", "100.64.0.20", &key);
        let mut cfg_win = make_config("win", "100.64.0.20", "mac", "100.64.0.10", &key);

        // Configure allowed folder + model on win for start_session test (P0-06 cross-platform helper).
        let allowed_proj = td.path().join("proj-ok");
        std::fs::create_dir_all(&allowed_proj).unwrap();
        let allowed_proj_str = resolve_local_dir_for_config(&allowed_proj).unwrap();
        cfg_win.allow_start_session = true;
        cfg_win
            .allowed_folders
            .insert("proj1".into(), allowed_proj_str);
        cfg_win
            .allowed_models
            .insert(ClientKind::Codex, vec!["gpt-6.3".into()]);

        let store_mac = MeshStore::open_in_memory().unwrap();
        let store_win = MeshStore::open_in_memory().unwrap();
        let now = now_epoch_ms();

        let gate_mac = PauseGate::new(
            PauseState {
                paused: false,
                pause_epoch: 0,
            },
            &td.path().join("mac-data"),
            now,
        )
        .unwrap();
        let gate_win = PauseGate::new(
            PauseState {
                paused: false,
                pause_epoch: 0,
            },
            &td.path().join("win-data"),
            now,
        )
        .unwrap();

        let inbox_mac = InboxEngine::new(td.path().join("mac-inbox")).unwrap();
        let inbox_win = InboxEngine::new(td.path().join("win-inbox")).unwrap();

        let router_mac = Arc::new(
            MeshRouter::new(cfg_mac.clone(), store_mac, gate_mac, inbox_mac).unwrap(),
        );
        let router_win = Arc::new(
            MeshRouter::new(cfg_win.clone(), store_win, gate_win, inbox_win).unwrap(),
        );

        let sim_mac = Arc::new(SimulatedAdapter::new("mac", ClientKind::Codex));
        sim_mac.add_session("mac-s1", SessionState::Idle, Some("Secret Title".into()));
        let sim_win = Arc::new(SimulatedAdapter::new("win", ClientKind::Codex));
        sim_win.add_session("win-s1", SessionState::Idle, Some("Win Secret Title".into()));

        router_mac.register_adapter(sim_mac.clone());
        router_win.register_adapter(sim_win.clone());

        let mut opts_mac = PeerServerOptions::default();
        opts_mac
            .peer_ip_overrides
            .insert("win".into(), IpAddr::V4(Ipv4Addr::LOCALHOST));
        let mut opts_win = PeerServerOptions::default();
        opts_win
            .peer_ip_overrides
            .insert("mac".into(), IpAddr::V4(Ipv4Addr::LOCALHOST));

        let mut srv_mac = PeerHttpServer::start_bound_for_test(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            Arc::clone(&router_mac),
            opts_mac,
        )
        .await
        .unwrap();
        let mut srv_win = PeerHttpServer::start_bound_for_test(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            Arc::clone(&router_win),
            opts_win,
        )
        .await
        .unwrap();

        let mut client_mac = PeerHttpClient::from_config(&cfg_mac).unwrap();
        client_mac.override_peer_addr("win", srv_win.local_addr());
        router_mac.set_peer_client(client_mac);

        let mut client_win = PeerHttpClient::from_config(&cfg_win).unwrap();
        client_win.override_peer_addr("mac", srv_mac.local_addr());
        router_win.set_peer_client(client_win);

        // 1. Cross-host session listing hides titles by default (`share_session_titles: false`).
        let listed = router_mac.handle_list_sessions(Some("win"), None).await;
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].title, None);

        // 2. Cross-host send mac/codex/mac-s1 -> win/codex/win-s1 succeeds and frames prompt.
        let mac_caller = make_caller("mac", ClientKind::Codex, "mac-s1");
        let send_rec = router_mac
            .handle_send(
                SendParams {
                    caller: mac_caller.clone(),
                    to: Address::new("win", ClientKind::Codex, "win-s1").unwrap(),
                    text: "Please check build".into(),
                    delivery: DeliveryMode::Queue,
                    require_reply: true,
                    idempotency_key: Some("k-send-1".into()),
                    requested_grant: Some(4),
                    proven_human_turn: true,
                },
                now,
            )
            .await
            .unwrap();
        assert_eq!(send_rec.state, MessageState::Queued);
        assert_eq!(sim_win.delivered_prompts().len(), 1);
        assert!(sim_win.delivered_prompts()[0]
            .2
            .contains("<<<AGENT_MESH_DATA_"));

        // 3. Put mac-s1 into pickup-only mode, then win/codex/win-s1 replies -> `StoredForPickup`!
        sim_mac.set_force_pickup(true);
        let win_caller = make_caller("win", ClientKind::Codex, "win-s1");
        let reply_rec = router_win
            .handle_reply(
                ReplyParams {
                    caller: win_caller.clone(),
                    reply_to: send_rec.msg_id.clone(),
                    text: "Build is green".into(),
                    require_reply: false,
                    idempotency_key: Some("k-reply-1".into()),
                    requested_grant: Some(0),
                },
                now + 500,
            )
            .await
            .unwrap();
        assert_eq!(reply_rec.state, MessageState::StoredForPickup);

        // Mac caller fetches pickup reply twice (idempotent read before ack), then acks it!
        let (r1, ack0) = router_mac
            .handle_get_replies(&mac_caller, Some(&send_rec.msg_id), None, now + 1000)
            .unwrap();
        assert_eq!(ack0, 0);
        assert_eq!(r1.len(), 1);
        assert_eq!(r1[0].text, "Build is green");

        // Unauthorized mac-s2 sees ZERO replies owned by mac-s1!
        let other_mac = make_caller("mac", ClientKind::Codex, "mac-s2");
        let (r_other, _) = router_mac
            .handle_get_replies(&other_mac, None, None, now + 1100)
            .unwrap();
        assert!(r_other.is_empty());

        // Explicit ack consumes reply.
        let (r_after, acked) = router_mac
            .handle_get_replies(
                &mac_caller,
                None,
                Some(&[r1[0].reply_id.clone()]),
                now + 1200,
            )
            .unwrap();
        assert_eq!(acked, 1);
        assert!(r_after.is_empty());

        // 4. Raw HTTP negative security tests against srv_win:
        //    (a) Duplicate X-Mesh-Nonce header -> 400
        //    (b) Tampered signature -> 401
        //    (c) Valid GET /v1/health succeeds once, exact replay -> 401
        let raw_client = reqwest::Client::builder().no_proxy().build().unwrap();
        let url_health = format!("http://{}/v1/health", srv_win.local_addr());
        let dup_resp = raw_client
            .get(&url_health)
            .header(HDR_FROM_HOST, "mac")
            .header(HDR_TO_HOST, "win")
            .header(HDR_TIMESTAMP_MS, now.to_string())
            .header(HDR_NONCE, uuid_str())
            .header(HDR_NONCE, uuid_str())
            .header(HDR_SIGNATURE, "0".repeat(64))
            .send()
            .await
            .unwrap();
        assert_eq!(dup_resp.status().as_u16(), 400);

        let nonce_once = uuid_str();
        let key_bytes = mesh_protocol::decode_key_hex(&key).unwrap();
        let valid_sig = sign_request(
            &key_bytes,
            &RequestSigFields {
                method: "GET",
                raw_target: "/v1/health",
                from_host: "mac",
                to_host: "win",
                timestamp_ms: now,
                nonce: &nonce_once,
                raw_body: b"",
            },
        );
        // Tampered signature -> 401
        let bad_sig_resp = raw_client
            .get(&url_health)
            .header(HDR_FROM_HOST, "mac")
            .header(HDR_TO_HOST, "win")
            .header(HDR_TIMESTAMP_MS, now.to_string())
            .header(HDR_NONCE, &nonce_once)
            .header(HDR_SIGNATURE, "f".repeat(64))
            .send()
            .await
            .unwrap();
        assert_eq!(bad_sig_resp.status().as_u16(), 401);

        // First valid request -> 200
        let ok_resp = raw_client
            .get(&url_health)
            .header(HDR_FROM_HOST, "mac")
            .header(HDR_TO_HOST, "win")
            .header(HDR_TIMESTAMP_MS, now.to_string())
            .header(HDR_NONCE, &nonce_once)
            .header(HDR_SIGNATURE, &valid_sig)
            .send()
            .await
            .unwrap();
        assert_eq!(ok_resp.status().as_u16(), 200);

        // Exact replay of same nonce -> 401 REPLAY_DETECTED!
        let replay_resp = raw_client
            .get(&url_health)
            .header(HDR_FROM_HOST, "mac")
            .header(HDR_TO_HOST, "win")
            .header(HDR_TIMESTAMP_MS, now.to_string())
            .header(HDR_NONCE, &nonce_once)
            .header(HDR_SIGNATURE, &valid_sig)
            .send()
            .await
            .unwrap();
        assert_eq!(replay_resp.status().as_u16(), 401);

        // 5. Cross-host start_session:
        //    - Disallowed model rejected (never creates session)
        //    - Allowed folder + whitelisted model succeeds -> `Started` + `bound` budget!
        sim_win.set_start_behavior(SimulatedStartBehavior::Create("win-new-99".into()));
        let bad_model = router_mac
            .handle_start_session(
                StartSessionParams {
                    caller: mac_caller.clone(),
                    host: "win".into(),
                    client: ClientKind::Codex,
                    folder_id: "proj1".into(),
                    text: "start task".into(),
                    model: Some("unlisted-model".into()),
                    require_reply: false,
                    idempotency_key: None,
                    requested_grant: Some(1),
                    proven_human_turn: true,
                },
                now + 2000,
            )
            .await
            .unwrap();
        // Peer returned 403 -> client records Uncertain or Refused (not Started).
        assert_ne!(bad_model.state, MessageState::Started);

        let good_start = router_mac
            .handle_start_session(
                StartSessionParams {
                    caller: mac_caller,
                    host: "win".into(),
                    client: ClientKind::Codex,
                    folder_id: "proj1".into(),
                    text: "start verified task".into(),
                    model: Some("gpt-6.3".into()),
                    require_reply: false,
                    idempotency_key: Some("start-ok-1".into()),
                    requested_grant: Some(3),
                    proven_human_turn: true,
                },
                now + 2500,
            )
            .await
            .unwrap();
        assert_eq!(good_start.state, MessageState::Started);
        assert_eq!(
            good_start.bound_session_address,
            Some(Address::new("win", ClientKind::Codex, "win-new-99").unwrap())
        );
        assert_eq!(
            router_win
                .store()
                .get_pending_start_budget_state(&good_start.msg_id)
                .unwrap()
                .as_deref(),
            Some("bound")
        );

        // 6. Role-based IPC isolation check: `hook` cannot invoke `admin` pause!
        let forbidden = router_mac
            .dispatch_ipc_role(IpcRole::Hook, json!({ "action": "pause" }))
            .await;
        assert_eq!(forbidden["ok"], false);
        assert_eq!(forbidden["code"], "ROLE_FORBIDDEN");

        // `inbox_plugin` cannot spoof another client's watch event!
        let cross_client = router_mac
            .dispatch_ipc_role(
                IpcRole::InboxPlugin,
                json!({
                    "action": "report_presence_heartbeat",
                    "plugin_client": "claude",
                    "client": "codex"
                }),
            )
            .await;
        assert_eq!(cross_client["code"], "CROSS_CLIENT_FORBIDDEN");

        srv_mac.stop();
        srv_win.stop();
    }

    /// Gate 1: Caller extraction across all 5 clients (object & string Codex meta, Antigravity subagent rejection, zero-guessing).
    #[test]
    fn gate1_mcp_caller_extraction_zero_guessing_and_static_schema() {
        let env = BTreeMap::from([("CLAUDE_CODE_SESSION_ID".into(), "cl-123".into())]);
        let now = now_epoch_ms();

        // Static schema has exactly 6 tools and `mesh_send` has NO `reply_to`.
        let tools = static_tool_definitions();
        let arr = tools["tools"].as_array().unwrap();
        assert_eq!(arr.len(), 6);
        let mesh_send = arr.iter().find(|t| t["name"] == "mesh_send").unwrap();
        assert!(mesh_send["inputSchema"]["properties"].get("reply_to").is_none());

        // Codex object form (snake_case)
        let c1 = extract_caller_context(
            "mac",
            ClientKind::Codex,
            "inst",
            &json!({ "_meta": { "x-codex-turn-metadata": { "thread_id": "thr-1", "turn_id": "t-1" } } }),
            &env,
            now,
        )
        .unwrap();
        assert_eq!(c1.session_id, "thr-1");
        assert_eq!(c1.turn_id.as_deref(), Some("t-1"));

        // Codex JSON string form (camelCase)
        let c2 = extract_caller_context(
            "mac",
            ClientKind::Codex,
            "inst",
            &json!({ "_meta": { "x-codex-turn-metadata": "{\"threadId\":\"thr-2\",\"turnId\":\"t-2\"}" } }),
            &env,
            now,
        )
        .unwrap();
        assert_eq!(c2.session_id, "thr-2");
        assert_eq!(c2.turn_id.as_deref(), Some("t-2"));

        // Antigravity subagent rejected!
        let sub = extract_caller_context(
            "mac",
            ClientKind::Antigravity,
            "inst",
            &json!({ "_meta": { "antigravity.google/conversation_id": "c-sub", "parentConversationId": "c-parent" } }),
            &env,
            now,
        );
        assert!(sub.is_err());

        // Missing meta rejected (zero guessing)!
        assert!(extract_caller_context("mac", ClientKind::OpenCode, "inst", &json!({}), &env, now).is_err());
    }

    /// Gate 5d: After PauseGate::pause(), InboxEngine::claim_and_dispatch_next MUST refuse
    /// the queued message and NEVER invoke the host callback!
    #[tokio::test]
    async fn gate5_paused_inbox_refuses_dispatch_and_never_invokes_host() {
        let td = tempfile::tempdir().unwrap();
        let store = MeshStore::open_in_memory().unwrap();
        let now = now_epoch_ms();
        let gate = PauseGate::new(
            PauseState {
                paused: false,
                pause_epoch: 0,
            },
            &td.path().join("data"),
            now,
        )
        .unwrap();
        let inbox = InboxEngine::new(td.path().join("inbox")).unwrap();

        let msg_id = uuid_str();
        store
            .begin_inbound_deliver(InboundDeliverRequest {
                authenticated_from_host: "win".into(),
                nonce: uuid_str(),
                msg_id: msg_id.clone(),
                thread_chain_id: uuid_str(),
                reply_to: None,
                from: Address::new("win", ClientKind::Codex, "w1").unwrap(),
                to: Address::new("mac", ClientKind::Claude, "cl-1").unwrap(),
                budget_grant: 2,
                idempotency_key: None,
                fingerprint: "fp-pause-inbox".into(),
                memory_paused: false,
                now_ms: now,
                expires_at_ms: now + 600_000,
            })
            .unwrap();

        inbox
            .publish_message(&InboxMessageFile {
                from_host: "win".into(),
                msg_id: msg_id.clone(),
                client: ClientKind::Claude,
                session_id: "cl-1".into(),
                framed_prompt: "hello".into(),
                delivery: "queue".into(),
                created_at_ms: now,
                expires_at_ms: now + 600_000,
                pause_epoch: None,
            })
            .unwrap();

        // Pause globally!
        let pr = gate.pause(&store, now + 10).await;
        assert!(pr.paused);

        let mut host_invoked = false;
        let res = inbox
            .claim_and_dispatch_next(
                ClientKind::Claude,
                "cl-1",
                &store,
                &gate,
                None,
                None,
                now + 20,
                |_m, _pid| {
                    host_invoked = true;
                    (MessageState::Queued, None, None)
                },
            )
            .unwrap()
            .unwrap();
        assert!(!host_invoked, "host MUST NOT be invoked when paused!");
        assert_eq!(res.state, MessageState::Refused);
        assert_eq!(
            store.get_receipt_for_peer(&msg_id, "win").unwrap().unwrap().state,
            MessageState::Refused
        );
    }

    /// P0-01 regression: B0 corrupt-claim quarantine MUST NEVER allow an `uncertain` payload
    /// to be redispatched, and `B2a` / `B2d` dead-holder recovery cleanly unblock the queue (P2-04).
    #[tokio::test]
    async fn p0_01_and_p2_04_b0_never_redispatches_uncertain_and_b2a_b2d_unblock() {
        let td = tempfile::tempdir().unwrap();
        let store = MeshStore::open_in_memory().unwrap();
        let now = now_epoch_ms();
        let gate = PauseGate::new(
            PauseState {
                paused: false,
                pause_epoch: 0,
            },
            &td.path().join("data"),
            now,
        )
        .unwrap();
        let inbox = InboxEngine::new(td.path().join("inbox")).unwrap();
        let from = Address::new("win", ClientKind::Codex, "w1").unwrap();
        let to = Address::new("mac", ClientKind::Claude, "s-p0").unwrap();

        // Seed message + publish payload + write corrupt `.claim` aged past silence window.
        let m_corrupt = uuid_str();
        store
            .begin_inbound_deliver(InboundDeliverRequest {
                authenticated_from_host: "win".into(),
                nonce: uuid_str(),
                msg_id: m_corrupt.clone(),
                thread_chain_id: uuid_str(),
                reply_to: None,
                from: from.clone(),
                to: to.clone(),
                budget_grant: 2,
                idempotency_key: None,
                fingerprint: "fp-corrupt".into(),
                memory_paused: false,
                now_ms: now,
                expires_at_ms: now + 600_000,
            })
            .unwrap();
        inbox
            .publish_message(&InboxMessageFile {
                from_host: "win".into(),
                msg_id: m_corrupt.clone(),
                client: ClientKind::Claude,
                session_id: "s-p0".into(),
                framed_prompt: "never-redispatch".into(),
                delivery: "queue".into(),
                created_at_ms: now,
                expires_at_ms: now + 600_000,
                pause_epoch: None,
            })
            .unwrap();
        let dir = inbox.session_dir(ClientKind::Claude, "s-p0").unwrap();
        write_private_atomic(&dir.join(format!("{m_corrupt}.claim")), b"{broken").unwrap();

        // Recover after silence period with confirmed no live plugin -> quarantines corrupt lock,
        // marks `Uncertain`, AND scrubs payload!
        let out = inbox
            .recover_session_inbox(ClientKind::Claude, "s-p0", &store, false, now + 120_000)
            .unwrap();
        assert_eq!(out.quarantined_corrupt, 1);
        assert_eq!(out.marked_uncertain, vec![m_corrupt.clone()]);

        // Even if payload were maliciously rewritten back on disk, authoritative SQLite guard MUST
        // prevent `claim_and_dispatch_next` from EVER invoking the host!
        inbox
            .publish_message(&InboxMessageFile {
                from_host: "win".into(),
                msg_id: m_corrupt.clone(),
                client: ClientKind::Claude,
                session_id: "s-p0".into(),
                framed_prompt: "reappeared".into(),
                delivery: "queue".into(),
                created_at_ms: now,
                expires_at_ms: now + 600_000,
                pause_epoch: None,
            })
            .unwrap();
        let mut invoked = false;
        let dispatched = inbox
            .claim_and_dispatch_next(
                ClientKind::Claude,
                "s-p0",
                &store,
                &gate,
                None,
                None,
                now + 125_000,
                |_, _| {
                    invoked = true;
                    (MessageState::Queued, None, None)
                },
            )
            .unwrap();
        assert!(!invoked, "uncertain message MUST NEVER be redispatched!");
        assert!(dispatched.is_none());

        // P2-04: Dedicated B2a (dead holder + Phase A confirmed terminal) -> unblocks & deletes payload.
        let dead_holder = ProcessIdentity {
            pid: 999_998,
            birth_ts_ns: 1,
        };
        let m_b2a = uuid_str();
        store
            .begin_inbound_deliver(InboundDeliverRequest {
                authenticated_from_host: "win".into(),
                nonce: uuid_str(),
                msg_id: m_b2a.clone(),
                thread_chain_id: uuid_str(),
                reply_to: None,
                from: from.clone(),
                to: to.clone(),
                budget_grant: 1,
                idempotency_key: None,
                fingerprint: "fp-b2a".into(),
                memory_paused: false,
                now_ms: now,
                expires_at_ms: now + 600_000,
            })
            .unwrap();
        // Publish payload so we can explicitly assert B2a deletes payload (P2-04).
        inbox
            .publish_message(&InboxMessageFile {
                from_host: "win".into(),
                msg_id: m_b2a.clone(),
                client: ClientKind::Claude,
                session_id: "s-b2a".into(),
                framed_prompt: "b2a-payload".into(),
                delivery: "queue".into(),
                created_at_ms: now,
                expires_at_ms: now + 600_000,
                pause_epoch: None,
            })
            .unwrap();
        let dir_a = inbox.session_dir(ClientKind::Claude, "s-b2a").unwrap();
        write_private_atomic(
            &dir_a.join("s-b2a.active"),
            &serde_json::to_vec(&ActiveLockFile {
                claim_id: "c-b2a".into(),
                from_host: "win".into(),
                msg_id: m_b2a.clone(),
                holder: dead_holder.clone(),
                lease_expires_at_ms: now + 30_000,
            })
            .unwrap(),
        )
        .unwrap();
        write_private_atomic(
            &dir_a.join(format!("{m_b2a}.result.json")),
            &serde_json::to_vec(&ResultFile {
                from_host: "win".into(),
                msg_id: m_b2a.clone(),
                permit_id: Some("p-a".into()),
                claim_id: "c-b2a".into(),
                state: MessageState::Started,
                reason: None,
                turn_id: Some("t-a".into()),
                finished_at_ms: now,
            })
            .unwrap(),
        )
        .unwrap();
        let out_b2a = inbox
            .recover_session_inbox(ClientKind::Claude, "s-b2a", &store, false, now + 10)
            .unwrap();
        assert_eq!(out_b2a.phase_a_reconciled, 1);
        assert!(out_b2a.unblocked_dead_active);
        assert!(!dir_a.join("s-b2a.active").exists());
        assert!(
            !dir_a.join(format!("{m_b2a}.json")).exists(),
            "B2a must delete payload file after terminal confirmation"
        );
        assert_eq!(
            store.get_receipt_for_peer(&m_b2a, "win").unwrap().unwrap().state,
            MessageState::Started
        );

        // P2-04: Dedicated B2d (dead holder + orphan `.active` without `.claim`) -> unblocks cleanly.
        let dir_d = inbox.session_dir(ClientKind::Claude, "s-b2d").unwrap();
        write_private_atomic(
            &dir_d.join("s-b2d.active"),
            &serde_json::to_vec(&ActiveLockFile {
                claim_id: "c-b2d".into(),
                from_host: "win".into(),
                msg_id: uuid_str(),
                holder: dead_holder,
                lease_expires_at_ms: now + 30_000,
            })
            .unwrap(),
        )
        .unwrap();
        let out_b2d = inbox
            .recover_session_inbox(ClientKind::Claude, "s-b2d", &store, false, now + 10)
            .unwrap();
        assert!(out_b2d.unblocked_dead_active);
        assert_eq!(out_b2d.health, InboxHealth::Healthy);
        assert!(!dir_d.join("s-b2d.active").exists());
    }

    /// P0-02 regression: Concurrent `resume()` MUST NEVER overwrite a newer `pause()`!
    #[tokio::test]
    async fn p0_02_concurrent_resume_cannot_overwrite_newer_pause() {
        let td = tempfile::tempdir().unwrap();
        let store = MeshStore::open_in_memory().unwrap();
        let now = now_epoch_ms();
        let gate = PauseGate::new(
            PauseState {
                paused: false,
                pause_epoch: 0,
            },
            &td.path().join("data"),
            now,
        )
        .unwrap();

        // Pause once -> epoch 1.
        let p1 = gate.pause(&store, now).await;
        assert!(p1.paused);
        assert_eq!(p1.pause_epoch, 1);

        // Delay SQLite briefly so `resume()` (epoch 2) is in-flight when a newer `pause()` (epoch 3) fires!
        store.inject_next_op_delay(Duration::from_millis(120));
        let g_res = gate.clone();
        let st_res = store.clone();
        let resume_handle = tokio::spawn(async move { g_res.resume(&st_res, now + 10).await });

        tokio::time::sleep(Duration::from_millis(20)).await;
        let p2 = gate.pause(&store, now + 20).await;
        assert!(p2.paused);
        assert!(p2.pause_epoch > 2, "newer pause must outrank in-flight resume");

        let resume_out = resume_handle.await.unwrap();
        assert!(
            matches!(resume_out, Err(GateError::SupersededByNewerPause)),
            "in-flight resume must abort cleanly, got {resume_out:?}"
        );
        assert!(gate.snapshot().paused, "memory pause MUST stay true!");
        assert!(
            store.get_pause_state().unwrap().paused,
            "SQLite pause MUST stay true!"
        );
    }

    /// P1-03 + P1-06 + P2-01 regression:
    /// - Start-session same idempotency_key targeting a DIFFERENT client triggers IdempotencyConflict.
    /// - MeshRouter initializes default Watch authoritative sources so non-authoritative source is filtered.
    /// - `handle_get_replies_wait` wakes immediately when a pickup reply arrives!
    #[tokio::test]
    async fn p1_03_p1_06_p2_01_start_dest_conflict_watch_authority_and_long_poll_wakeup() {
        let td = tempfile::tempdir().unwrap();
        let key = "d".repeat(64);
        let mut cfg = make_config("mac", "100.64.0.10", "win", "100.64.0.20", &key);
        let proj = td.path().join("p");
        std::fs::create_dir_all(&proj).unwrap();
        cfg.allow_start_session = true;
        cfg.allowed_folders
            .insert("p1".into(), resolve_local_dir_for_config(&proj).unwrap());

        let store = MeshStore::open_in_memory().unwrap();
        let now = now_epoch_ms();
        let gate = PauseGate::new(
            PauseState {
                paused: false,
                pause_epoch: 0,
            },
            &td.path().join("data"),
            now,
        )
        .unwrap();
        let inbox = InboxEngine::new(td.path().join("inbox")).unwrap();
        let router = Arc::new(MeshRouter::new(cfg, store, gate, inbox).unwrap());
        let sim = Arc::new(SimulatedAdapter::new("mac", ClientKind::Codex));
        sim.add_session("s1", SessionState::Idle, None);
        router.register_adapter(sim.clone());

        let caller = make_caller("mac", ClientKind::Codex, "s1");

        // P1-03: Start with idempotency_key="same-start" targeting Codex, then retry targeting Claude -> conflict!
        let _r1 = router
            .handle_start_session(
                StartSessionParams {
                    caller: caller.clone(),
                    host: "mac".into(),
                    client: ClientKind::Codex,
                    folder_id: "p1".into(),
                    text: "launch".into(),
                    model: None,
                    require_reply: false,
                    idempotency_key: Some("same-start".into()),
                    requested_grant: Some(2),
                    proven_human_turn: true,
                },
                now,
            )
            .await
            .unwrap();
        let conflict = router
            .handle_start_session(
                StartSessionParams {
                    caller: caller.clone(),
                    host: "mac".into(),
                    client: ClientKind::Claude,
                    folder_id: "p1".into(),
                    text: "launch".into(),
                    model: None,
                    require_reply: false,
                    idempotency_key: Some("same-start".into()),
                    requested_grant: Some(2),
                    proven_human_turn: true,
                },
                now + 50,
            )
            .await
            .unwrap_err();
        assert!(matches!(
            conflict,
            RouterError::Store(mesh_store::StoreError::IdempotencyConflict)
        ));

        // P1-06: Default Codex authoritative source is PrimaryHook -> FallbackLogOrNotif is filtered!
        let resp = router
            .dispatch_ipc_role(
                IpcRole::Hook,
                json!({
                    "action": "report_hook_event",
                    "event": {
                        "host": "local",
                        "host_label": "Local",
                        "client": "codex",
                        "session_id": "s1",
                        "turn_id": "t1",
                        "interaction_id": "codex_log:1",
                        "kind": { "kind": "approval_required", "detail": "permission" },
                        "source": "fallback_log_or_notif",
                        "event_ts_ms": now
                    }
                }),
            )
            .await;
        assert_eq!(resp["outcome"], "FilteredNonAuthoritativeSource");

        // P2-01: Long-poll `handle_get_replies_wait` wakes up well before `wait_sec = 5` when reply arrives!
        let sim2 = Arc::new(SimulatedAdapter::new("mac", ClientKind::Claude));
        sim2.add_session("c1", SessionState::Idle, None);
        router.register_adapter(sim2);

        let sent = router
            .handle_send(
                SendParams {
                    caller: caller.clone(),
                    to: Address::new("mac", ClientKind::Claude, "c1").unwrap(),
                    text: "ping".into(),
                    delivery: DeliveryMode::Queue,
                    require_reply: true,
                    idempotency_key: None,
                    requested_grant: Some(2),
                    proven_human_turn: true,
                },
                now + 100,
            )
            .await
            .unwrap();
        sim.set_force_pickup(true);

        let r_wait = Arc::clone(&router);
        let c_wait = caller.clone();
        let parent_id = sent.msg_id.clone();
        let t0 = std::time::Instant::now();
        let waiter = tokio::spawn(async move {
            r_wait
                .handle_get_replies_wait(&c_wait, Some(&parent_id), None, 5, now + 150)
                .await
                .unwrap()
        });

        tokio::time::sleep(Duration::from_millis(60)).await;
        let claude_caller = make_caller("mac", ClientKind::Claude, "c1");
        let rep = router
            .handle_reply(
                ReplyParams {
                    caller: claude_caller,
                    reply_to: sent.msg_id.clone(),
                    text: "pong-fast".into(),
                    require_reply: false,
                    idempotency_key: None,
                    requested_grant: Some(0),
                },
                now + 200,
            )
            .await
            .unwrap();
        assert_eq!(rep.state, MessageState::StoredForPickup);

        let (replies, _) = waiter.await.unwrap();
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0].text, "pong-fast");
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "long poll should wake immediately on reply arrival, took {:?}",
            t0.elapsed()
        );

        // P0-05: Explicit `notif_seq=1` followed by omitted `__alloc_seq__` allocates `2` (never collides with `1`)!
        let n_explicit = router
            .dispatch_ipc_role(
                IpcRole::Hook,
                json!({
                    "action": "report_hook_event",
                    "event": {
                        "host": "local",
                        "host_label": "Local",
                        "client": "claude",
                        "session_id": "c1",
                        "turn_id": "t99",
                        "interaction_id": "claude_q:t99:1",
                        "kind": { "kind": "question_required" },
                        "source": "fallback_log_or_notif",
                        "event_ts_ms": now + 300
                    }
                }),
            )
            .await;
        let n_auto = router
            .dispatch_ipc_role(
                IpcRole::Hook,
                json!({
                    "action": "report_hook_event",
                    "event": {
                        "host": "local",
                        "host_label": "Local",
                        "client": "claude",
                        "session_id": "c1",
                        "turn_id": "t99",
                        "interaction_id": "claude_q:t99:__alloc_seq__",
                        "kind": { "kind": "question_required" },
                        "source": "fallback_log_or_notif",
                        "event_ts_ms": now + 300
                    }
                }),
            )
            .await;
        assert_eq!(n_explicit["interaction_id"], "claude_q:t99:1");
        assert_eq!(n_explicit["outcome"], "Enqueued");
        assert_eq!(n_auto["interaction_id"], "claude_q:t99:2");
        assert_eq!(n_auto["outcome"], "Enqueued");

        // Pruned 7-day-old `.result.json` (no DB row) MUST NOT fail Phase A startup recovery!
        let old_mid = uuid_str();
        let old_dir = router.inbox().session_dir(ClientKind::Claude, "s-pruned").unwrap();
        let old_rf_path = old_dir.join(format!("{old_mid}.result.json"));
        write_private_atomic(
            &old_rf_path,
            &serde_json::to_vec(&ResultFile {
                from_host: "win".into(),
                msg_id: old_mid,
                permit_id: None,
                claim_id: "c-old".into(),
                state: MessageState::Queued,
                reason: None,
                turn_id: None,
                finished_at_ms: now - 9 * 24 * 60 * 60 * 1000,
            })
            .unwrap(),
        )
        .unwrap();
        assert!(router.startup_recover(now + 400).is_ok());
        assert!(!old_rf_path.exists(), "pruned stale .result.json must be cleaned up");
    }

    /// R-02 regression: Even when SQLite pause persistence timed out (`persistence_degraded == true`,
    /// SQLite still has `paused = 0`), outbound cross-host send MUST be blocked Fail-Closed!
    #[tokio::test]
    async fn r02_degraded_pause_blocks_outbound_cross_host_send_fail_closed() {
        let td = tempfile::tempdir().unwrap();
        let cfg = make_config("mac", "100.64.0.10", "win", "100.64.0.20", &"e".repeat(64));
        let store = MeshStore::open_in_memory().unwrap();
        let now = now_epoch_ms();
        let gate = PauseGate::new(
            PauseState {
                paused: false,
                pause_epoch: 0,
            },
            &td.path().join("data"),
            now,
        )
        .unwrap();
        let inbox = InboxEngine::new(td.path().join("inbox")).unwrap();
        let router = MeshRouter::new(cfg, store.clone(), gate.clone(), inbox).unwrap();

        // Block SQLite so pause finishes degraded (SQLite still says paused=false!).
        store.inject_next_op_delay(Duration::from_millis(800));
        let pr = gate
            .pause_with_budgets(
                &store,
                now,
                Duration::from_millis(400),
                Duration::from_millis(120),
            )
            .await;
        assert!(pr.paused);
        assert!(pr.persistence_degraded);

        // Attempt outbound send -> MUST fail with MeshPaused (NOT proceed to network)!
        let caller = make_caller("mac", ClientKind::Codex, "mac-s1");
        let err = router
            .handle_send(
                SendParams {
                    caller,
                    to: Address::new("win", ClientKind::Codex, "win-s1").unwrap(),
                    text: "blocked during degraded pause".into(),
                    delivery: DeliveryMode::Queue,
                    require_reply: false,
                    idempotency_key: None,
                    requested_grant: Some(1),
                    proven_human_turn: true,
                },
                now + 50,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, RouterError::Store(mesh_store::StoreError::MeshPaused)));
    }

    /// Phase 1B end-to-end integration test:
    /// - Codex `thread/queue/add` timeout -> `Uncertain`, followed by `handle_status` triggering
    ///   read-only `thread/queue/list` reconciliation -> monotonically upgrades to `Queued` with ZERO re-submit!
    /// - Antigravity Sidecar IPC (`register_sidecar` -> `sidecar_poll_command` -> `sidecar_command_result`)
    ///   delivers a message cleanly and rejects cross-role Sidecar registration from `Hook`!
    /// - `IpcRole::Hook` `clear_hook_waits` clears active waits.
    #[tokio::test]
    async fn phase1b_router_codex_reconcile_sidecar_ipc_and_hook_clear_waits() {
        use crate::adapters::codex::CodexRpcTransport;
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct ReconcileTransport {
            add_calls: AtomicUsize,
            list_calls: AtomicUsize,
            last_cmsg: std::sync::Mutex<Option<String>>,
        }

        impl CodexRpcTransport for ReconcileTransport {
            fn call(
                &self,
                method: &str,
                params: serde_json::Value,
                _timeout: Duration,
            ) -> Result<serde_json::Value, String> {
                match method {
                    "thread/queue/add" => {
                        self.add_calls.fetch_add(1, Ordering::SeqCst);
                        *self.last_cmsg.lock().unwrap() = params["clientUserMessageId"]
                            .as_str()
                            .map(str::to_owned);
                        // Simulate RPC timeout after server actually queued the message!
                        Err("codex_rpc_timeout".into())
                    }
                    "thread/queue/list" => {
                        self.list_calls.fetch_add(1, Ordering::SeqCst);
                        let cmsg = self.last_cmsg.lock().unwrap().clone().unwrap_or_default();
                        Ok(json!({
                            "jsonrpc": "2.0",
                            "id": 2,
                            "result": {
                                "data": [
                                    { "id": "sub-list-77", "clientUserMessageId": cmsg }
                                ],
                                "nextCursor": null
                            }
                        }))
                    }
                    _ => Err("unexpected".into()),
                }
            }
        }

        let td = tempfile::tempdir().unwrap();
        let cfg = make_config("mac", "100.64.0.10", "win", "100.64.0.20", &"e".repeat(64));
        let store = MeshStore::open_in_memory().unwrap();
        let now = now_epoch_ms();
        let gate = PauseGate::new(
            PauseState {
                paused: false,
                pause_epoch: 0,
            },
            &td.path().join("data"),
            now,
        )
        .unwrap();
        let inbox = InboxEngine::new(td.path().join("inbox")).unwrap();
        let router = Arc::new(MeshRouter::new(cfg, store, gate, inbox).unwrap());

        let transport = Arc::new(ReconcileTransport {
            add_calls: AtomicUsize::new(0),
            list_calls: AtomicUsize::new(0),
            last_cmsg: std::sync::Mutex::new(None),
        });
        let codex = Arc::new(CodexAdapter::with_transport(
            CodexAdapterConfig {
                host: "mac".into(),
                codex_bin: None,
                state_db_path: None,
                allow_start_session: false,
                allow_codex_exec_resume: false,
                wake_desktop_on_queue: false,
                project_aliases: BTreeMap::new(),
            },
            transport.clone(),
            Arc::new(|_| {}),
        ));
        router.register_adapter(codex);

        // 1. Local send to Codex times out -> Uncertain; `handle_status` reconciles via `thread/queue/list`!
        let caller = make_caller("mac", ClientKind::Antigravity, "agy-1");
        let rec1 = router
            .handle_send(
                SendParams {
                    caller: caller.clone(),
                    to: Address::new("mac", ClientKind::Codex, "thr-9").unwrap(),
                    text: "reconcile me".into(),
                    delivery: DeliveryMode::Queue,
                    require_reply: false,
                    idempotency_key: None,
                    requested_grant: Some(1),
                    proven_human_turn: true,
                },
                now,
            )
            .await
            .unwrap();
        assert_eq!(rec1.state, MessageState::Uncertain);
        assert_eq!(transport.add_calls.load(Ordering::SeqCst), 1);

        let rec2 = router
            .handle_status(&caller, &rec1.msg_id, now + 500)
            .await
            .unwrap();
        assert_eq!(rec2.state, MessageState::Queued);
        assert_eq!(rec2.turn_id.as_deref(), Some("sub-list-77"));
        // Strict single-submit invariant: `thread/queue/add` STILL called only ONCE!
        assert_eq!(transport.add_calls.load(Ordering::SeqCst), 1);
        assert_eq!(transport.list_calls.load(Ordering::SeqCst), 1);

        // 2. Antigravity Sidecar IPC registration + downlink delivery roundtrip!
        let agy = Arc::new(AntigravityAdapter::new(
            AntigravityAdapterConfig {
                host: "mac".into(),
                allow_start_session: false,
                project_aliases: BTreeMap::new(),
                app_db_path: None,
                cli_db_path: None,
            },
            router.sidecars().clone(),
        ));
        router.register_adapter(agy);

        // Hook role MUST NOT be allowed to register a Sidecar!
        let denied = router
            .dispatch_ipc_role(
                IpcRole::Hook,
                json!({ "action": "register_sidecar", "host_instance_id": "evil" }),
            )
            .await;
        assert_eq!(denied["code"], "ROLE_FORBIDDEN");

        let reg_resp = router
            .dispatch_ipc_role(
                IpcRole::Sidecar,
                json!({
                    "action": "register_sidecar",
                    "host_instance_id": "agy-app-1",
                    "project_ids": ["/work/demo"],
                    "language_server_ready": true,
                    "conversations": [{
                        "conversation_id": "conv-live-1",
                        "project_id": "/work/demo",
                        "step_count": 2,
                        "update_time": "2026-12-25T08:00:00Z"
                    }]
                }),
            )
            .await;
        assert_eq!(reg_resp["ok"], true);

        let r_sidecar = Arc::clone(&router);
        let sidecar_worker = tokio::spawn(async move {
            let poll = r_sidecar
                .dispatch_ipc_role(
                    IpcRole::Sidecar,
                    json!({
                        "action": "sidecar_poll_command",
                        "host_instance_id": "agy-app-1",
                        "wait_ms": 2000
                    }),
                )
                .await;
            assert_eq!(poll["ok"], true);
            let cmd_id = poll["command"]["command_id"].as_str().unwrap().to_owned();
            let done = r_sidecar
                .dispatch_ipc_role(
                    IpcRole::Sidecar,
                    json!({
                        "action": "sidecar_command_result",
                        "host_instance_id": "agy-app-1",
                        "command_id": cmd_id,
                        "result": {
                            "kind": "delivered",
                            "state": "queued",
                            "turn_id": "agy-turn-1",
                            "reason": null
                        }
                    }),
                )
                .await;
            assert_eq!(done["ok"], true);
            assert_eq!(done["matched"], true);
        });

        let codex_caller = make_caller("mac", ClientKind::Codex, "thr-9");
        let agy_rec = router
            .handle_send(
                SendParams {
                    caller: codex_caller,
                    to: Address::new("mac", ClientKind::Antigravity, "conv-live-1").unwrap(),
                    text: "ping antigravity".into(),
                    delivery: DeliveryMode::Queue,
                    require_reply: false,
                    idempotency_key: None,
                    requested_grant: Some(1),
                    proven_human_turn: true,
                },
                now + 1000,
            )
            .await
            .unwrap();
        sidecar_worker.await.unwrap();
        assert_eq!(agy_rec.state, MessageState::Queued);
        assert_eq!(agy_rec.turn_id.as_deref(), Some("agy-turn-1"));

        // 3. Hook `report_hook_event` -> `clear_hook_waits` clears active approval wait!
        let _ = router
            .dispatch_ipc_role(
                IpcRole::Hook,
                json!({
                    "action": "report_hook_event",
                    "event": {
                        "host": "mac",
                        "host_label": "Mac",
                        "client": "codex",
                        "session_id": "thr-9",
                        "turn_id": "t-1",
                        "interaction_id": "codex_perm:tool-1",
                        "kind": { "kind": "approval_required", "detail": "permission" },
                        "source": "primary_hook",
                        "event_ts_ms": now + 1500
                    }
                }),
            )
            .await;
        assert_eq!(router.watch().lock().unwrap().active_wait_count(), 1);
        let cleared = router
            .dispatch_ipc_role(
                IpcRole::Hook,
                json!({
                    "action": "clear_hook_waits",
                    "client": "codex",
                    "session_id": "thr-9",
                    "interaction_id": "codex_perm:tool-1"
                }),
            )
            .await;
        assert_eq!(cleared["ok"], true);
        assert_eq!(router.watch().lock().unwrap().active_wait_count(), 0);

        // 4. P0-1 regression: two Codex PermissionRequest hooks in the same turn without `tool_use_id`
        // (e.g. deny then retry same tool) MUST allocate distinct monotonic IDs and NEVER merge!
        let r_perm1 = router
            .dispatch_ipc_role(
                IpcRole::Hook,
                json!({
                    "action": "report_hook_event",
                    "event": {
                        "host": "mac",
                        "host_label": "Mac",
                        "client": "codex",
                        "session_id": "thr-9",
                        "turn_id": "t-same",
                        "interaction_id": "codex_perm:t-same:__alloc_seq__",
                        "kind": { "kind": "approval_required", "detail": "permission" },
                        "source": "primary_hook",
                        "event_ts_ms": now + 2000
                    }
                }),
            )
            .await;
        let r_perm2 = router
            .dispatch_ipc_role(
                IpcRole::Hook,
                json!({
                    "action": "report_hook_event",
                    "event": {
                        "host": "mac",
                        "host_label": "Mac",
                        "client": "codex",
                        "session_id": "thr-9",
                        "turn_id": "t-same",
                        "interaction_id": "codex_perm:t-same:__alloc_seq__",
                        "kind": { "kind": "approval_required", "detail": "permission" },
                        "source": "primary_hook",
                        "event_ts_ms": now + 2500
                    }
                }),
            )
            .await;
        assert_eq!(r_perm1["interaction_id"], "codex_perm:t-same:1");
        assert_eq!(r_perm2["interaction_id"], "codex_perm:t-same:2");
        assert_eq!(r_perm1["outcome"], "Enqueued");
        assert_eq!(r_perm2["outcome"], "Enqueued");
        assert_eq!(router.watch().lock().unwrap().active_wait_count(), 2);
    }

    /// Phase 2 comprehensive end-to-end verification:
    /// - MailboxPluginAdapter delivery for Claude Code, dsh, and OpenCode >= 2.1 (plus < 2.1 VersionMismatch)
    /// - dsh F05 concurrent MCP caller ambiguity refusal (`CALLER_AMBIGUOUS`)
    /// - Claude F02 `/resume` superseded session refusal (`CALLER_AMBIGUOUS`)
    /// - Shadow-mode comparison log (`watch-shadow.jsonl`) zero-leakage output & turn-end seq counter pruning
    #[tokio::test]
    async fn phase2_mailbox_plugins_dsh_ambiguity_claude_resume_opencode_gate_and_shadow_log() {
        let td = tempfile::tempdir().unwrap();
        let data = td.path().join("mesh-p2");
        mesh_platform::ensure_private_dir(&data).unwrap();
        let mut cfg = make_config("mac", "100.64.0.10", "win", "100.64.0.20", &"e".repeat(64));
        cfg.watch.shadow_mode = true;
        let store = MeshStore::open(&data.join("state.sqlite")).unwrap();
        let gate = PauseGate::new(
            PauseState {
                paused: false,
                pause_epoch: 0,
            },
            &data,
            1_798_200_000_000,
        )
        .unwrap();
        let inbox = InboxEngine::new(data.join("inbox")).unwrap();
        let router = Arc::new(MeshRouter::new(cfg, store.clone(), gate, inbox.clone()).unwrap());
        let logs_dir = data.join("logs");
        router.set_logs_dir(logs_dir.clone());

        // Register all 3 Phase 2 MailboxPluginAdapters: Claude 2.1.347, dsh, OpenCode 1.19.6 (should reject <2.1!).
        let claude_ad = Arc::new(MailboxPluginAdapter::new(
            MailboxPluginAdapterConfig {
                host: "mac".into(),
                client: ClientKind::Claude,
                project_aliases: BTreeMap::new(),
                allow_start_session: false,
                detected_version: Some("2.1.347 (Claude Code)".into()),
                binary_found: true,
                hooks_installed: true,
            },
            router.plugin_presence().clone(),
            inbox.clone(),
            store.clone(),
        ));
        let dsh_ad = Arc::new(MailboxPluginAdapter::new(
            MailboxPluginAdapterConfig {
                host: "mac".into(),
                client: ClientKind::Dsh,
                project_aliases: BTreeMap::new(),
                allow_start_session: false,
                detected_version: Some("0.3.0-rc.2".into()),
                binary_found: true,
                hooks_installed: false,
            },
            router.plugin_presence().clone(),
            inbox.clone(),
            store.clone(),
        ));
        let oc_old_ad = Arc::new(MailboxPluginAdapter::new(
            MailboxPluginAdapterConfig {
                host: "mac".into(),
                client: ClientKind::OpenCode,
                project_aliases: BTreeMap::new(),
                allow_start_session: false,
                detected_version: Some("1.19.6".into()),
                binary_found: true,
                hooks_installed: false,
            },
            router.plugin_presence().clone(),
            inbox.clone(),
            store.clone(),
        ));
        router.register_adapter(claude_ad);
        router.register_adapter(dsh_ad);
        router.register_adapter(oc_old_ad);

        let now = now_epoch_ms();

        // 1. Report live heartbeats for Claude (with superseded old session!), dsh, and OpenCode
        // attempting to spoof `2.1.0` when daemon detected `1.19.6` (P0-1a regression!).
        let hb_claude = router
            .dispatch_ipc_role(
                IpcRole::InboxPlugin,
                json!({
                    "action": "report_presence_heartbeat",
                    "plugin_client": "claude",
                    "heartbeat": {
                        "client": "claude",
                        "host_instance_id": "claude-inst-1",
                        "client_version": "2.1.347",
                        "can_steer": false,
                        "watch_completion_supported": null,
                        "superseded_session_ids": ["claude-old-before-resume"],
                        "sessions": [{
                            "session_id": "claude-resumed-live",
                            "state": { "kind": "idle" },
                            "can_steer": false,
                            "can_receive": true,
                            "updated_at_ms": now
                        }]
                    }
                }),
            )
            .await;
        assert_eq!(hb_claude["ok"], true);

        // P0-1a regression: even if the OpenCode plugin reports `"2.1.0"` or `null`, a daemon-detected
        // `1.19.6` local binary MUST fail closed as `Unavailable(VersionMismatch)`!
        let hb_oc = router
            .dispatch_ipc_role(
                IpcRole::InboxPlugin,
                json!({
                    "action": "report_presence_heartbeat",
                    "plugin_client": "opencode",
                    "heartbeat": {
                        "client": "opencode",
                        "host_instance_id": "oc-spoof-210",
                        "client_version": "2.1.0",
                        "sessions": [{
                            "session_id": "oc-sess-1",
                            "state": { "kind": "idle" },
                            "can_receive": true,
                            "updated_at_ms": now
                        }]
                    }
                }),
            )
            .await;
        assert_eq!(hb_oc["ok"], true);

        // Verify OpenCode 1.19.6 sessions stay Unavailable(VersionMismatch) despite spoofed 2.1.0 heartbeat!
        let listed = router.local_sessions_async(None).await;
        let oc_rec = listed
            .iter()
            .find(|s| s.address.client == ClientKind::OpenCode)
            .unwrap();
        assert_eq!(
            oc_rec.capabilities.can_receive,
            mesh_protocol::CapabilityStatus::Unavailable(ReasonCode::VersionMismatch)
        );
        let claude_rec = listed
            .iter()
            .find(|s| s.address.client == ClientKind::Claude)
            .unwrap();
        assert_eq!(
            claude_rec.capabilities.can_receive,
            mesh_protocol::CapabilityStatus::Supported
        );
        // P0-1b: Honest `can_steer` is Unavailable(UnsupportedByClient) when plugin does not prove steer!
        assert_eq!(
            claude_rec.capabilities.can_steer,
            mesh_protocol::CapabilityStatus::Unavailable(ReasonCode::UnsupportedByClient)
        );

        // 2. Claude F02 `/resume`: stale `claude-old-before-resume` is rejected with CALLER_AMBIGUOUS!
        let stale_send = router
            .dispatch_ipc_role(
                IpcRole::Mcp,
                json!({
                    "action": "mesh_send",
                    "caller": {
                        "host": "mac",
                        "client": "claude",
                        "session_id": "claude-old-before-resume",
                        "host_instance_id": "claude-inst-1",
                        "evidence_source": "claude_env_and_plugin",
                        "verified_at_ms": now
                    },
                    "to": "mac/opencode/oc-sess-1",
                    "text": "should be rejected"
                }),
            )
            .await;
        assert_eq!(stale_send["ok"], false);
        assert_eq!(stale_send["code"], "CALLER_AMBIGUOUS");

        // 3. OpenCode < 2.1 delivery refused with `opencode_version_mismatch`!
        let oc_refused = router
            .dispatch_ipc_role(
                IpcRole::Mcp,
                json!({
                    "action": "mesh_send",
                    "caller": {
                        "host": "mac",
                        "client": "claude",
                        "session_id": "claude-resumed-live",
                        "host_instance_id": "claude-inst-1",
                        "evidence_source": "claude_env_and_plugin",
                        "verified_at_ms": now
                    },
                    "to": "mac/opencode/oc-sess-1",
                    "text": "should fail version gate"
                }),
            )
            .await;
        assert_eq!(oc_refused["ok"], true);
        assert_eq!(oc_refused["receipt"]["state"], "refused");
        assert_eq!(oc_refused["receipt"]["reason"], "opencode_version_mismatch");

        // 4. Full live MailboxPluginAdapter roundtrip + P1-1 cross-client / invalid-permit rejection!
        let r_bg = Arc::clone(&router);
        let inbox_bg = inbox.clone();
        let worker = tokio::spawn(async move {
            for _ in 0..40 {
                let pending = inbox_bg
                    .list_pending_messages(ClientKind::Claude, "claude-resumed-live")
                    .unwrap();
                if !pending.is_empty() {
                    let (claim_id, msg) = inbox_bg
                        .claim_next_for_external_plugin(
                            ClientKind::Claude,
                            "claude-resumed-live",
                            current_process_identity(),
                            now_epoch_ms(),
                        )
                        .unwrap()
                        .unwrap();

                    // P1-1 regression: a DIFFERENT client (`dsh`) trying to steal permit or fake `queued`
                    // with `permit_id = "none"` MUST be rejected!
                    let spoof_permit = r_bg
                        .dispatch_ipc_role(
                            IpcRole::InboxPlugin,
                            json!({
                                "action": "acquire_dispatch_permit",
                                "plugin_client": "dsh",
                                "session_id": "claude-resumed-live",
                                "from_host": msg.from_host,
                                "msg_id": msg.msg_id,
                            }),
                        )
                        .await;
                    assert_eq!(spoof_permit["ok"], false);
                    assert_eq!(spoof_permit["code"], "NOT_DISPATCHABLE");

                    let spoof_result = r_bg
                        .dispatch_ipc_role(
                            IpcRole::InboxPlugin,
                            json!({
                                "action": "report_dispatch_result",
                                "plugin_client": "claude",
                                "session_id": "claude-resumed-live",
                                "permit_id": "none",
                                "from_host": msg.from_host,
                                "msg_id": msg.msg_id,
                                "state": "queued",
                            }),
                        )
                        .await;
                    assert_eq!(spoof_result["ok"], false);
                    assert_eq!(spoof_result["code"], "INVALID_PERMIT");

                    let p_resp = r_bg
                        .dispatch_ipc_role(
                            IpcRole::InboxPlugin,
                            json!({
                                "action": "acquire_dispatch_permit",
                                "plugin_client": "claude",
                                "session_id": "claude-resumed-live",
                                "from_host": msg.from_host,
                                "msg_id": msg.msg_id,
                            }),
                        )
                        .await;
                    assert_eq!(p_resp["ok"], true);
                    let pid = p_resp["permit"]["permit_id"].as_str().unwrap().to_owned();
                    inbox_bg
                        .write_external_dispatching(
                            ClientKind::Claude,
                            "claude-resumed-live",
                            &claim_id,
                            &msg.from_host,
                            &msg.msg_id,
                            &pid,
                            now_epoch_ms(),
                        )
                        .unwrap();
                    let entered = r_bg
                        .dispatch_ipc_role(
                            IpcRole::InboxPlugin,
                            json!({
                                "action": "report_dispatch_entered",
                                "plugin_client": "claude",
                                "permit_id": pid,
                            }),
                        )
                        .await;
                    assert_eq!(entered["ok"], true);

                    let rf = ResultFile {
                        from_host: msg.from_host.clone(),
                        msg_id: msg.msg_id.clone(),
                        permit_id: Some(pid.clone()),
                        claim_id: claim_id.clone(),
                        state: MessageState::Queued,
                        reason: None,
                        turn_id: Some("claude-turn-99".into()),
                        finished_at_ms: now_epoch_ms(),
                    };
                    inbox_bg
                        .write_external_result_only(ClientKind::Claude, "claude-resumed-live", &rf)
                        .unwrap();
                    let fin = r_bg
                        .dispatch_ipc_role(
                            IpcRole::InboxPlugin,
                            json!({
                                "action": "report_dispatch_result",
                                "plugin_client": "claude",
                                "session_id": "claude-resumed-live",
                                "permit_id": pid,
                                "from_host": msg.from_host,
                                "msg_id": msg.msg_id,
                                "state": "queued",
                                "turn_id": "claude-turn-99",
                            }),
                        )
                        .await;
                    assert_eq!(fin["ok"], true);
                    assert!(inbox_bg
                        .cleanup_external_after_result(
                            ClientKind::Claude,
                            "claude-resumed-live",
                            &msg.msg_id,
                            &claim_id,
                        )
                        .unwrap());
                    return;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            panic!("worker never saw pending Claude inbox message");
        });

        let delivered = router
            .dispatch_ipc_role(
                IpcRole::Mcp,
                json!({
                    "action": "mesh_send",
                    "caller": {
                        "host": "mac",
                        "client": "dsh",
                        "session_id": "dsh-sender-1",
                        "host_instance_id": "dsh-inst-1",
                        "evidence_source": "dsh_call_note",
                        "verified_at_ms": now
                    },
                    "to": "mac/claude/claude-resumed-live",
                    "text": "Phase 2 live mailbox delivery test"
                }),
            )
            .await;
        worker.await.unwrap();
        assert_eq!(delivered["ok"], true);
        assert_eq!(delivered["receipt"]["state"], "queued");
        assert_eq!(delivered["receipt"]["turn_id"], "claude-turn-99");
        let original_msg_id = delivered["receipt"]["msg_id"].as_str().unwrap().to_owned();

        // Round 2 P2-a regression: a late no-permit `refused` report for an ALREADY `queued` message
        // MUST NOT overwrite `queued` with `refused`!
        let late_refuse = router
            .dispatch_ipc_role(
                IpcRole::InboxPlugin,
                json!({
                    "action": "report_dispatch_result",
                    "plugin_client": "claude",
                    "session_id": "claude-resumed-live",
                    "permit_id": "none",
                    "from_host": "mac",
                    "msg_id": original_msg_id,
                    "state": "refused",
                    "reason": "late_spoofed_refusal",
                }),
            )
            .await;
        assert_eq!(late_refuse["ok"], true);
        assert_eq!(
            store
                .get_inbound_receipt("mac", &original_msg_id)
                .unwrap()
                .unwrap()
                .state,
            MessageState::Queued
        );

        // 4b. P1-6 regression: Reply back to `mac/dsh/dsh-sender-1` when dsh plugin refuses
        // delivery MUST degrade to `stored_for_pickup` (NEVER lost as terminal `refused`!)
        // and be retrievable by `dsh-sender-1` via `mesh_get_replies`!
        let hb_dsh = router
            .dispatch_ipc_role(
                IpcRole::InboxPlugin,
                json!({
                    "action": "report_presence_heartbeat",
                    "plugin_client": "dsh",
                    "heartbeat": {
                        "client": "dsh",
                        "host_instance_id": "dsh-inst-1",
                        "sessions": [{
                            "session_id": "dsh-sender-1",
                            "state": { "kind": "idle" },
                            "can_receive": true,
                            "updated_at_ms": now_epoch_ms()
                        }]
                    }
                }),
            )
            .await;
        assert_eq!(hb_dsh["ok"], true);

        let r_refuse = Arc::clone(&router);
        let inbox_refuse = inbox.clone();
        let refuser = tokio::spawn(async move {
            for _ in 0..40 {
                let pending = inbox_refuse
                    .list_pending_messages(ClientKind::Dsh, "dsh-sender-1")
                    .unwrap();
                if !pending.is_empty() {
                    let (claim_id, msg) = inbox_refuse
                        .claim_next_for_external_plugin(
                            ClientKind::Dsh,
                            "dsh-sender-1",
                            current_process_identity(),
                            now_epoch_ms(),
                        )
                        .unwrap()
                        .unwrap();
                    let fin = r_refuse
                        .dispatch_ipc_role(
                            IpcRole::InboxPlugin,
                            json!({
                                "action": "report_dispatch_result",
                                "plugin_client": "dsh",
                                "session_id": "dsh-sender-1",
                                "permit_id": "none",
                                "from_host": msg.from_host,
                                "msg_id": msg.msg_id,
                                "state": "refused",
                                "reason": "dsh_prompt_refused",
                            }),
                        )
                        .await;
                    assert_eq!(fin["ok"], true);
                    let _ = inbox_refuse.cleanup_external_after_result(
                        ClientKind::Dsh,
                        "dsh-sender-1",
                        &msg.msg_id,
                        &claim_id,
                    );
                    return;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            panic!("refuser never saw pending dsh reply");
        });
        let reply_resp = router
            .dispatch_ipc_role(
                IpcRole::Mcp,
                json!({
                    "action": "mesh_reply",
                    "caller": {
                        "host": "mac",
                        "client": "claude",
                        "session_id": "claude-resumed-live",
                        "host_instance_id": "claude-inst-1",
                        "evidence_source": "claude_env_and_plugin",
                        "verified_at_ms": now_epoch_ms()
                    },
                    "reply_to": original_msg_id,
                    "text": "Reply degraded to pickup cleanly"
                }),
            )
            .await;
        refuser.await.unwrap();
        assert_eq!(reply_resp["ok"], true);
        assert_eq!(reply_resp["receipt"]["state"], "stored_for_pickup");

        let picked = router
            .dispatch_ipc_role(
                IpcRole::Mcp,
                json!({
                    "action": "mesh_get_replies",
                    "caller": {
                        "host": "mac",
                        "client": "dsh",
                        "session_id": "dsh-sender-1",
                        "host_instance_id": "dsh-inst-1",
                        "evidence_source": "dsh_call_note",
                        "verified_at_ms": now_epoch_ms()
                    },
                    "msg_id": original_msg_id
                }),
            )
            .await;
        assert_eq!(picked["ok"], true);
        assert_eq!(picked["replies"].as_array().unwrap().len(), 1);
        assert_eq!(
            picked["replies"][0]["text"],
            "Reply degraded to pickup cleanly"
        );

        // 5. dsh F05 (P0-2) strict canonical `args_hash` + `host_pid` + concurrent CALLER_AMBIGUOUS!
        let n1 = router
            .dispatch_ipc_role(
                IpcRole::InboxPlugin,
                json!({
                    "action": "report_call_note",
                    "plugin_client": "dsh",
                    "note": {
                        "host_instance_id": "dsh-1",
                        "host_pid": 7777,
                        "call_id": "c-1",
                        "agent_id": "dsh-sess-a",
                        "tool_name": "mcp__agent-mesh__mesh_send",
                        "args_hash": "deadbeef01",
                        "ts_ms": now_epoch_ms()
                    }
                }),
            )
            .await;
        let n2 = router
            .dispatch_ipc_role(
                IpcRole::InboxPlugin,
                json!({
                    "action": "report_call_note",
                    "plugin_client": "dsh",
                    "note": {
                        "host_instance_id": "dsh-1",
                        "host_pid": 7777,
                        "call_id": "c-2",
                        "agent_id": "dsh-sess-b",
                        "tool_name": "mcp__agent-mesh__mesh_send",
                        "args_hash": "deadbeef01",
                        "ts_ms": now_epoch_ms()
                    }
                }),
            )
            .await;
        assert_eq!(n1["ok"], true);
        assert_eq!(n2["ok"], true);
        // Missing args_hash or wrong host_pid -> CALLER_UNIDENTIFIED (zero guessing!).
        let no_hash = router
            .dispatch_ipc_role(
                IpcRole::Mcp,
                json!({ "action": "resolve_dsh_caller", "tool_name": "mesh_send", "caller_host_pid": 7777 }),
            )
            .await;
        assert_eq!(no_hash["ok"], false);
        assert_eq!(no_hash["code"], "CALLER_UNIDENTIFIED");
        // Matching args_hash + host_pid with two concurrent callers -> CALLER_AMBIGUOUS!
        let ambig = router
            .dispatch_ipc_role(
                IpcRole::Mcp,
                json!({
                    "action": "resolve_dsh_caller",
                    "tool_name": "mesh_send",
                    "args_hash": "deadbeef01",
                    "caller_host_pid": 7777
                }),
            )
            .await;
        assert_eq!(ambig["ok"], false);
        assert_eq!(ambig["code"], "CALLER_AMBIGUOUS");

        // 6. Shadow-mode comparison log (`watch-shadow.jsonl`) written cleanly with zero raw session ID leakage!
        let sh = router
            .dispatch_ipc_role(
                IpcRole::InboxPlugin,
                json!({
                    "action": "report_watch_event",
                    "plugin_client": "dsh",
                    "event": {
                        "host": "mac",
                        "host_label": "Mac",
                        "client": "dsh",
                        "session_id": "secret-session-name-do-not-log",
                        "turn_id": "t-dsh-1",
                        "interaction_id": "dsh_approval:call-7",
                        "kind": { "kind": "approval_required", "detail": "permission" },
                        "source": "native_read_only",
                        "event_ts_ms": now_epoch_ms()
                    }
                }),
            )
            .await;
        assert_eq!(sh["ok"], true);
        assert_eq!(sh["outcome"], "ShadowRecorded");
        let shadow_log = std::fs::read_to_string(logs_dir.join("watch-shadow.jsonl")).unwrap();
        assert!(shadow_log.contains("dsh_approval:call-7"));
        assert!(shadow_log.contains("session_hash12"));
        assert!(!shadow_log.contains("secret-session-name-do-not-log"));

        // 7. Sandboxed Claude Code 2.1+ file-channel end-to-end (`_presence` + `.dispatching`/`.result.json` + `_events`)!
        inbox.ensure_claude_file_channel_dirs().unwrap();
        let cl_file_sid = "claude-sandbox-live-1";
        write_private_atomic(
            &data
                .join("inbox")
                .join("claude")
                .join("_presence")
                .join(format!("{cl_file_sid}.json")),
            &serde_json::to_vec(&json!({
                "host_instance_id": "claude:sandbox1",
                "session_id": cl_file_sid,
                "ended": false,
                "client_version": "2.1.347",
                "state": { "kind": "idle" },
                "superseded_session_ids": [],
                "updated_at_ms": now_epoch_ms()
            }))
            .unwrap(),
        )
        .unwrap();
        let listed_fc = router.local_sessions_async(Some(ClientKind::Claude)).await;
        assert!(listed_fc
            .iter()
            .any(|s| s.address.session_id == cl_file_sid));

        let inbox_fc = inbox.clone();
        let fc_worker = tokio::spawn(async move {
            for _ in 0..40 {
                let pending = inbox_fc
                    .list_pending_messages(ClientKind::Claude, cl_file_sid)
                    .unwrap();
                if let Some(msg) = pending.into_iter().next() {
                    inbox_fc
                        .write_external_dispatching(
                            ClientKind::Claude,
                            cl_file_sid,
                            "fc-claim-1",
                            &msg.from_host,
                            &msg.msg_id,
                            "claude-file-channel",
                            now_epoch_ms(),
                        )
                        .unwrap();
                    let rf = ResultFile {
                        from_host: msg.from_host,
                        msg_id: msg.msg_id,
                        permit_id: Some("claude-file-channel".into()),
                        claim_id: "fc-claim-1".into(),
                        state: MessageState::Queued,
                        reason: None,
                        turn_id: Some("fc-turn-1".into()),
                        finished_at_ms: now_epoch_ms(),
                    };
                    inbox_fc
                        .write_external_result_only(ClientKind::Claude, cl_file_sid, &rf)
                        .unwrap();
                    return;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            panic!("file-channel worker never saw pending message");
        });
        let fc_send = router
            .dispatch_ipc_role(
                IpcRole::Mcp,
                json!({
                    "action": "mesh_send",
                    "caller": {
                        "host": "mac",
                        "client": "dsh",
                        "session_id": "dsh-fc-sender",
                        "host_instance_id": "dsh-inst-1",
                        "evidence_source": "dsh_call_note",
                        "verified_at_ms": now_epoch_ms()
                    },
                    "to": format!("mac/claude/{cl_file_sid}"),
                    "text": "Sandboxed Claude file channel test"
                }),
            )
            .await;
        fc_worker.await.unwrap();
        assert_eq!(fc_send["ok"], true);
        assert_eq!(fc_send["receipt"]["state"], "queued");
        assert_eq!(fc_send["receipt"]["turn_id"], "fc-turn-1");

        // Verify `_events` file ingestion writes sanitized shadow entry and deletes processed file.
        // Because `fc_send` just delivered to `cl_file_sid` with `turn_id = "fc-turn-1"`,
        // a `TaskDone` for `fc-turn-1` MUST be suppressed as `FilteredMeshDriven` (no Bark spam!),
        // whereas a separate human turn `fc-answer-turn-1` records `ShadowRecorded`!
        let mesh_ev_path = data
            .join("inbox")
            .join("claude")
            .join("_events")
            .join("evt-mesh-0.json");
        write_private_atomic(
            &mesh_ev_path,
            &serde_json::to_vec(&json!({
                "action": "report_watch_event",
                "session_id": cl_file_sid,
                "turn_id": "fc-turn-1",
                "kind": "task_done",
                "interactive_surface": true,
                "event_ts_ms": now_epoch_ms()
            }))
            .unwrap(),
        )
        .unwrap();
        let ev_path = data
            .join("inbox")
            .join("claude")
            .join("_events")
            .join("evt-1.json");
        write_private_atomic(
            &ev_path,
            &serde_json::to_vec(&json!({
                "action": "report_watch_event",
                "session_id": cl_file_sid,
                "turn_id": "fc-answer-turn-1",
                "kind": "task_done",
                "interactive_surface": true,
                "event_ts_ms": now_epoch_ms()
            }))
            .unwrap(),
        )
        .unwrap();
        router.sync_claude_file_channel(now_epoch_ms());
        assert!(!mesh_ev_path.exists());
        assert!(!ev_path.exists());
        let shadow_after_fc = std::fs::read_to_string(logs_dir.join("watch-shadow.jsonl")).unwrap();
        assert!(shadow_after_fc.contains("FilteredMeshDriven"));
        assert!(shadow_after_fc.contains("fc-answer-turn-1"));
        assert!(!shadow_after_fc.contains(cl_file_sid));

        // 8. PR #4 P1 Dekker mutual-exclusion regression + orphan `.dispatching` recovery tests!
        // 8a. Dekker race: plugin wrote `.dispatching` concurrently with daemon timeout withdrawal ->
        // `try_withdraw_file_channel_dekker` MUST return `false` (`Uncertain`, NEVER `NeedsPickup`)!
        let dekker_mid = uuid_str();
        inbox
            .publish_message(&InboxMessageFile {
                from_host: "mac".into(),
                msg_id: dekker_mid.clone(),
                client: ClientKind::Claude,
                session_id: cl_file_sid.into(),
                framed_prompt: "dekker-race".into(),
                delivery: "queue".into(),
                created_at_ms: now_epoch_ms(),
                expires_at_ms: now_epoch_ms() + 60_000,
                pause_epoch: Some(0),
            })
            .unwrap();
        inbox
            .write_external_dispatching(
                ClientKind::Claude,
                cl_file_sid,
                "dekker-claim",
                "mac",
                &dekker_mid,
                "claude-file-channel",
                now_epoch_ms(),
            )
            .unwrap();
        assert!(
            !inbox
                .try_withdraw_file_channel_dekker(
                    ClientKind::Claude,
                    cl_file_sid,
                    "mac",
                    &dekker_mid,
                    now_epoch_ms(),
                )
                .unwrap(),
            "Dekker withdrawal MUST return false (Uncertain) when .dispatching already exists!"
        );
        // Clean message with NO `.dispatching`: Dekker withdrawal succeeds (`true`)!
        let clean_mid = uuid_str();
        inbox
            .publish_message(&InboxMessageFile {
                from_host: "mac".into(),
                msg_id: clean_mid.clone(),
                client: ClientKind::Claude,
                session_id: cl_file_sid.into(),
                framed_prompt: "clean-withdraw".into(),
                delivery: "queue".into(),
                created_at_ms: now_epoch_ms(),
                expires_at_ms: now_epoch_ms() + 60_000,
                pause_epoch: Some(0),
            })
            .unwrap();
        assert!(inbox
            .try_withdraw_file_channel_dekker(
                ClientKind::Claude,
                cl_file_sid,
                "mac",
                &clean_mid,
                now_epoch_ms(),
            )
            .unwrap());

        // 8b. Orphan `.dispatching` recovery (negative when live plugin active, positive when offline)!
        let orphan_sess = "claude-orphan-rec";
        let orphan_mid = uuid_str();
        store
            .begin_inbound_deliver(InboundDeliverRequest {
                authenticated_from_host: "win".into(),
                nonce: uuid_str(),
                msg_id: orphan_mid.clone(),
                thread_chain_id: uuid_str(),
                reply_to: None,
                from: Address::new("win", ClientKind::Codex, "w-orph").unwrap(),
                to: Address::new("mac", ClientKind::Claude, orphan_sess).unwrap(),
                budget_grant: 1,
                idempotency_key: None,
                fingerprint: "fp-orphan-fc".into(),
                memory_paused: false,
                now_ms: now_epoch_ms(),
                expires_at_ms: now_epoch_ms() + 600_000,
            })
            .unwrap();
        inbox
            .publish_message(&InboxMessageFile {
                from_host: "win".into(),
                msg_id: orphan_mid.clone(),
                client: ClientKind::Claude,
                session_id: orphan_sess.into(),
                framed_prompt: "orphan-crash".into(),
                delivery: "queue".into(),
                created_at_ms: now_epoch_ms(),
                expires_at_ms: now_epoch_ms() + 600_000,
                pause_epoch: Some(0),
            })
            .unwrap();
        inbox
            .write_external_dispatching(
                ClientKind::Claude,
                orphan_sess,
                "orph-claim",
                "win",
                &orphan_mid,
                "claude-file-channel",
                now_epoch_ms(),
            )
            .unwrap();
        // Negative: while live plugin is active (`true`), orphan `.dispatching` MUST NOT be touched!
        let rec_live = inbox
            .recover_session_inbox(ClientKind::Claude, orphan_sess, &store, true, now_epoch_ms())
            .unwrap();
        assert!(rec_live.marked_uncertain.is_empty());
        assert_eq!(
            store
                .get_inbound_receipt("win", &orphan_mid)
                .unwrap()
                .unwrap()
                .state,
            MessageState::Received
        );
        // Positive: when no live plugin is active (`false`), orphan `.dispatching` recovers to `Uncertain`!
        let rec_dead = inbox
            .recover_session_inbox(ClientKind::Claude, orphan_sess, &store, false, now_epoch_ms())
            .unwrap();
        assert_eq!(rec_dead.marked_uncertain, vec![orphan_mid.clone()]);
        assert_eq!(
            store
                .get_inbound_receipt("win", &orphan_mid)
                .unwrap()
                .unwrap()
                .state,
            MessageState::Uncertain
        );
    }

    #[test]
    fn safe_folder_basename_alias_extracts_clean_name_without_leaking_paths() {
        use crate::adapters::safe_folder_basename_alias;
        assert_eq!(
            safe_folder_basename_alias("/Users/example/Workspace/AgentMesh"),
            Some("AgentMesh".into())
        );
        assert_eq!(
            safe_folder_basename_alias("file:///Users/example/Workspace/Demo%20Repo/"),
            Some("Demo Repo".into())
        );
        assert_eq!(
            safe_folder_basename_alias(r"D:\agent\Projects\SampleApp\"),
            Some("SampleApp".into())
        );
        assert_eq!(
            safe_folder_basename_alias(r"\\?\D:\Agent\Project\SampleApp"),
            Some("SampleApp".into())
        );
        assert_eq!(
            safe_folder_basename_alias(r"\\?\C:\"),
            None
        );
        assert_eq!(
            safe_folder_basename_alias("file:///D%3A/agent/SampleApp?x=1#frag"),
            Some("SampleApp".into())
        );
        assert_eq!(safe_folder_basename_alias(r"C:\"), None);
        assert_eq!(safe_folder_basename_alias("/"), None);
        assert_eq!(safe_folder_basename_alias("file:///"), None);
        assert_eq!(
            safe_folder_basename_alias("15df1802-cd98-4e4a-ac3c-e268f45e7b62"),
            None
        );
        assert_eq!(safe_folder_basename_alias("/Users"), None);
    }

    #[test]
    fn mcp_initialize_includes_instructions_and_tool_ok_omits_duplicate_structured_content() {
        let init = handle_stateless_jsonrpc(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {}
        }))
        .unwrap();
        let instructions = init["result"]["instructions"].as_str().unwrap_or("");
        assert!(instructions.contains("mesh_list_sessions"));
        assert!(instructions.contains("mesh_send"));

        let tools = static_tool_definitions();
        let list_tool = tools["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == "mesh_list_sessions")
            .unwrap();
        let props = list_tool["inputSchema"]["properties"].as_object().unwrap();
        for key in ["host", "client", "project_alias", "query", "active_only", "limit", "verbose"] {
            assert!(props.contains_key(key), "missing mesh_list_sessions param {key}");
        }

        let ok = jsonrpc_tool_ok(json!(7), &json!({"ok": true, "x": 1}));
        assert!(ok["result"].get("structuredContent").is_none());
        assert_eq!(ok["result"]["content"][0]["type"], "text");
    }

    #[tokio::test]
    async fn mcp_local_host_normalization_and_compact_list_sessions_work() {
        let td = tempfile::tempdir().unwrap();
        let cfg = make_config("win", "100.64.0.20", "mac", "100.64.0.10", &"ab".repeat(32));
        let store = MeshStore::open_in_memory().unwrap();
        let gate = PauseGate::new(
            PauseState {
                paused: false,
                pause_epoch: 0,
            },
            &td.path().join("data"),
            now_epoch_ms(),
        )
        .unwrap();
        let inbox = InboxEngine::new(td.path().join("inbox")).unwrap();
        let router = MeshRouter::new(cfg, store, gate, inbox).unwrap();

        let codex = Arc::new(SimulatedAdapter::new("win", ClientKind::Codex));
        let mut caps_direct = mesh_protocol::SessionCapabilities::all_unknown();
        caps_direct.can_send = mesh_protocol::CapabilityStatus::Supported;
        caps_direct.can_receive = mesh_protocol::CapabilityStatus::Supported;
        caps_direct.can_pickup = mesh_protocol::CapabilityStatus::Supported;
        codex.add_session_record(mesh_protocol::SessionRecord {
            address: Address::new("win", ClientKind::Codex, "codex-rev-1").unwrap(),
            state: SessionState::Running,
            project_alias: Some("SampleApp".into()),
            title: Some("外审 Wave-2 方案\n多行说明".into()),
            capabilities: caps_direct,
            updated_at_ms: 2_000,
        });

        let agy = Arc::new(SimulatedAdapter::new("win", ClientKind::Antigravity));
        let mut caps_offline = mesh_protocol::SessionCapabilities::all_unknown();
        caps_offline.can_send = mesh_protocol::CapabilityStatus::Supported;
        caps_offline.can_receive =
            mesh_protocol::CapabilityStatus::Unavailable(ReasonCode::SidecarOffline);
        caps_offline.can_pickup = mesh_protocol::CapabilityStatus::Supported;
        agy.add_session_record(mesh_protocol::SessionRecord {
            address: Address::new("win", ClientKind::Antigravity, "agy-idle-1").unwrap(),
            state: SessionState::Idle,
            project_alias: Some("OtherRepo".into()),
            title: Some("Old chat".into()),
            capabilities: caps_offline,
            updated_at_ms: 1_000,
        });

        router.register_adapter(codex);
        router.register_adapter(agy);

        // 1. mcp_host_info exposes authoritative daemon host
        let host_info = router
            .dispatch_ipc_role(IpcRole::Mcp, json!({"action": "mcp_host_info"}))
            .await;
        assert_eq!(host_info["ok"], true);
        assert_eq!(host_info["host"], "win");

        // 2. Compact mesh_list_sessions default + multi-token query + active_only + verbose
        let compact = router
            .dispatch_ipc_role(
                IpcRole::Mcp,
                json!({
                    "action": "mesh_list_sessions",
                    "query": "sampleapp 外审",
                    "limit": 5
                }),
            )
            .await;
        assert_eq!(compact["ok"], true);
        assert_eq!(compact["self_host"], "win");
        assert_eq!(compact["total"], 1);
        assert_eq!(compact["returned"], 1);
        assert_eq!(compact["truncated"], false);
        let first = &compact["sessions"][0];
        assert_eq!(first["to"], "win/codex/codex-rev-1");
        assert_eq!(first["project"], "SampleApp");
        assert_eq!(first["title"], "外审 Wave-2 方案 多行说明");
        assert_eq!(first["delivery"], "direct");
        assert!(first.get("note").is_none());
        assert!(first.get("capabilities").is_none());

        let all_compact = router
            .dispatch_ipc_role(
                IpcRole::Mcp,
                json!({"action": "mesh_list_sessions", "limit": 1}),
            )
            .await;
        assert_eq!(all_compact["total"], 2);
        assert_eq!(all_compact["returned"], 1);
        assert_eq!(all_compact["truncated"], true);
        assert_eq!(all_compact["sessions"][0]["to"], "win/codex/codex-rev-1");

        let idle_compact = router
            .dispatch_ipc_role(
                IpcRole::Mcp,
                json!({"action": "mesh_list_sessions", "project_alias": "other"}),
            )
            .await;
        assert_eq!(idle_compact["total"], 1);
        assert_eq!(idle_compact["sessions"][0]["delivery"], "pickup_only");
        assert_eq!(idle_compact["sessions"][0]["note"], "sidecar_offline");

        let verbose = router
            .dispatch_ipc_role(
                IpcRole::Mcp,
                json!({"action": "mesh_list_sessions", "verbose": true, "active_only": true}),
            )
            .await;
        assert_eq!(verbose["total"], 1);
        assert!(verbose["sessions"][0]["capabilities"].is_object());

        // 3. Local MCP caller with uninitialized host="local" normalizes to daemon host ("win")
        let local_caller = make_caller("local", ClientKind::Antigravity, "agy-idle-1");
        let send_ok = router
            .dispatch_ipc_role(
                IpcRole::Mcp,
                json!({
                    "action": "mesh_send",
                    "caller": local_caller,
                    "to": "win/codex/codex-rev-1",
                    "text": "hello from recovered bridge"
                }),
            )
            .await;
        assert_eq!(send_ok["ok"], true, "expected normalized send ok: {send_ok}");
        assert_eq!(send_ok["receipt"]["state"], "queued");

        // 4. Explicit mismatched remote host is STILL forbidden
        let forged_caller = make_caller("mac", ClientKind::Antigravity, "agy-idle-1");
        let send_forged = router
            .dispatch_ipc_role(
                IpcRole::Mcp,
                json!({
                    "action": "mesh_send",
                    "caller": forged_caller,
                    "to": "win/codex/codex-rev-1",
                    "text": "forged host"
                }),
            )
            .await;
        assert_eq!(send_forged["ok"], false);
        assert!(send_forged["error"]
            .as_str()
            .unwrap_or("")
            .contains("caller host mismatch"));
    }
}
