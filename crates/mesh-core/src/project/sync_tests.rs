//! The real project actor, signed HTTP server/client, WAL, local IPC, and
//! read-only projection use two distinct profiles. Only OS account storage,
//! Tailscale discovery, and the vendor child are replaced for loopback.
use super::*;
use crate::project::mirror::{Connection, Mirror, Query as MirrorQuery};
use crate::{
    now_epoch_ms, InboxEngine, PauseGate, PeerHttpClient, PeerHttpServer, PeerServerOptions,
};
use mesh_platform::{
    project_view::{create_profile, GRANT_FILE},
    tailscale::verify_tailscale_status_json,
};
use mesh_protocol::project_view::{history, Frame, Grant, Pull, SCOPE};
use mesh_store::{project_view::Stop, MeshStore, PauseState};

struct PairFixture {
    f: Fixture,
    reader: PathBuf,
    router: Arc<MeshRouter>,
    config: MeshConfig,
    receiver: MeshConfig,
    grant: Grant,
}
fn write(data: &Path, name: &str, value: Value) {
    write_private_atomic(&data.join(name), &serde_json::to_vec(&value).unwrap()).unwrap();
}
fn nodes(cfg: &MeshConfig) -> mesh_platform::tailscale::VerifiedTailscaleSnapshot {
    let fake = json!({"BackendState":"Running","Self":{"ID":"node-a","TailscaleIPs":["100.64.1.1"]},
        "Peer":{"a":{"ID":"node-b","TailscaleIPs":["100.64.1.2"],"Online":true}}});
    verify_tailscale_status_json(&fake.to_string(), cfg).unwrap()
}
impl PairFixture {
    fn new() -> (Self, Controller<Local>) {
        let mut f = Fixture::new();
        f.data = f.root.join("a");
        let reader = f.root.join("b");
        create_profile(&f.data).unwrap();
        create_profile(&reader).unwrap();
        let key = label(&id());
        let source = json!({"version":1,"host":"alpha","host_label":"A","bind_tailscale_ip":"100.64.1.1","port":17480,
            "self_node_id":"node-a","allow_start_session":true,"allowed_folders":{"p":f.root.join("repo")},
            "peers":{"beta":{"ip":"100.64.1.2","port":17481,"node_id":"node-b","shared_key_hex":key}}});
        let sink = json!({"version":1,"host":"beta","host_label":"B","bind_tailscale_ip":"100.64.1.2","port":17481,
            "self_node_id":"node-b","peers":{"alpha":{"ip":"100.64.1.1","port":17480,"node_id":"node-a","shared_key_hex":key}}});
        write(&f.data, "config.json", source);
        write(&reader, "config.json", sink);
        let config = load_verified_config(&f.data.join("config.json")).unwrap();
        let receiver = load_verified_config(&reader.join("config.json")).unwrap();
        let db = MeshStore::open_in_memory().unwrap();
        let gate = PauseGate::new(
            PauseState {
                paused: false,
                pause_epoch: 0,
            },
            &f.data,
            now_epoch_ms(),
        )
        .unwrap();
        let router = Arc::new(
            MeshRouter::new(
                config.clone(),
                db,
                gate,
                InboxEngine::new(f.data.join("inbox")).unwrap(),
            )
            .unwrap(),
        );
        let mut c = f.controller();
        c.policy.router = Some(router.clone());
        let project = c.state().unwrap().version.project.clone();
        let grant = Grant {
            version: 1,
            scope: SCOPE.into(),
            history: history(c.journal.device(), &project),
            project,
            source: "alpha".into(),
            reader: "beta".into(),
            epoch: 1,
        };
        (
            Self {
                f,
                reader,
                router,
                config,
                receiver,
                grant,
            },
            c,
        )
    }
    fn enable(&self) {
        let permission = json!({"grant":self.grant,"source_node":"node-a","reader_node":"node-b"});
        for dir in [&self.f.data, &self.reader] {
            write(dir, GRANT_FILE, permission.clone());
        }
    }
    async fn connect(&self) -> (PeerHttpServer, PeerHttpClient) {
        let addr = "127.0.0.1:0".parse().unwrap();
        let mut opts = PeerServerOptions::default();
        opts.peer_ip_overrides
            .insert("beta".into(), "127.0.0.1".parse().unwrap());
        let server = PeerHttpServer::start_bound_for_test(addr, self.router.clone(), opts)
            .await
            .unwrap();
        let mut client = PeerHttpClient::from_config(&self.receiver).unwrap();
        client.override_peer_addr("alpha", server.local_addr());
        (server, client)
    }
    fn first(&self) -> Pull {
        Pull {
            grant: self.grant.clone(),
            saved: None,
            resume: None,
        }
    }
    async fn status(&self) -> Value {
        self.f.ipc(lookup(Read::Status {})).await["result"].clone()
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn real_authorized_read_only_route_native_controls_gap_reconnect_and_durable_revocation() {
    let (mut pair, mut c) = PairFixture::new();
    let (q, stop) = queues();
    let port = q.port.clone();
    let mut ui = port.subscribe();
    let mut ipc = endpoint(&pair.f.data, port.clone()).unwrap();
    let worker = tokio::spawn(async move { c.run(q, basic_launch()).await });
    let start = wait_for(&mut ui, "准备专属").await;
    let (_server, client) = pair.connect().await;
    let status = pair.status().await;
    assert_eq!(status["history"], pair.grant.history);
    assert_eq!(status["sharing"]["state"], "off");
    assert!(matches!(
        client.pull_view(&pair.first()).await.unwrap().frame,
        Frame::Closed {}
    ));
    pair.enable();
    let mut reader = Mirror::open(&pair.reader, false).unwrap();
    assert!(reader.report(MirrorQuery::Status {}).unwrap().is_none());
    assert_eq!(reader.pull(&client, 0).await, Ok(Connection::Unavailable)); // no verified node pins yet
    pair.router.set_project_nodes(nodes(&pair.config));
    assert_eq!(reader.pull(&client, 0).await, Ok(Connection::Confirmed));
    let first = reader.report(MirrorQuery::Status {}).unwrap().unwrap();
    assert!(first.read_only && !first.takeover && first.primary.is_none());
    assert_eq!(first.saved.seq, 1);
    assert!(reader.panel().rows.iter().all(|r| r.token.is_none()));
    assert!(start.rows.iter().any(|r| r.token.is_some()));
    let mut unpaired = pair.first();
    unpaired.grant.project = id();
    assert!(matches!(
        client.pull_view(&unpaired).await.unwrap().frame,
        Frame::Closed {}
    ));
    let mut wrong = pair.first();
    wrong.grant.history = label("other");
    assert!(matches!(
        client.pull_view(&wrong).await.unwrap().frame,
        Frame::Closed {}
    ));
    let panel = wait_for(&mut ui, "待同步 0").await;
    port.click(&token(&panel, "准备专属"));
    let candidate = wait_for(&mut ui, "指定 Codex").await;
    port.click(&token(&candidate, "指定 Codex"));
    let designated = wait_for(&mut ui, "人工登记").await;
    port.click(&token(&designated, "人工登记"));
    let submit = wait_for(&mut ui, "标为已读").await;
    assert_eq!(pair.status().await["sharing"]["outstanding"], 2);
    assert_eq!(reader.pull(&client, 0).await, Ok(Connection::Confirmed));
    let page = reader.report(MirrorQuery::Status {}).unwrap().unwrap();
    assert!(page.primary.is_some() && page.live_at_check == Some(true));
    assert_eq!((page.pending, page.unread), (1, 1));
    let raw = json!(page).to_string();
    for denied in [
        "operation",
        "revision",
        "submitted_at",
        "instance",
        "directory",
        "repo",
        "action",
        "term",
        "permission_key",
        pair.status().await["last"]["operation"].as_str().unwrap(),
    ] {
        assert!(!raw.contains(denied));
    }
    assert_eq!(pair.status().await["sharing"]["outstanding"], 0);
    drop(reader);
    let mut reader = Mirror::open(&pair.reader, true).unwrap();
    let cached = reader.report(MirrorQuery::Status {}).unwrap().unwrap();
    assert_eq!(cached.connection, Connection::Cached);
    assert!(cached.live_at_check.is_none() && cached.last_confirmed_ms.is_some());
    drop(reader);
    let mut reader = Mirror::open(&pair.reader, false).unwrap();
    // A read-only acknowledgement must not consume the outstanding click.
    assert!(submit.rows.iter().any(|r| r.text.contains("标为已读")));
    let ready = wait_for(&mut ui, "待同步 0").await;
    assert_eq!(token(&ready, "标为已读"), token(&submit, "标为已读"));
    port.click(&token(&submit, "标为已读"));
    let seen = wait_for(&mut ui, "已读，仍待复核").await;
    port.click(&token(&seen, "暂停此项目"));
    let paused = wait_for(&mut ui, "项目已暂停").await;
    port.click(&token(&paused, "撤销 Codex"));
    wait_for(&mut ui, "已撤销").await;
    assert_eq!(pair.status().await["sharing"]["outstanding"], 3);
    let now = now_epoch_ms();
    pair.router
        .pause_gate()
        .pause(pair.router.store(), now)
        .await;
    assert_eq!(reader.pull(&client, 0).await, Ok(Connection::Unavailable));
    pair.router
        .pause_gate()
        .resume(pair.router.store(), now_epoch_ms())
        .await
        .unwrap();
    assert_eq!(reader.pull(&client, 0).await, Ok(Connection::Confirmed));
    let latest = reader.report(MirrorQuery::Status {}).unwrap().unwrap();
    assert!(latest.primary.is_none() && latest.paused);
    assert_eq!((latest.pending, latest.unread, latest.saved.seq), (1, 0, 6));
    let old = MirrorQuery::Pending {
        token: page.saved.digest,
        offset: 0,
    };
    assert!(reader.report(old).is_err());
    let page_query = MirrorQuery::Pending {
        token: latest.saved.digest,
        offset: 0,
    };
    assert!(reader.report(page_query.clone()).unwrap().is_some());
    std::fs::remove_file(pair.f.data.join(GRANT_FILE)).unwrap();
    assert!(reader.pull(&client, 0).await.is_err());
    assert_eq!(reader.stopped(), Some(Stop::Revoked));
    assert!(reader.report(page_query.clone()).is_err());
    drop(reader);
    pair.enable();
    let mut reader = Mirror::open(&pair.reader, false).unwrap();
    assert!(reader.report(page_query.clone()).is_err());
    assert!(matches!(
        client.pull_view(&pair.first()).await.unwrap().frame,
        Frame::Closed {}
    ));
    drop(reader);
    pair.grant.epoch += 1;
    pair.enable();
    let mut reader = Mirror::open(&pair.reader, false).unwrap();
    assert_eq!(reader.pull(&client, 0).await, Ok(Connection::Confirmed));
    assert!(reader.report(page_query).is_err());
    let fresh = reader.report(MirrorQuery::Status {}).unwrap().unwrap();
    assert_eq!(fresh.saved.seq, 1);
    assert!(fresh.paused && fresh.items[0].seen);
    assert!(!pair.reader.join("state.sqlite").exists());
    stop.send_replace(true);
    worker.await.unwrap().unwrap();
    ipc.stop();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn page_tokens_expire_on_local_permission_loss_and_cannot_promote_a_profile() {
    let (pair, mut c) = PairFixture::new();
    let mut append = |change| {
        let expected = c.state().unwrap().version.clone();
        c.journal
            .commit(
                Record {
                    operation: id(),
                    expected,
                    change,
                },
                || true,
            )
            .unwrap();
    };
    append(Change::Designate {
        owner: Fake::new().owner(),
    });
    for i in 1..=18 {
        append(Change::Submit {
            commit: format!("{i:040x}"),
        });
    }
    pair.enable();
    pair.router.set_project_nodes(nodes(&pair.config));
    let (q, stop) = queues();
    let mut ui = q.port.subscribe();
    let worker = tokio::spawn(async move { c.run(q, basic_launch()).await });
    wait_for(&mut ui, "待同步 1").await;
    let (_server, client) = pair.connect().await;
    let mut reader = Mirror::open(&pair.reader, false).unwrap();
    assert_eq!(reader.pull(&client, 0).await, Ok(Connection::Confirmed));
    let page1 = reader.report(MirrorQuery::Status {}).unwrap().unwrap();
    assert_eq!((page1.pending, page1.items.len()), (18, 8));
    let next = |offset| MirrorQuery::Pending {
        token: page1.saved.digest.clone(),
        offset,
    };
    let page2 = reader.report(next(8)).unwrap().unwrap();
    assert_eq!(page2.items[0].commit, format!("{:040x}", 9));
    assert!(reader.report(next(usize::MAX)).is_err());
    assert!(reader.report(next(9)).is_err());
    assert!(reader.report(next(24)).is_err());
    assert!(Mirror::open(&pair.reader, false).is_err());
    std::fs::remove_file(pair.reader.join(GRANT_FILE)).unwrap();
    assert!(reader.report(next(16)).is_err());
    assert!(reader
        .panel()
        .rows
        .iter()
        .all(|r| r.token.is_none() && !r.text.contains("待复核")));
    drop(reader);
    assert!(!sharing::writer_profile(&pair.reader));
    pair.enable();
    let mut reopened = Mirror::open(&pair.reader, true).unwrap();
    assert!(reopened.report(MirrorQuery::Status {}).is_err());
    assert!(reopened.report(next(16)).is_err());
    drop(reopened);
    assert!(Mirror::open(&pair.f.data, false).is_err());
    stop.send_replace(true);
    worker.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reload_or_revocation_between_queue_and_publication_invalidates_the_answer() {
    let (pair, mut c) = PairFixture::new();
    pair.enable();
    pair.router.set_project_nodes(nodes(&pair.config));
    assert!(c.refresh_share().unwrap());
    let auth = sharing::endpoint(&pair.config, "beta").unwrap();
    let (reply, permit) = c.answer(pair.first(), &auth, c.last_gate, false);
    assert!(matches!(reply.frame, Frame::Snapshot { .. }));
    let release = permit.unwrap();
    assert!(release.allowed());
    let mut other = pair.config.clone();
    other.peers.get_mut("beta").unwrap().node_id = Some("changed".into());
    assert!(!pair.router.verified_project_pair(&other, "beta"));
    pair.router.reload_config(other).unwrap();
    assert!(!release.allowed());
    pair.router.reload_config(pair.config.clone()).unwrap();
    assert!(!release.allowed());
    let (_, permit) = c.answer(pair.first(), &auth, c.last_gate, false);
    let release = permit.unwrap();
    assert!(release.allowed());
    pair.router
        .pause_gate()
        .pause(pair.router.store(), now_epoch_ms())
        .await;
    assert!(!release.allowed());
    pair.router
        .pause_gate()
        .resume(pair.router.store(), now_epoch_ms())
        .await
        .unwrap();
    assert!(!release.allowed());
    let gate = c.policy.gate().unwrap();
    let (_, permit) = c.answer(pair.first(), &auth, gate, false);
    let release = permit.unwrap();
    assert!(release.allowed());
    std::fs::remove_file(pair.f.data.join(GRANT_FILE)).unwrap();
    assert!(!release.allowed());
    assert!(c.refresh_share().unwrap());
    pair.enable();
    c.refresh_share().unwrap();
    assert!(!release.allowed());
    assert!(matches!(
        c.answer(pair.first(), &auth, gate, false).0.frame,
        Frame::Closed {}
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn paused_or_unreachable_peer_shows_only_an_aged_cache() {
    let (pair, mut c) = PairFixture::new();
    pair.enable();
    pair.router.set_project_nodes(nodes(&pair.config));
    let (q, stop) = queues();
    let mut ui = q.port.subscribe();
    let worker = tokio::spawn(async move { c.run(q, basic_launch()).await });
    wait_for(&mut ui, "待同步 1").await;
    let (_server, mut client) = pair.connect().await;
    let mut reader = Mirror::open(&pair.reader, false).unwrap();
    assert_eq!(reader.pull(&client, 0).await, Ok(Connection::Confirmed));
    let before = reader.report(MirrorQuery::Status {}).unwrap().unwrap();
    write(
        &pair.reader,
        "runtime-state.json",
        json!({"paused":true,"pause_epoch":1,"updated_at_ms":now_epoch_ms()}),
    );
    assert_eq!(reader.pull(&client, 0).await, Ok(Connection::Paused));
    write(
        &pair.reader,
        "runtime-state.json",
        json!({"paused":false,"pause_epoch":2,"updated_at_ms":now_epoch_ms()}),
    );
    let unused = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    client.override_peer_addr("alpha", unused.local_addr().unwrap());
    drop(unused);
    assert_eq!(reader.pull(&client, 2).await, Ok(Connection::Offline));
    let cached = reader.report(MirrorQuery::Status {}).unwrap().unwrap();
    assert_eq!(cached.saved, before.saved);
    assert_eq!(cached.last_confirmed_ms, before.last_confirmed_ms);
    assert!(cached.live_at_check.is_none());
    assert!(cached
        .panel()
        .rows
        .iter()
        .any(|r| r.text.contains("可能有新变化")));
    stop.send_replace(true);
    worker.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn confirmed_history_divergence_blocks_new_work_but_retains_protective_controls() {
    let (mut pair, mut c) = PairFixture::new();
    pair.enable();
    pair.router.set_project_nodes(nodes(&pair.config));
    let (q, stop) = queues();
    let mut ui = q.port.subscribe();
    let worker = tokio::spawn(async move { c.run(q, basic_launch()).await });
    wait_for(&mut ui, "待同步 1").await;
    let (_server, client) = pair.connect().await;
    let mut reader = Mirror::open(&pair.reader, false).unwrap();
    assert_eq!(reader.pull(&client, 0).await, Ok(Connection::Confirmed));
    let page = reader.report(MirrorQuery::Status {}).unwrap().unwrap();
    let mut conflict = pair.first();
    conflict.saved = Some(mesh_protocol::project_view::Cursor {
        digest: label("different"),
        ..page.saved
    });
    assert!(matches!(
        client.pull_view(&conflict).await.unwrap().frame,
        Frame::Conflict {}
    ));
    let frozen = wait_for(&mut ui, "历史待核实").await;
    assert!(!frozen.rows.iter().any(|r| r.text.contains("准备专属")));
    assert!(frozen.rows.iter().any(|r| r.text.contains("暂停此项目")));
    assert!(reader.pull(&client, 0).await.is_err());
    assert_eq!(reader.stopped(), Some(Stop::Conflict));
    stop.send_replace(true);
    worker.await.unwrap().unwrap();
    drop(reader);
    let mut standalone = pair.f.controller();
    standalone.refresh_share().unwrap();
    assert!(standalone.sharing.frozen());
    std::fs::remove_file(pair.f.data.join(GRANT_FILE)).unwrap();
    standalone.policy.router = Some(pair.router.clone());
    standalone.refresh_share().unwrap();
    assert!(standalone.sharing.frozen());
    pair.grant.epoch += 1;
    pair.enable();
    standalone.refresh_share().unwrap();
    assert!(!standalone.sharing.frozen());
    assert_eq!(standalone.sharing.status()["confirmed"], 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn supervisor_invalidates_queued_replies_permanently_on_stop_conflict_and_shutdown() {
    let (mut pair, mut c) = PairFixture::new();
    pair.enable();
    pair.router.set_project_nodes(nodes(&pair.config));
    let auth = sharing::endpoint(&pair.config, "beta").unwrap();
    let (q, stop) = queues();
    let port = q.port.clone();
    let mut ui = port.subscribe();
    let worker = tokio::spawn(async move { c.run(q, basic_launch()).await });
    wait_for(&mut ui, "待同步 1").await;
    let (_, old) = port.pull(pair.first(), auth.clone()).await.unwrap();
    let old = old.unwrap();
    assert!(old.allowed());
    std::fs::remove_file(pair.f.data.join(GRANT_FILE)).unwrap();
    wait_for(&mut ui, "只读同步已关闭").await;
    // Do not call allowed() in the gap. The actor alone must retire it.
    pair.enable();
    let (closed, _) = port.pull(pair.first(), auth.clone()).await.unwrap();
    assert!(matches!(closed.frame, Frame::Closed {}));
    assert!(port.may_publish() && !old.allowed());
    pair.grant.epoch += 1;
    pair.enable();
    let (first, current) = port.pull(pair.first(), auth.clone()).await.unwrap();
    let current = current.unwrap();
    assert!(!old.allowed() && current.allowed());
    let Frame::Snapshot { segment } = first.frame else {
        panic!()
    };
    let mut wrong = pair.first();
    wrong.saved = Some(mesh_protocol::project_view::Cursor {
        digest: label("other"),
        ..segment.manifest.at
    });
    let (conflict, _) = port.pull(wrong, auth.clone()).await.unwrap();
    assert!(matches!(conflict.frame, Frame::Conflict {}));
    assert!(!current.allowed());
    let frozen = wait_for(&mut ui, "历史待核实").await;
    assert!(!frozen.rows.iter().any(|r| r.text.contains("准备专属")));
    pair.grant.epoch += 1;
    pair.enable();
    wait_for(&mut ui, "待同步 1").await;
    let (_, fresh) = port.pull(pair.first(), auth).await.unwrap();
    let fresh = fresh.unwrap();
    assert!(fresh.allowed() && !current.allowed() && !old.allowed());
    stop.send_replace(true);
    worker.await.unwrap().unwrap();
    assert!(!port.may_publish() && !fresh.allowed());
}

#[test]
fn initial_header_recovers_only_the_matching_role_and_cannot_replace_a_committed_head() {
    use mesh_platform::project_view::ViewHome;
    let (pair, c) = PairFixture::new();
    drop(c);
    pair.enable();
    let data = &pair.f.data;
    let h = ViewHome::open(data, true).unwrap();
    assert!(h.load().unwrap().is_none());
    drop(h);
    assert!(Policy::load("p", data, None).is_some());
    std::fs::remove_file(data.join(GRANT_FILE)).unwrap();
    let mut standalone = pair.f.controller();
    standalone.refresh_share().unwrap();
    assert!(!standalone.sharing.frozen());
    drop(standalone);
    let h = ViewHome::open_reader(&pair.reader, true).unwrap();
    drop(h);
    std::fs::remove_file(pair.reader.join(GRANT_FILE)).unwrap();
    assert!(!sharing::writer_profile(&pair.reader));
    pair.enable();
    let mut recovered = pair.f.controller();
    recovered.policy.router = Some(pair.router.clone());
    recovered.refresh_share().unwrap();
    assert_eq!(recovered.sharing.status()["state"], "sharing");
    drop(recovered);
    std::fs::remove_file(data.join("project-view-v1/view.head")).unwrap();
    assert!(Policy::load("p", data, None).is_none());
    assert!(ViewHome::open(data, true).is_err());
}

#[test]
fn changing_local_project_does_not_revoke_or_disclose_another_projects_grant() {
    let (mut pair, c) = PairFixture::new();
    drop(c);
    let b = pair.f.root.join("other");
    ensure_private_dir(&b).unwrap();
    pair.config
        .allowed_folders
        .insert("b".into(), b.to_str().unwrap().into());
    write(&pair.f.data, "config.json", json!(pair.config));
    pair.router.reload_config(pair.config.clone()).unwrap();
    pair.router.set_project_nodes(nodes(&pair.config));
    let auth = sharing::endpoint(&pair.config, "beta").unwrap();
    let open = |folder: &str| {
        let policy = Policy::load(folder, &pair.f.data, Some(pair.router.clone())).unwrap();
        let journal =
            Journal::open(&pair.f.root.join("journal"), Local(pair.f.root.join("pin"))).unwrap();
        let mut c = Controller::new(
            journal,
            policy,
            Settings {
                folder: folder.into(),
                review_commit: None,
            },
        )
        .unwrap();
        c.refresh_share().unwrap();
        c
    };
    drop(open("b"));
    pair.enable();
    let mut a = open("p");
    let (first, permit) = a.answer(pair.first(), &auth, a.last_gate, false);
    let Frame::Snapshot { segment } = first.frame else {
        panic!()
    };
    let mut saved = pair.first();
    saved.saved = Some(segment.manifest.at);
    assert!(matches!(
        a.answer(saved.clone(), &auth, a.last_gate, false).0.frame,
        Frame::Current { .. }
    ));
    a.refresh_share().unwrap();
    assert_eq!(a.sharing.status()["confirmed"], 1);
    drop(a);
    assert!(!permit.unwrap().allowed());
    let mut b = open("b");
    assert_eq!(b.sharing.status()["state"], "off");
    assert!(matches!(
        b.answer(saved.clone(), &auth, b.last_gate, false).0.frame,
        Frame::Busy {}
    ));
    drop(b);
    let mut a = open("p");
    assert_eq!(a.sharing.status()["confirmed"], 1);
    assert!(matches!(
        a.answer(saved, &auth, a.last_gate, false).0.frame,
        Frame::Current { .. }
    ));
    drop(a);
    let mut b = open("b");
    std::fs::remove_file(pair.f.data.join(GRANT_FILE)).unwrap();
    b.refresh_share().unwrap();
    drop(b);
    pair.enable();
    let a = open("p");
    assert_eq!(a.sharing.status()["state"], "closed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn slow_node_probe_or_network_does_not_block_cached_pages_revocation_or_exit() {
    use crate::project::mirror::{Display, Lookup};
    let (pair, mut c) = PairFixture::new();
    let mut seed = |change| {
        let expected = c.state().unwrap().version.clone();
        c.journal
            .commit(
                Record {
                    operation: id(),
                    expected,
                    change,
                },
                || true,
            )
            .unwrap();
    };
    seed(Change::Designate {
        owner: Fake::new().owner(),
    });
    for i in 1..=12 {
        seed(Change::Submit {
            commit: format!("{i:040x}"),
        });
    }
    pair.enable();
    pair.router.set_project_nodes(nodes(&pair.config));
    let (q, stop) = queues();
    let mut ui = q.port.subscribe();
    let worker = tokio::spawn(async move { c.run(q, basic_launch()).await });
    wait_for(&mut ui, "待同步 1").await;
    let (_server, mut client) = pair.connect().await;
    let mut reader = Mirror::open(&pair.reader, false).unwrap();
    assert_eq!(reader.pull(&client, 0).await, Ok(Connection::Confirmed));
    let token = reader
        .report(MirrorQuery::Status {})
        .unwrap()
        .unwrap()
        .saved
        .digest;
    let page = MirrorQuery::Pending { token, offset: 8 };
    let (tx, mut rx) = mpsc::channel::<Lookup>(16);
    let mut redraw = |_: Panel| {};
    let mut display = Some(Display::new(&mut rx, &mut redraw));
    let ask = |query| {
        let (reply, receive) = oneshot::channel();
        assert!(tx.try_send((query, reply)).is_ok());
        async move {
            tokio::time::timeout(Duration::from_millis(1500), receive)
                .await
                .unwrap()
                .unwrap()
        }
    };
    // Exercise the same scheduler as the node discovery future. The network
    // task cannot possibly finish before this query.
    tokio::select! {
        _=reader.during(std::future::pending::<()>(),&mut display)=>panic!(),
        result=ask(page.clone())=>assert_eq!(result.unwrap().items.len(),4),
    }
    let stalled = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    client.override_peer_addr("alpha", stalled.local_addr().unwrap());
    let check = async {
        let (_stream, _) = tokio::time::timeout(Duration::from_secs(2), stalled.accept())
            .await
            .unwrap()
            .unwrap();
        let r = ask(MirrorQuery::Status {}).await.unwrap();
        assert_eq!(r.pending, 12);
        assert_eq!(r.connection, Connection::CatchingUp);
        assert!(r.live_at_check.is_none());
        assert_eq!(ask(page.clone()).await.unwrap().offset, 8);
        std::fs::remove_file(pair.reader.join(GRANT_FILE)).unwrap();
        assert!(ask(page).await.is_none());
        assert!(ask(MirrorQuery::Status {}).await.is_none());
    };
    tokio::select! {biased;
        _=check=>{},
        _=reader.transfer(&client,0,&mut display)=>panic!("stalled request returned before cancellation"),
    }
    assert_eq!(reader.stopped(), Some(Stop::Revoked));
    drop(reader);
    pair.enable();
    let mut cached = Mirror::open(&pair.reader, true).unwrap();
    assert!(cached.report(MirrorQuery::Status {}).is_err());
    stop.send_replace(true);
    worker.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn signed_view_http_limit_counts_the_entire_body_and_excludes_write_fields() {
    use mesh_protocol::{
        project_view::{MAX_FRAME, ROUTE},
        sign_request, RequestSigFields, HDR_FROM_HOST, HDR_NONCE, HDR_SIGNATURE, HDR_TIMESTAMP_MS,
        HDR_TO_HOST,
    };
    let (pair, mut c) = PairFixture::new();
    pair.enable();
    pair.router.set_project_nodes(nodes(&pair.config));
    let (q, stop) = queues();
    let mut ui = q.port.subscribe();
    let worker = tokio::spawn(async move { c.run(q, basic_launch()).await });
    wait_for(&mut ui, "待同步 1").await;
    let (server, client) = pair.connect().await;
    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let key = pair.receiver.peer_key("alpha").unwrap();
    for (size, write_field, expected) in [
        (MAX_FRAME - 1, false, 200),
        (MAX_FRAME, false, 200),
        (MAX_FRAME + 1, false, 413),
        (MAX_FRAME, true, 400),
    ] {
        let mut pull = json!(pair.first());
        if write_field {
            pull["seen"] = json!(true);
        }
        let mut body = serde_json::to_vec(&pull).unwrap();
        body.resize(size, b' ');
        let nonce = id();
        let timestamp_ms = now_epoch_ms();
        let sig = sign_request(
            &key,
            &RequestSigFields {
                method: "POST",
                raw_target: ROUTE,
                from_host: "beta",
                to_host: "alpha",
                timestamp_ms,
                nonce: &nonce,
                raw_body: &body,
            },
        );
        let response = http
            .post(format!("http://{}{ROUTE}", server.local_addr()))
            .header(HDR_FROM_HOST, "beta")
            .header(HDR_TO_HOST, "alpha")
            .header(HDR_TIMESTAMP_MS, timestamp_ms.to_string())
            .header(HDR_NONCE, nonce)
            .header(HDR_SIGNATURE, sig)
            .body(body)
            .send()
            .await
            .unwrap_or_else(|_| panic!("local transfer failed"));
        assert_eq!(response.status().as_u16(), expected);
        let bytes = response
            .bytes()
            .await
            .unwrap_or_else(|_| panic!("local body unavailable"));
        assert!(bytes.len() <= MAX_FRAME);
        let parsed = serde_json::from_slice::<mesh_protocol::project_view::Reply>(&bytes);
        assert_eq!(parsed.is_ok(), expected == 200);
    }
    assert!(matches!(
        client.pull_view(&pair.first()).await.unwrap().frame,
        Frame::Snapshot { .. }
    ));
    stop.send_replace(true);
    worker.await.unwrap().unwrap();
}

#[test]
fn controller_remembers_the_stop_when_both_persistent_writes_fail() {
    for conflict in [false, true] {
        let (mut pair, mut c) = PairFixture::new();
        pair.enable();
        pair.router.set_project_nodes(nodes(&pair.config));
        let auth = sharing::endpoint(&pair.config, "beta").unwrap();
        c.refresh_share().unwrap();
        let (first, old) = c.answer(pair.first(), &auth, c.last_gate, false);
        let Frame::Snapshot { segment } = first.frame else {
            panic!()
        };
        let mut valid = pair.first();
        valid.saved = Some(segment.manifest.at);
        assert!(matches!(
            c.answer(valid.clone(), &auth, c.last_gate, false).0.frame,
            Frame::Current { .. }
        ));
        c.refresh_share().unwrap();
        let old = old.unwrap();
        // A second link makes the real locked record ineligible for both
        // writes until the original file is private again.
        let alias = pair.f.root.join("pause-storage");
        std::fs::hard_link(pair.f.data.join("project-view-v1/view.lock"), &alias).unwrap();
        if conflict {
            let mut clash = valid.clone();
            clash.saved.as_mut().unwrap().digest = label("different");
            assert!(matches!(
                c.answer(clash, &auth, c.last_gate, false).0.frame,
                Frame::Conflict {}
            ));
        } else {
            std::fs::remove_file(pair.f.data.join(GRANT_FILE)).unwrap();
            c.refresh_share().unwrap();
            pair.enable();
        }
        assert!(!old.allowed());
        for i in 0..4 {
            if i == 2 {
                std::fs::remove_file(&alias).unwrap();
            }
            c.refresh_share().unwrap();
            let (reply, permit) = c.answer(valid.clone(), &auth, c.last_gate, false);
            assert!(permit.is_none());
            if conflict {
                assert!(c.sharing.frozen() && matches!(reply.frame, Frame::Conflict {}));
            } else {
                assert!(matches!(reply.frame, Frame::Conflict {} | Frame::Closed {}));
            }
        }
        drop(c);
        let mut c = pair.f.controller();
        c.policy.router = Some(pair.router.clone());
        c.refresh_share().unwrap();
        assert_eq!(c.sharing.frozen(), conflict);
        assert!(c.answer(valid, &auth, c.last_gate, false).1.is_none());
        pair.grant.epoch += 1;
        pair.enable();
        c.refresh_share().unwrap();
        assert_eq!(c.sharing.status()["state"], "sharing");
        assert_eq!(c.sharing.status()["confirmed"], 0);
    }
}
