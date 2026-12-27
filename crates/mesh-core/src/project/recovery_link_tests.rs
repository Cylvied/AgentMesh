//! The production actor, read-only IPC, HTTP peer exchange and private files
//! run together. The process probe, empty session and OS menu are test doubles.
use super::*;
use mesh_platform::project_view::recovery::{INBOX, OFFLINE, OUTBOX};
use mesh_protocol::recovery::{SCOPE as OFFLINE_SCOPE, VERSION as OFFLINE_VERSION};

fn paired() -> Rig {
    let mut rig = Rig::new();
    rig.grant.version = OFFLINE_VERSION;
    rig.grant.scope = OFFLINE_SCOPE.into();
    for f in [&rig.a, &rig.b] {
        write(&f.data, FILE, json!(rig.grant));
    }
    rig
}

async fn choose(port: &ProjectPort, ui: &mut watch::Receiver<Panel>, label: &str) {
    let p = wait_for(ui, label).await;
    port.click(&token(&p, label));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn both_trays_and_http_keep_a_gap_paused_then_handoff_back() {
    let rig = paired();
    let (mut a, mut b) = (open(&rig.a).unwrap(), open(&rig.b).unwrap());
    let (qa, sa) = queues();
    let (qb, sb) = queues();
    let (pa, pb) = (qa.port.clone(), qb.port.clone());
    let (mut ua, mut ub) = (pa.subscribe(), pb.subscribe());
    let mut ia = endpoint(&rig.a.data, pa.clone()).unwrap();
    let mut ib = endpoint(&rig.b.data, pb.clone()).unwrap();
    let alpha = link::Link::new(a.policy.clone(), pa.clone()).unwrap();
    let beta = link::Link::new(b.policy.clone(), pb.clone()).unwrap();
    let mut opts = PeerServerOptions::default();
    opts.peer_ip_overrides
        .insert("beta".into(), "127.0.0.1".parse().unwrap());
    let server = PeerHttpServer::test_handoff("127.0.0.1:0".parse().unwrap(), alpha.clone(), opts)
        .await
        .unwrap();
    let mut client = PeerHttpClient::from_config(beta.config()).unwrap();
    client.override_peer_addr("alpha", server.local_addr());
    let wa = tokio::spawn(async move { a.run(qa, basic_launch()).await });
    let wb = tokio::spawn(async move { b.run(qb, basic_launch()).await });
    for _ in 0..2 {
        assert!(beta.poll(&client).await);
    }
    for text in ["准备专属", "为本机主控"] {
        choose(&pa, &mut ua, text).await;
    }
    wait_for(&mut ua, "撤销 Codex").await;
    for _ in 0..3 {
        assert!(beta.poll(&client).await);
    }
    wait_for(&mut ua, "双方已核对").await;
    let old = rig.a.ipc(lookup(Read::Status {})).await;
    let peer = rig.b.ipc(lookup(Read::Status {})).await;
    assert!(old["result"]["recovery"]["checkpoint"].is_string());
    assert_eq!(
        old["result"]["recovery"]["checkpoint"],
        peer["result"]["recovery"]["witnessed"]
    );
    for f in [&rig.a, &rig.b] {
        write_private_atomic(&f.data.join(OFFLINE), b"offline").unwrap();
    }
    assert!(!alpha.allowed() && !beta.allowed() && !beta.poll(&client).await);
    let offline = wait_for(&mut ub, "断线不会接管").await;
    assert!(!offline.rows.iter().any(|r| r.text.contains("准备专属")));
    wait_for(&mut ua, "停用本机管理").await;
    for text in ["人工登记", "标为已读"] {
        choose(&pa, &mut ua, text).await;
    }
    wait_for(&mut ua, "已读，仍待复核").await;
    choose(&pa, &mut ua, "暂停此项目").await;
    let menu = wait_for(&mut ua, "恢复此项目").await;
    let saved_resume = token(&menu, "恢复此项目");
    let retirement = token(&menu, "停用本机管理");
    let denied = rig
        .a
        .ipc(json!({"version":1,"folder":"p","read":{"kind":"retire","token":retirement}}))
        .await;
    assert_eq!(denied["ok"], false);
    assert!(!rig.a.data.join(OUTBOX).exists());
    pa.click(&retirement);
    wait_for(&mut ua, "停权记录已备妥").await;
    pa.click(&saved_resume);
    let bytes = std::fs::read(rig.a.data.join(OUTBOX)).unwrap();
    write_private_atomic(&rig.b.data.join(INBOX), &bytes).unwrap();
    wait_for(&mut ub, "停权记录已核对").await;
    choose(&pb, &mut ub, "准备专属").await;
    let appoint = token(&wait_for(&mut ub, "受限接管").await, "受限接管");
    let before = rig.b.ipc(lookup(Read::Status {})).await;
    assert_eq!(before["result"]["recovery"]["proof_ready"], true);
    assert!(!before.to_string().contains(&appoint));
    assert!(!before.to_string().contains("signature"));
    assert_eq!(before["result"]["handoff"]["role"], "follower");
    pb.click(&appoint);
    wait_for(&mut ub, "已接收 0/1").await;
    for (f, role) in [(&rig.a, "stopped"), (&rig.b, "recovering")] {
        let s = f.ipc(lookup(Read::Status {})).await;
        let v = &s["result"];
        assert_eq!(v["paused"], true);
        assert_eq!(v["handoff"]["management"], false);
        assert_eq!(v["handoff"]["role"], role);
        assert_eq!(v["recovery"]["expected"], 1);
        assert_eq!(v["recovery"]["gap"], role == "recovering");
        assert_eq!(v["pending"], if role == "recovering" { 0 } else { 1 });
    }
    for f in [&rig.a, &rig.b] {
        std::fs::remove_file(f.data.join(OFFLINE)).unwrap();
    }
    for _ in 0..7 {
        assert!(beta.poll(&client).await);
    }
    wait_for(&mut ub, "两端已核对").await;
    let now = rig.b.ipc(lookup(Read::Status {})).await;
    assert_eq!(now["result"]["paused"], true);
    assert_eq!(now["result"]["handoff"]["management"], true);
    assert_eq!(now["result"]["recovery"]["gap"], false);
    assert_eq!(now["result"]["handoff"]["last_user"]["action"], "take");

    // A transfer back needs both new local decisions. The old resume token
    // and the original receipt grant no write authority on either computer.
    for text in ["准备专属", "接任（仅预留）"] {
        choose(&pa, &mut ua, text).await;
    }
    wait_for(&mut ua, "撤回本机预留").await;
    assert!(beta.poll(&client).await);
    choose(&pb, &mut ub, "确认交给 alpha").await;
    wait_for(&mut ub, "已冻结").await;
    for _ in 0..6 {
        assert!(beta.poll(&client).await);
    }
    let mut head = None;
    for (f, manager) in [(&rig.a, true), (&rig.b, false)] {
        let s = f.ipc(lookup(Read::Status {})).await;
        let v = &s["result"];
        assert_eq!(v["paused"], true);
        assert_eq!(v["handoff"]["management"], manager);
        assert_eq!(v["handoff"]["round"], 2);
        assert_eq!(v["project"]["term"], 3);
        assert_eq!(v["pending"], 1);
        assert_eq!(v["unread"], 0);
        let recorded = v["recovery"]["head"].as_str().unwrap();
        assert_eq!(head.get_or_insert_with(|| recorded.to_owned()), recorded);
    }
    sa.send_replace(true);
    sb.send_replace(true);
    wa.await.unwrap().unwrap();
    wb.await.unwrap().unwrap();
    ia.stop();
    ib.stop();
    let old = open(&rig.b).unwrap();
    assert!(!old.state().unwrap().manages());
    let manager = open(&rig.a).unwrap();
    assert!(!manager.reconciled() && !manager.current());
    assert!(manager
        .state()
        .unwrap()
        .items()
        .eq(old.state().unwrap().items()));
}
