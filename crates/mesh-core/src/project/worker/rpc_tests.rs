//! Drive the same initialize, quota, probe and final RPC implementation as
//! production. Both ends are memory streams. No vendor process or account.
use super::*;
use std::{io::Cursor, sync::Arc};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Case {
    Good,
    SelectedEnvironment(usize),
    HiddenEnvironment(usize),
    Restriction(usize, &'static str),
    DifferentAccount,
    LostQuota,
    ChangedHost,
    LateStop,
    Approval,
    Truncated,
}

fn trial(case: Case) -> (bool, Vec<String>) {
    let cwd = tempfile::tempdir().unwrap();
    let root = cwd.path();
    let thread = id();
    let turn = id();
    let user = json!({"account":{"type":"chatgpt","planType":"pro"},"userId":"fixture"});
    let limits = json!({"ordinaryUsageAllowed":true,"rateLimits":{"primary":{"usedPercent":0}}});
    let t = json!({"ephemeral":true,"id":thread,"model":MODEL,"modelProvider":"openai","sessionId":id(),
        "cwd":root,"environments":[],"status":{"type":"idle"},"preview":"","turns":[]});
    let start = json!({"thread":t,"serviceTier":"default", "model":MODEL, "modelProvider":"openai","approvalPolicy":"on-request",
        "approvalsReviewer":"user","sandbox":{"type":"readOnly","networkAccess":false},
        "isolatedDynamicTools":true,"cwd":root,"instructionSources":[]});
    let mut user2 = user.clone();
    let mut limits2 = limits.clone();
    let mut t2 = t.clone();
    match case {
        Case::DifferentAccount => user2["userId"] = json!("another"),
        Case::LostQuota => limits2["ordinaryUsageAllowed"] = json!(false),
        Case::ChangedHost => t2["sessionId"] = json!(id()),
        _ => {}
    }
    let mut responses = vec![
        json!({}),
        user,
        limits,
        start,
        json!({"thread":t}),
        user2,
        limits2,
        json!({"thread":t2}),
        json!({"turn":{"id":turn,"items":[],"status":"inProgress"}}),
    ]
    .into_iter()
    .enumerate()
    .map(|(n, r)| json!({"id":n+1,"result":r}))
    .collect::<Vec<_>>();
    let settings = json!({"cwd":root,"environments":[],"model":MODEL,"modelProvider":"openai",
        "sandboxPolicy":{"type":"readOnly","networkAccess":false},"approvalPolicy":"on-request",
        "approvalsReviewer":"user","serviceTier":"default"});
    match case {
        Case::SelectedEnvironment(i) => {
            responses[i - 1]["result"]["thread"]["environments"] =
                json!([{"environmentId":"test","cwd":root,"runtimeWorkspaceRoots":[]}]);
        }
        Case::HiddenEnvironment(i) => {
            responses[i - 1]["result"]["thread"]["environments"] = Value::Null
        }
        Case::Restriction(i, kind) => {
            let mut s = settings.clone();
            let (method, params) = match kind {
                "quota" => (
                    "account/rateLimits/updated",
                    json!({"rateLimits":{"primary":{"usedPercent":100}}}),
                ),
                "partial" => ("account/rateLimits/updated", json!({"rateLimits":{}})),
                "plan" => (
                    "account/updated",
                    json!({"authMode":"chatgpt","planType":"free"}),
                ),
                "account" => (
                    "account/updated",
                    json!({"authMode":"chatgpt","planType":"pro"}),
                ),
                "tier" | "environment" | "path" => {
                    match kind {
                        "tier" => s["serviceTier"] = json!("fast"),
                        "path" => s["cwd"] = json!(root.join("other")),
                        _ => s["environments"] = json!([{}]),
                    }
                    (
                        "thread/settings/updated",
                        json!({"threadId":thread,"threadSettings":s}),
                    )
                }
                "status" => (
                    "thread/status/changed",
                    json!({"threadId":thread,"status":{"type":"active","activeFlags":[]}}),
                ),
                "turn" => (
                    "turn/started",
                    json!({"threadId":thread,"turn":{"id":id(),"items":[],"status":"inProgress"}}),
                ),
                "item" => (
                    "item/started",
                    json!({"threadId":thread,"turnId":id(),"item":{"type":"commandExecution"}}),
                ),
                _ => unreachable!(),
            };
            responses.insert(i - 1, json!({"method":method,"params":params}));
        }
        _ => {}
    }
    if case == Case::Good {
        responses.insert(7,json!({"method":"thread/settings/updated","params":{"threadId":thread,"threadSettings":settings}}));
        responses.insert(6,json!({"method":"thread/status/changed","params":{"threadId":thread,"status":{"type":"idle"}}}));
        responses.insert(4, json!({"method":"thread/started","params":{"thread":t}}));
        responses.insert(
            2,
            json!({"method":"remoteControl/status/changed","params":{}}),
        );
        responses.insert(
            1,
            json!({"method":"warning","params":{"message":"example"}}),
        );
        responses.insert(
            1,
            json!({"method":"account/updated","params":{"authMode":"chatgpt","planType":"pro"}}),
        );
    }
    if case == Case::Approval {
        responses
            .push(json!({"id":71,"method":"item/commandExecution/requestApproval","params":{}}));
    }
    responses.push(json!({"method":"thread/queue/changed","params":{"threadId":thread}}));
    responses.push(json!({"method":"item/completed","params":{"threadId":thread,"turnId":turn,
        "item":{"type":"agentMessage","id":"output","phase":"final_answer","text":r#"{"count":3,"sum":9,"distinct":2,"sum_squares":33}"#}}}));
    if case != Case::Truncated {
        responses.push(json!({"method":"turn/completed","params":{"threadId":thread,"turn":{"id":turn,"items":[],"status":"completed"}}}));
    }
    // The turn reply is not available to the preflight reader. Notices
    // just after the last idle response, however, can already be buffered.
    let mut before = Vec::new();
    let mut bytes = Vec::new();
    for v in responses {
        if v["id"] == 9 {
            before = std::mem::take(&mut bytes);
        }
        serde_json::to_writer(&mut bytes, &v).unwrap();
        bytes.push(b'\n');
    }
    let mut writer = Vec::new();
    let mut rpc = Rpc {
        input: BufReader::new(Cursor::new(before).chain(Cursor::new(bytes))),
        output: &mut writer,
        seq: 0,
    };
    let pid = process_identity_for_pid(std::process::id()).unwrap();
    let active = Admission {
        cancelled: Arc::default(),
        check: Box::new(|| true),
    };
    let opened = rpc.open(root, &pid, &active);
    let invoked = Arc::new(AtomicBool::new(false));
    let times = std::sync::atomic::AtomicUsize::new(0);
    let pass = Ticket {
        invoked: invoked.clone(),
        closed: Arc::default(),
        guard: Admission {
            cancelled: Arc::default(),
            check: Box::new(move || {
                case != Case::LateStop || times.fetch_add(1, Ordering::SeqCst) == 0
            }),
        },
    };
    let list = Checklist::parse(br#"{"version":1,"items":[2,5,2]}"#).unwrap();
    let result = opened
        .map_err(|_| ())
        .and_then(|(chosen, account)| rpc.run(&pid, chosen, account, list.clone(), pass));
    if let Ok((stamp, value)) = &result {
        assert_eq!(stamp.len(), 64);
        assert!(!stamp.contains(&turn));
        assert_eq!(value, &list.run());
    }
    let frames = std::str::from_utf8(&writer)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    let methods = frames
        .iter()
        .map(|v| v["method"].as_str().unwrap().to_owned())
        .collect::<Vec<_>>();
    assert_eq!(
        methods.iter().filter(|v| *v == "turn/start").count(),
        usize::from(invoked.load(Ordering::SeqCst))
    );
    for v in frames {
        if v["method"] == "thread/start" || v["method"] == "turn/start" {
            assert_eq!(v["params"]["serviceTier"], "default");
            assert_eq!(v["params"]["environments"], json!([]));
        }
        if v["method"] == "thread/read" || v["method"] == "turn/start" {
            assert_eq!(v["params"]["threadId"], thread);
        }
        assert!(!v.to_string().contains("fixture"));
        assert!(v.get("result").is_none());
    }
    (result.is_ok(), methods)
}

#[test]
fn ordinary_subscription_is_rechecked_on_the_same_empty_pipe_before_one_write() {
    let (ok, methods) = trial(Case::Good);
    assert!(ok);
    assert_eq!(
        methods,
        [
            "initialize",
            "initialized",
            "account/read",
            "account/rateLimits/read",
            "thread/start",
            "thread/read",
            "account/read",
            "account/rateLimits/read",
            "thread/read",
            "turn/start"
        ]
    );
}
#[test]
fn mismatched_routing_or_late_restrictions_do_not_send_and_bad_replies_never_retry() {
    for case in [
        Case::DifferentAccount,
        Case::LostQuota,
        Case::ChangedHost,
        Case::LateStop,
        Case::Approval,
        Case::Truncated,
    ] {
        let (ok, methods) = trial(case);
        assert!(!ok, "{case:?}");
        assert_eq!(
            methods.iter().filter(|m| *m == "turn/start").count(),
            usize::from(matches!(case, Case::Approval | Case::Truncated))
        );
    }
}

#[test]
fn preflight_stops_on_changes_to_the_account_tier_environment_or_empty_thread() {
    for at in [5, 6, 7, 8, 9] {
        for kind in [
            "quota",
            "partial",
            "plan",
            "account",
            "tier",
            "environment",
            "path",
            "status",
            "turn",
            "item",
        ] {
            let (ok, methods) = trial(Case::Restriction(at, kind));
            assert!(
                !ok && !methods.iter().any(|s| s == "turn/start"),
                "request {at}, notice {kind}"
            );
        }
    }
}

#[test]
fn every_snapshot_must_explicitly_confirm_no_environment_is_selected() {
    for at in [4, 5, 8] {
        for case in [Case::SelectedEnvironment(at), Case::HiddenEnvironment(at)] {
            let (ok, methods) = trial(case);
            assert!(
                !ok && !methods.iter().any(|s| s == "turn/start"),
                "{case:?}"
            );
        }
    }
}
