use super::*;
use mesh_protocol::project::id;
use std::io::Cursor;

const THREAD: &str = "00000000-0000-7000-8000-000000000001";
const TURN: &str = "00000000-0000-7000-8000-000000000002";
const REQUEST: u64 = 27;

fn list() -> Checklist {
    Checklist::parse(br#"{"version":1,"items":[9,3,9,0]}"#).unwrap()
}

fn reply() -> Value {
    json!({"id":REQUEST, "result":{"turn":{"id":TURN,"status":"inProgress","items":[]}}})
}

fn note(method: &str, params: Value) -> Value {
    json!({"method":method, "params":params, "emittedAtMs":100})
}

fn item() -> Value {
    note(
        "item/completed",
        json!({
            "threadId":THREAD, "turnId":TURN,
            "item":{"id":"answer","type":"agentMessage","phase":"final_answer",
                    "text":serde_json::to_string(&list().run()).unwrap()}
        }),
    )
}

fn done() -> Value {
    note(
        "turn/completed",
        json!({"threadId":THREAD,"turn":{
            "id":TURN,"rootTurnId":TURN,"status":"completed","error":null,"items":[]
        }}),
    )
}

fn read(frames: &[Value]) -> Result<(String, Summary), ()> {
    let mut stream = Vec::new();
    for frame in frames {
        serde_json::to_writer(&mut stream, frame).unwrap();
        stream.extend_from_slice(b"\r\n");
    }
    collect(&mut Cursor::new(stream), REQUEST, THREAD, &list())
}

#[test]
fn one_bounded_request_has_no_context_or_computed_answer() {
    let p = params(THREAD, MODEL, &list()).unwrap();
    assert_eq!(p.as_object().unwrap().len(), 6);
    assert_eq!(p["serviceTier"], "default");
    assert_eq!(p["environments"], json!([]));
    assert_eq!(p["threadId"], THREAD);
    assert_eq!(p["model"], MODEL);
    assert_eq!(p["input"].as_array().unwrap().len(), 1);
    let prompt = &p["input"][0];
    assert_eq!(prompt.as_object().unwrap().len(), 2);
    assert_eq!(prompt["type"], "text");
    let text = prompt["text"].as_str().unwrap();
    assert!(text.ends_with("[9,3,9,0]"));
    assert!(!text.contains(THREAD) && !text.contains("171"));
    let schema = &p["outputSchema"];
    assert_eq!(schema["additionalProperties"], false);
    assert_eq!(
        schema["required"],
        json!(["count", "distinct", "sum", "sum_squares"])
    );
    for key in ["count", "distinct", "sum", "sum_squares"] {
        assert_eq!(
            schema["properties"][key],
            json!({"type":"integer","minimum":0})
        );
    }
    assert!(params(THREAD, "another-model", &list()).is_none());
    assert!(params("", MODEL, &list()).is_none());
    for (values, valid) in [
        (vec![99; 16], true),
        (vec![0; 17], false),
        (vec![100], false),
    ] {
        let raw = json!({"version":1, "items":values}).to_string();
        let l = Checklist::parse(raw.as_bytes()).unwrap();
        assert_eq!(params(THREAD, MODEL, &l).is_some(), valid);
    }
}

#[test]
fn one_correlated_answer_survives_interleaved_progress_and_a_late_ack() {
    let started = note(
        "turn/started",
        json!({"threadId":THREAD,"turn":reply()["result"]["turn"]}),
    );
    let mut commentary = item();
    commentary["params"]["item"] =
        json!({"id":"progress","type":"agentMessage","phase":"commentary","text":"..."});
    let mut final_frame = item();
    final_frame["params"]["item"]
        .as_object_mut()
        .unwrap()
        .remove("phase");
    let mut end = done();
    end["params"]["turn"]["items"] =
        json!([commentary["params"]["item"], final_frame["params"]["item"]]);
    let progress = |method| {
        note(
            method,
            json!({"threadId":THREAD,"turnId":TURN,"delta":"not an answer"}),
        )
    };
    for index in [0, 2, 7, 9] {
        let mut frames = vec![
            started.clone(),
            note(
                "thread/status/changed",
                json!({"threadId":THREAD,"status":{"type":"active","activeFlags":[]}}),
            ),
            note("account/rateLimits/updated", json!({"rateLimits":{}})),
            progress("item/reasoning/summaryTextDelta"),
            commentary.clone(),
            progress("item/agentMessage/delta"),
            progress("thread/tokenUsage/updated"),
            final_frame.clone(),
            end.clone(),
        ];
        frames.insert(index, reply());
        assert_eq!(read(&frames), Ok((TURN.to_owned(), list().run())));
    }
    assert!(read(&[reply(), item(), done()]).is_ok());
}

#[test]
fn no_receipt_without_all_three_sources_bound_to_one_turn() {
    let mut frames = vec![reply(), item(), done()];
    for i in 0..3 {
        let mut incomplete = frames.clone();
        incomplete.remove(i);
        assert!(read(&incomplete).is_err());
    }
    for (i, field) in [(1, "threadId"), (2, "threadId"), (1, "turnId")] {
        let mut wrong = frames.clone();
        wrong[i]["params"][field] = json!(id());
        assert!(read(&wrong).is_err());
    }
    let mut wrong = frames.clone();
    wrong[0]["result"]["turn"]["id"] = json!(id());
    assert!(read(&wrong).is_err());
    let mut wrong = frames.clone();
    wrong[2]["params"]["turn"]["id"] = json!(id());
    assert!(read(&wrong).is_err());
    for (field, value) in [
        ("status", json!("interrupted")),
        ("status", json!("failed")),
        ("error", json!({})),
        ("rootTurnId", json!(id())),
        ("items", json!([{"type":"fileChange"}])),
    ] {
        let mut wrong = frames.clone();
        wrong[2]["params"]["turn"][field] = value;
        assert!(read(&wrong).is_err());
    }
    frames[0]["id"] = json!(REQUEST + 1);
    assert!(read(&frames).is_err());
    assert!(read(&[reply(), reply(), item(), done()]).is_err());
    assert!(read(&[reply(), item(), item(), done()]).is_err());
}

#[test]
fn malformed_extra_or_wrong_statistics_never_become_results() {
    for text in [
        "[4,3,21,171]",
        r#"{"count":4,"distinct":3,"sum":21,"sum_squares":169}"#,
        r#"{"count":4,"distinct":3,"sum":21,"sum_squares":171,"extra":1}"#,
        r#"{"count":4,"count":4,"distinct":3,"sum":21,"sum_squares":171}"#,
        r#"{"count":4,"distinct":3,"sum":21.0,"sum_squares":171}"#,
        r#"{"count":4,"distinct":3,"sum":-21,"sum_squares":171}"#,
        r#"{"count":4,"distinct":3,"sum":21,"sum_squares":171} {}"#,
    ] {
        let mut f = item();
        f["params"]["item"]["text"] = json!(text);
        assert!(read(&[reply(), f, done()]).is_err());
    }
    for (field, value) in [
        ("phase", json!("commentary")),
        ("phase", json!("partial_answer")),
        ("delivery", json!("async")),
        ("moderation", json!({"moderated":true})),
        ("questions", json!([{}])),
        ("memoryCitation", json!({})),
    ] {
        let mut f = item();
        f["params"]["item"][field] = value;
        assert!(read(&[reply(), f, done()]).is_err());
    }
}

#[test]
fn server_requests_tool_events_and_reconnection_stop_collection() {
    let blocked = |f| assert!(read(&[reply(), f, item(), done()]).is_err());
    for method in [
        "error",
        "model/rerouted",
        "hook/started",
        "item/commandExecution/outputDelta",
        "item/mcpToolCall/progress",
        "modelProvider/authRecoveryStarted",
        "thread/closed",
        "item/autoApprovalReview/started",
        "unexpected",
    ] {
        blocked(note(
            method,
            json!({"threadId":THREAD,"turnId":TURN,"willRetry":true}),
        ));
    }
    for kind in [
        "commandExecution",
        "fileChange",
        "mcpToolCall",
        "hookPrompt",
        "webSearch",
        "dynamicToolCall",
    ] {
        for method in ["item/started", "item/completed"] {
            blocked(note(
                method,
                json!({"threadId":THREAD,"turnId":TURN,"item":{"type":kind}}),
            ));
        }
    }
    let mut request = note("thread/name/updated", json!({"threadId":THREAD}));
    request["id"] = json!(128);
    blocked(request);
    blocked(note(
        "thread/status/changed",
        json!({"threadId":THREAD,"status":{"type":"active","activeFlags":["waitingOnApproval"]}}),
    ));
    blocked(note(
        "item/agentMessage/delta",
        json!({"threadId":THREAD,"turnId":id()}),
    ));
    blocked(json!({"id":REQUEST,"error":{"code":-1}}));
}

#[test]
fn settings_notification_must_keep_the_isolated_profile() {
    let mut settings = json!({
        "approvalPolicy":"on-request","approvalsReviewer":"user","model":MODEL,
        "modelProvider":"openai","sandboxPolicy":{"type":"readOnly"}
    });
    let checked = |s: &Value| {
        read(&[
            reply(),
            note(
                "thread/settings/updated",
                json!({"threadId":THREAD,"threadSettings":s}),
            ),
            item(),
            done(),
        ])
        .is_ok()
    };
    assert!(checked(&settings));
    for (field, value) in [
        ("approvalPolicy", json!("never")),
        ("approvalsReviewer", json!("auto_review")),
        ("model", json!("changed")),
        ("modelProvider", json!("other")),
        ("environments", json!([{}])),
        (
            "sandboxPolicy",
            json!({"type":"readOnly","networkAccess":true}),
        ),
    ] {
        let mut changed = settings.clone();
        changed[field] = value;
        assert!(!checked(&changed));
    }
    settings["sandboxPolicy"]["type"] = json!("workspaceWrite");
    assert!(!checked(&settings));
}

#[test]
fn truncated_oversized_or_unbounded_frames_fail_closed() {
    let decode = |s: String| collect(&mut Cursor::new(s), REQUEST, THREAD, &list());
    let complete = format!("{}\n{}\n{}\n", reply(), item(), done());
    assert!(decode(complete.trim_end().to_owned()).is_err());
    assert!(decode(format!("{}{complete}", " ".repeat(MAX_FRAME))).is_err());
    let p = format!(
        "{}\n",
        note("thread/name/updated", json!({"threadId":THREAD}))
    );
    assert!(decode(format!("{}{complete}", p.repeat(MAX_FRAMES))).is_err());
    let wide = format!("{}{}", " ".repeat(MAX_FRAME / 2), p);
    assert!(decode(format!(
        "{}{complete}",
        wide.repeat(2 * MAX_BYTES / MAX_FRAME)
    ))
    .is_err());
}

#[test]
fn duplicate_wire_identity_and_conflicting_snapshots_are_rejected() {
    let complete = format!("{}\n{}\n{}\n", reply(), item(), done());
    for key in ["threadId", "turnId", "type", "id", "method", "status"] {
        let duplicate = complete.replacen(
            &format!("\"{key}\":"),
            &format!("\"{key}\":\"other\",\"{key}\":"),
            1,
        );
        assert_ne!(duplicate, complete);
        assert!(
            collect(&mut Cursor::new(duplicate), REQUEST, THREAD, &list()).is_err(),
            "duplicate {key}"
        );
    }
    let mut end = done();
    let mut conflicting = item()["params"]["item"].clone();
    conflicting["id"] = json!("different");
    end["params"]["turn"]["items"] = json!([conflicting]);
    assert!(read(&[reply(), item(), end.clone()]).is_err());
    end["params"]["turn"]["items"] = json!([item()["params"]["item"], item()["params"]["item"]]);
    assert!(read(&[reply(), item(), end]).is_err());
}

#[test]
fn only_final_content_counts_across_different_inputs() {
    for values in [vec![0], vec![0, 0], vec![99; 16], vec![0, 7, 4, 1, 4]] {
        let list =
            Checklist::parse(json!({"version":1,"items":values}).to_string().as_bytes()).unwrap();
        let mut answer = item();
        answer["params"]["item"]["text"] = json!(serde_json::to_string(&list.run()).unwrap());
        answer["params"]["item"]["questions"] = json!([]);
        let mut stream = Vec::new();
        for frame in [
            reply(),
            note(
                "item/started",
                json!({"threadId":THREAD,"turnId":TURN,"item":{"type":"agentMessage","id":"answer","text":""}}),
            ),
            note(
                "item/completed",
                json!({"threadId":THREAD,"turnId":TURN,"item":{"type":"reasoning","id":"thought","summary":[]}}),
            ),
            answer,
            done(),
        ] {
            serde_json::to_writer(&mut stream, &frame).unwrap();
            stream.push(b'\n');
        }
        assert_eq!(
            collect(&mut Cursor::new(stream), REQUEST, THREAD, &list),
            Ok((TURN.to_owned(), list.run()))
        );
    }
}
