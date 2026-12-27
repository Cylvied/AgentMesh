//! The sole model input is a short list of synthetic integers. The collector
//! can only read the dedicated pipe. It cannot answer requests or send retries.
use super::MODEL;
use mesh_protocol::{
    checklist::{Checklist, Summary},
    project::valid_id,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::io::{BufRead, Read};

const MAX_FRAME: usize = 1024 * 1024;
const MAX_BYTES: usize = 4 * MAX_FRAME;
const MAX_FRAMES: usize = 2048;

pub(super) fn params(thread: &str, model: &str, list: &Checklist) -> Option<Value> {
    if model != MODEL || !valid_id(thread) {
        return None;
    }
    let data = serde_json::to_string(list.model_items()?).ok()?;
    let text = format!(
        "Use only these synthetic integers. Do not use tools, files, commands or external actions. \
         Return only a JSON object of nonnegative integers. count is the number of entries, \
         distinct is the number of different values, sum adds every entry, and sum_squares \
         adds the square of every entry. Include repetitions in both sums. Input: {data}"
    );
    let integer = json!({"type":"integer", "minimum":0});
    Some(json!({
        "threadId":thread, "model":model, "serviceTier":"default", "environments":[],
        "input":[{"type":"text", "text":text}],
        "outputSchema":{
            "type":"object", "additionalProperties":false,
            "required":["count","distinct","sum","sum_squares"],
            "properties":{"count":integer, "distinct":integer, "sum":integer, "sum_squares":integer}
        }
    }))
}

// Deserializing identifiers and item kinds directly rejects duplicate fields.
// A frame with both method and id is a server request and cannot match either
// variant. Error responses, unknown item kinds and tool events also fail closed.
#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Frame {
    Reply {
        id: u64,
        result: Reply,
        #[serde(rename = "jsonrpc")]
        _version: Option<Version>,
    },
    Notification {
        method: String,
        params: Box<Notice>,
        #[serde(rename = "emittedAtMs")]
        _stamp: Option<i64>,
        #[serde(rename = "jsonrpc")]
        _version: Option<Version>,
    },
}

#[derive(Deserialize)]
enum Version {
    #[serde(rename = "2.0")]
    V2,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    turn: Turn,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Notice {
    thread_id: Option<String>,
    turn_id: Option<String>,
    turn: Option<Turn>,
    item: Option<Item>,
    model: Option<String>,
    #[serde(default)]
    status: Value,
    #[serde(default)]
    thread_settings: Value,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Turn {
    id: String,
    root_turn_id: Option<String>,
    status: String,
    error: Option<Value>,
    items: Vec<Item>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum Item {
    UserMessage,
    Plan,
    ContextCompaction,
    Reasoning,
    AgentMessage(Message),
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Message {
    id: String,
    text: String,
    phase: Option<String>,
    delivery: Option<Value>,
    questions: Option<Vec<Value>>,
    memory_citation: Option<Value>,
    #[serde(default)]
    moderation: Value,
}

#[derive(Default)]
struct Evidence {
    turn: String,
    acknowledged: bool,
    started: bool,
    ended: bool,
    answer: Option<(String, Summary)>,
}

fn check(ok: bool) -> Result<(), ()> {
    ok.then_some(()).ok_or(())
}

// Only completed agent messages can supply an answer. Commentary and deltas
// are not concatenated. A positional array must not deserialize as Summary.
fn answer(item: &Item, list: &Checklist) -> Result<Option<(String, Summary)>, ()> {
    let Item::AgentMessage(m) = item else {
        return Ok(None);
    };
    check(
        m.delivery.is_none()
            && m.questions.as_ref().is_none_or(Vec::is_empty)
            && m.memory_citation.is_none()
            && (m.moderation.is_null()
                || (m.moderation["moderated"] == false
                    && (m.moderation["display"].is_null()
                        || m.moderation["display"]["mode"] == "show"))),
    )?;
    match m.phase.as_deref() {
        Some("commentary") => return Ok(None),
        Some("final_answer") | None => {}
        _ => return Err(()),
    }
    check(m.text.len() <= 512 && m.text.trim_ascii_start().starts_with('{'))?;
    let result: Summary = serde_json::from_str(&m.text).map_err(|_| ())?;
    check(!m.id.is_empty() && m.id.len() <= 256 && list.verifies(&result))?;
    Ok(Some((m.id.clone(), result)))
}

pub(super) fn settings_ok(s: &Value) -> bool {
    let sandbox = &s["sandboxPolicy"];
    (s["serviceTier"].is_null()
        || matches!(s["serviceTier"].as_str(), Some("default" | "standard")))
        && s["model"] == MODEL
        && s["modelProvider"] == "openai"
        && s["approvalPolicy"] == "on-request"
        && s["approvalsReviewer"] == "user"
        && sandbox["type"] == "readOnly"
        && sandbox.get("networkAccess").is_none_or(|v| v == false)
        && (s["environments"].is_null() || s["environments"].as_array().is_some_and(Vec::is_empty))
}

impl Evidence {
    fn bind(&mut self, id: &str) -> Result<(), ()> {
        if self.turn.is_empty() {
            check(valid_id(id))?;
            self.turn = id.to_owned();
        }
        check(self.turn == id)
    }

    // The snapshot is corroboration only. It may be empty on a live pipe.
    // It must never introduce a second answer or conceal a tool call.
    fn observe_turn(&mut self, t: &Turn, status: &str, list: &Checklist) -> Result<(), ()> {
        self.bind(&t.id)?;
        check(
            t.status == status
                && t.error.is_none()
                && t.root_turn_id
                    .as_ref()
                    .is_none_or(|root| root == &self.turn),
        )?;
        let mut seen = false;
        for item in &t.items {
            if let Some(value) = answer(item, list)? {
                check(!seen && self.answer.as_ref() == Some(&value))?;
                seen = true;
            }
        }
        Ok(())
    }

    fn notify(
        &mut self,
        method: &str,
        p: &Notice,
        thread: &str,
        list: &Checklist,
    ) -> Result<(), ()> {
        if method == "account/rateLimits/updated" {
            return check(p.thread_id.is_none() && p.turn_id.is_none());
        }
        check(p.thread_id.as_deref() == Some(thread))?;
        if let Some(id) = &p.turn_id {
            self.bind(id)?;
        }
        match method {
            "thread/status/changed" => {
                let s = &p.status;
                check(
                    s["type"] == "idle"
                        || (s["type"] == "active"
                            && s["activeFlags"].as_array().is_some_and(Vec::is_empty)),
                )
            }
            "thread/name/updated"
            | "thread/readState/changed"
            | "thread/project/updated"
            | "thread/queue/changed"
            | "thread/section/changed" => Ok(()),
            "thread/settings/updated" => check(settings_ok(&p.thread_settings)),
            "turn/started" => {
                check(!self.started && !self.ended)?;
                self.started = true;
                self.observe_turn(p.turn.as_ref().ok_or(())?, "inProgress", list)
            }
            "turn/completed" => {
                check(!self.ended && self.answer.is_some())?;
                self.ended = true;
                self.observe_turn(p.turn.as_ref().ok_or(())?, "completed", list)
            }
            _ if p.turn_id.is_none() => Err(()),
            "thread/tokenUsage/updated" | "turn/moderationMetadata" => Ok(()),
            _ if self.ended => Err(()),
            "item/started" => check(p.item.is_some()),
            "item/completed" => {
                if let Some(value) = answer(p.item.as_ref().ok_or(())?, list)? {
                    check(self.answer.replace(value).is_none())?;
                }
                Ok(())
            }
            "item/agentMessage/delta"
            | "item/reasoning/summaryTextDelta"
            | "item/reasoning/summaryPartAdded"
            | "item/reasoning/textDelta"
            | "item/plan/delta"
            | "turn/plan/updated"
            | "thread/compacted"
            | "model/verification" => Ok(()),
            "model/safetyBuffering/updated" => check(p.model.as_deref() == Some(MODEL)),
            _ => Err(()),
        }
    }
}

/// Notifications may precede the response, but must all identify the same
/// fresh thread and turn. The pipe owner independently enforces a wall timeout.
pub(super) fn collect(
    input: &mut impl BufRead,
    request_id: u64,
    thread: &str,
    list: &Checklist,
) -> Result<(String, Summary), ()> {
    check(valid_id(thread) && list.model_items().is_some())?;
    let mut evidence = Evidence::default();
    let mut remaining = MAX_BYTES;
    let mut line = Vec::new();
    for _ in 0..MAX_FRAMES {
        line.clear();
        let n = input
            .by_ref()
            .take(remaining.min(MAX_FRAME) as u64)
            .read_until(b'\n', &mut line)
            .map_err(|_| ())?;
        check(line.last() == Some(&b'\n') && line.trim_ascii_start().first() == Some(&b'{'))?;
        remaining -= n;
        match serde_json::from_slice(&line).map_err(|_| ())? {
            Frame::Reply { id, result, .. } => {
                check(id == request_id && !evidence.acknowledged)?;
                evidence.observe_turn(&result.turn, "inProgress", list)?;
                evidence.acknowledged = true;
            }
            Frame::Notification { method, params, .. } => {
                evidence.notify(&method, &params, thread, list)?;
            }
        }
        if evidence.acknowledged && evidence.ended {
            return Ok((evidence.turn, evidence.answer.ok_or(())?.1));
        }
    }
    Err(())
}

#[cfg(test)]
mod tests;
