use std::collections::BTreeMap;

use mesh_protocol::{validate_session_id, CallerContext, ClientKind, EvidenceKind};
use serde_json::{json, Value};
use thiserror::Error;

pub const MCP_PROTOCOL_VERSION: &str = "2024-11-05";

pub const MCP_SERVER_INSTRUCTIONS: &str = "\
AgentMesh cross-host agent collaboration.\n\
Prefer authorized native collaboration within one client on this device. Skip routine progress. Combine related actionable updates and use one channel only. Local Codex-to-Codex mesh_send returns NATIVE_PREFERRED by default and sends nothing new. Never automatically fall back.\n\
1. Find targets with mesh_list_sessions(query=\"<project/title/client>\", limit=10); copy the returned `to` (\"host/client/session_id\") directly.\n\
2. For authorized cross-client or cross-device requests use mesh_send(to, text, delivery=\"queue\"). Reply to AgentMesh messages with mesh_reply(reply_to=msg_id, text). Fetch/ack pending replies with mesh_get_replies(wait_sec, ack_ids).\n\
3. Never guess target addresses or auto-retry `uncertain` receipts; check mesh_status(msg_id) first.";

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum McpError {
    #[error("CALLER_UNIDENTIFIED: {0}")]
    CallerUnidentified(String),
    #[error("CALLER_AMBIGUOUS: {0}")]
    CallerAmbiguous(String),
    #[error("unknown MCP method: {0}")]
    UnknownMethod(String),
    #[error("unknown MCP tool: {0}")]
    UnknownTool(String),
    #[error("invalid params: {0}")]
    InvalidParams(String),
}

/// Returns the static built-in schemas for all 6 fixed AgentMesh MCP tools (§6.1).
/// Always available even while daemon restarts (avoids clients ignoring `tools/list_changed`).
pub fn static_tool_definitions() -> Value {
    json!({
        "tools": [
            {
                "name": "mesh_list_sessions",
                "description": "Search and list online AgentMesh sessions across local host and connected peers. Returns compact ready-to-use `to` addresses (default limit 20). Pass `query` to filter by title, project, client, host, or session_id; set `verbose: true` only when you need the full 9-field capability matrix.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "host": { "type": "string", "description": "Filter by host alias (e.g. 'mac', 'win')" },
                        "client": { "type": "string", "enum": ["antigravity", "codex", "claude", "dsh", "opencode"] },
                        "project_alias": { "type": "string", "description": "Case-insensitive project alias filter" },
                        "query": { "type": "string", "description": "Case-insensitive keyword filter matching title, project, session_id, host, or client (space-separated terms all must match)" },
                        "active_only": { "type": "boolean", "default": false, "description": "Only return running or waiting sessions" },
                        "limit": { "type": "integer", "minimum": 1, "maximum": 100, "default": 20, "description": "Maximum sessions to return (default 20)" },
                        "verbose": { "type": "boolean", "default": false, "description": "Return full 9-field capability matrix instead of compact summary" }
                    },
                    "additionalProperties": false
                }
            },
            {
                "name": "mesh_send",
                "description": "Send a necessary cross-client or cross-host message. Prefer authorized native collaboration on the same client. Batch related requests. Never duplicate a prior delivery. Use mesh_reply for existing AgentMesh replies.",
                "inputSchema": {
                    "type": "object",
                    "required": ["to", "text"],
                    "properties": {
                        "to": { "type": "string", "description": "Target address in host/client/session_id format" },
                        "text": { "type": "string", "maxLength": 16384 },
                        "delivery": { "type": "string", "enum": ["queue", "steer"], "default": "queue" },
                        "local_codex_fallback": { "type": "boolean", "default": false, "description": "Only for explicitly requested AgentMesh delivery between local Codex sessions when native collaboration is unavailable. Requires queue and a stable idempotency_key. Never set automatically after a refusal or an uncertain delivery." },
                        "require_reply": { "type": "boolean", "default": false },
                        "idempotency_key": { "type": "string", "maxLength": 128 }
                    },
                    "additionalProperties": false
                }
            },
            {
                "name": "mesh_reply",
                "description": "Reply to a previously received AgentMesh message. Caller must be the original message recipient.",
                "inputSchema": {
                    "type": "object",
                    "required": ["reply_to", "text"],
                    "properties": {
                        "reply_to": { "type": "string", "description": "Canonical UUID msg_id of the original message" },
                        "text": { "type": "string", "maxLength": 16384 },
                        "require_reply": { "type": "boolean", "default": false },
                        "idempotency_key": { "type": "string", "maxLength": 128 }
                    },
                    "additionalProperties": false
                }
            },
            {
                "name": "mesh_start_session",
                "description": "Start a new session on a host/client using a pre-configured folder_id and whitelisted model (disabled by default).",
                "inputSchema": {
                    "type": "object",
                    "required": ["host", "client", "folder_id", "text"],
                    "properties": {
                        "host": { "type": "string" },
                        "client": { "type": "string", "enum": ["antigravity", "codex", "claude", "dsh", "opencode"] },
                        "folder_id": { "type": "string" },
                        "text": { "type": "string", "maxLength": 16384 },
                        "model": { "type": "string" },
                        "require_reply": { "type": "boolean", "default": false },
                        "idempotency_key": { "type": "string", "maxLength": 128 }
                    },
                    "additionalProperties": false
                }
            },
            {
                "name": "mesh_status",
                "description": "Query delivery receipt status for a message where the caller is an authorized sender or recipient.",
                "inputSchema": {
                    "type": "object",
                    "required": ["msg_id"],
                    "properties": {
                        "msg_id": { "type": "string" }
                    },
                    "additionalProperties": false
                }
            },
            {
                "name": "mesh_get_replies",
                "description": "Fetch stored pickup replies owned by the calling session, with explicit ack_ids confirmation.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "msg_id": { "type": "string" },
                        "wait_sec": { "type": "integer", "minimum": 0, "maximum": 20, "default": 0 },
                        "ack_ids": {
                            "type": "array",
                            "items": { "type": "string" }
                        }
                    },
                    "additionalProperties": false
                }
            }
        ]
    })
}

/// Strictly extracts a verified per-call `CallerContext` from raw JSON-RPC `_meta` and process env.
/// Zero-guessing contract (§4.2): missing, malformed, or subagent/ambiguous evidence is immediately rejected.
pub fn extract_caller_context(
    host: &str,
    client: ClientKind,
    host_instance_id: &str,
    params: &Value,
    env_vars: &BTreeMap<String, String>,
    now_ms: i64,
) -> Result<CallerContext, McpError> {
    let meta = params.get("_meta");
    match client {
        ClientKind::Antigravity => {
            let meta_obj = meta
                .and_then(Value::as_object)
                .ok_or_else(|| McpError::CallerUnidentified("missing _meta for antigravity".into()))?;
            // Reject subagent conversations if parentConversationId is non-empty.
            if let Some(parent) = meta_obj
                .get("antigravity.google/parent_conversation_id")
                .or_else(|| meta_obj.get("parentConversationId"))
                .and_then(Value::as_str)
            {
                if !parent.trim().is_empty() {
                    return Err(McpError::CallerUnidentified(
                        "subagent conversation cannot act as primary caller".into(),
                    ));
                }
            }
            let session_id = meta_obj
                .get("antigravity.google/conversation_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    McpError::CallerUnidentified(
                        "missing _meta['antigravity.google/conversation_id']".into(),
                    )
                })?;
            validate_session_id(session_id)
                .map_err(|e| McpError::CallerUnidentified(e.to_string()))?;
            Ok(CallerContext {
                host: host.to_owned(),
                client,
                session_id: session_id.to_owned(),
                turn_id: None,
                invocation_id: None,
                host_instance_id: host_instance_id.to_owned(),
                evidence_source: EvidenceKind::AntigravityMeta,
                verified_at_ms: now_ms,
            })
        }
        ClientKind::Codex => {
            let raw_meta = meta
                .and_then(|m| m.get("x-codex-turn-metadata"))
                .ok_or_else(|| {
                    McpError::CallerUnidentified("missing _meta['x-codex-turn-metadata']".into())
                })?;
            // Support BOTH JSON object AND JSON-encoded string forms!
            let parsed_obj: Value = match raw_meta {
                Value::Object(_) => raw_meta.clone(),
                Value::String(s) => serde_json::from_str(s).map_err(|_| {
                    McpError::CallerUnidentified("invalid JSON string in x-codex-turn-metadata".into())
                })?,
                _ => {
                    return Err(McpError::CallerUnidentified(
                        "unexpected x-codex-turn-metadata type".into(),
                    ))
                }
            };
            let thread_id = parsed_obj
                .get("thread_id")
                .or_else(|| parsed_obj.get("threadId"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    McpError::CallerUnidentified("missing thread_id/threadId in codex meta".into())
                })?;
            validate_session_id(thread_id)
                .map_err(|e| McpError::CallerUnidentified(e.to_string()))?;
            let turn_id = parsed_obj
                .get("turn_id")
                .or_else(|| parsed_obj.get("turnId"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            Ok(CallerContext {
                host: host.to_owned(),
                client,
                session_id: thread_id.to_owned(),
                turn_id,
                invocation_id: None,
                host_instance_id: host_instance_id.to_owned(),
                evidence_source: EvidenceKind::CodexTurnMeta,
                verified_at_ms: now_ms,
            })
        }
        ClientKind::Claude => {
            let session_id = meta
                .and_then(|m| m.get("claude.session_id"))
                .and_then(Value::as_str)
                .or_else(|| env_vars.get("CLAUDE_CODE_SESSION_ID").map(String::as_str))
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    McpError::CallerUnidentified("missing CLAUDE_CODE_SESSION_ID".into())
                })?;
            validate_session_id(session_id)
                .map_err(|e| McpError::CallerUnidentified(e.to_string()))?;
            Ok(CallerContext {
                host: host.to_owned(),
                client,
                session_id: session_id.to_owned(),
                turn_id: None,
                invocation_id: None,
                host_instance_id: host_instance_id.to_owned(),
                evidence_source: EvidenceKind::ClaudeEnvAndPlugin,
                verified_at_ms: now_ms,
            })
        }
        ClientKind::OpenCode => {
            let session_id = meta
                .and_then(|m| m.get("ai.opencode/sessionID"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    McpError::CallerUnidentified("missing _meta['ai.opencode/sessionID']".into())
                })?;
            validate_session_id(session_id)
                .map_err(|e| McpError::CallerUnidentified(e.to_string()))?;
            Ok(CallerContext {
                host: host.to_owned(),
                client,
                session_id: session_id.to_owned(),
                turn_id: None,
                invocation_id: None,
                host_instance_id: host_instance_id.to_owned(),
                evidence_source: EvidenceKind::OpenCodeMeta,
                verified_at_ms: now_ms,
            })
        }
        ClientKind::Dsh => {
            let meta_obj = meta
                .and_then(Value::as_object)
                .ok_or_else(|| McpError::CallerUnidentified("missing _meta for dsh".into()))?;
            let call_id = meta_obj
                .get("dsh.call_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| McpError::CallerUnidentified("missing _meta['dsh.call_id']".into()))?;
            let agent_id = meta_obj
                .get("dsh.agent_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| McpError::CallerUnidentified("missing _meta['dsh.agent_id']".into()))?;
            validate_session_id(agent_id)
                .map_err(|e| McpError::CallerUnidentified(e.to_string()))?;
            Ok(CallerContext {
                host: host.to_owned(),
                client,
                session_id: agent_id.to_owned(),
                turn_id: None,
                invocation_id: Some(call_id.to_owned()),
                host_instance_id: host_instance_id.to_owned(),
                evidence_source: EvidenceKind::DshCallNote,
                verified_at_ms: now_ms,
            })
        }
    }
}

/// Builds a JSON-RPC 2.0 response for stateless lifecycle methods (`initialize`, `tools/list`, `ping`).
/// Returns `None` for `tools/call` so the caller forwards it over the `mcp` IPC channel.
pub fn handle_stateless_jsonrpc(req: &Value) -> Option<Value> {
    let id = req.get("id").cloned().unwrap_or(Value::Null);
    let method = req.get("method").and_then(Value::as_str)?;
    match method {
        "initialize" => Some(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": {
                    "tools": {}
                },
                "serverInfo": {
                    "name": "agent-mesh",
                    "version": env!("CARGO_PKG_VERSION")
                },
                "instructions": MCP_SERVER_INSTRUCTIONS
            }
        })),
        "notifications/initialized" => Some(Value::Null),
        "ping" => Some(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {}
        })),
        "tools/list" => Some(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": static_tool_definitions()
        })),
        _ => None,
    }
}

pub fn jsonrpc_error(id: Value, code: i64, message: impl Into<String>) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": code,
            "message": message.into()
        }
    })
}

pub fn jsonrpc_tool_ok(id: Value, payload: &Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": {
            "content": [
                {
                    "type": "text",
                    "text": serde_json::to_string(payload).unwrap_or_else(|_| "{}".into())
                }
            ]
        }
    })
}
