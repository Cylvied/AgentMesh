// AgentMesh thin Cordis plugin for DeepSeek Harness (`dsh`) (Phase 2, §5.3 & §7.1).
// Uses ONLY Node built-in modules (`node:*`) and async child-process spawning against `agent-mesh`
// (never blocks host event loop or approval UI).
// STRICTLY READ-ONLY FOR APPROVALS & QUESTIONS: always returns `next()` untouched.
// All timers and non-AgentMesh hooks swallow internal errors so the host is never destabilized;
// only caller-bound `mcp__agent-mesh__*` tool invocations fail closed if call-note registration fails.
import { spawn } from "node:child_process";
import crypto from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

export const name = "agent-mesh";
export const inject = ["agents"];

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const SESSION_RE = /^[A-Za-z0-9._:-]{1,128}$/;
const MCP_PREFIX = "mcp__agent-mesh__";
const CALLER_BOUND_TOOLS = new Set([
  "mcp__agent-mesh__mesh_send",
  "mcp__agent-mesh__mesh_reply",
  "mcp__agent-mesh__mesh_get_replies",
  "mcp__agent-mesh__mesh_start_session",
  "mcp__agent-mesh__mesh_status",
]);
const HEARTBEAT_MS = 5_000;
const POLL_MS = 1_000;
const TRANSITION_MS = 250;
const CLI_TIMEOUT_MS = 12_000;

function canonicalizeValue(v) {
  if (v === null || typeof v !== "object") return v;
  if (Array.isArray(v)) return v.map(canonicalizeValue);
  const sorted = {};
  for (const k of Object.keys(v).sort()) {
    if (v[k] !== undefined) sorted[k] = canonicalizeValue(v[k]);
  }
  return sorted;
}

function canonicalJson(v) {
  return JSON.stringify(canonicalizeValue(v ?? {}));
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export function apply(ctx, config = {}) {
  const bin =
    (typeof config?.binary === "string" && config.binary) ||
    process.env.AGENT_MESH_BIN ||
    "__AGENT_MESH_BIN__";
  const dataDir =
    (typeof config?.dataDir === "string" && config.dataDir) ||
    process.env.AGENT_MESH_DATA_DIR ||
    path.join(os.homedir(), ".agent-mesh");

  const plugin = start(ctx, { bin, dataDir });
  ctx.effect(() => () => plugin.stop());
}

export function start(ctx, { bin, dataDir }) {
  const instanceId = `dsh:${process.pid}:${Date.now()}`;
  const inDesktop = process.argv.some((a) => /dsh-desktop-host[\\/]lib[\\/]index\.js$/.test(String(a)));
  const timers = new Set();
  const activeTurns = new Map();
  const draining = new Set();
  let stopped = false;
  let approvalHooked = false;
  let questionHooked = false;

  const quietly = (fn) => {
    try {
      const r = fn();
      if (r && typeof r.then === "function") r.then(undefined, () => {});
    } catch {}
  };

  const service = (key) => {
    try {
      return ctx.get?.(key) ?? ctx[key];
    } catch {
      return undefined;
    }
  };

  const runMesh = (args, stdinObj, timeoutMs = CLI_TIMEOUT_MS) =>
    new Promise((resolve) => {
      let settled = false;
      const done = (val) => {
        if (settled) return;
        settled = true;
        resolve(val);
      };
      let child;
      try {
        child = spawn(bin, ["--data-dir", dataDir, ...args], {
          stdio: ["pipe", "pipe", "ignore"],
          windowsHide: true,
        });
      } catch {
        return done(null);
      }
      let out = "";
      const timer = setTimeout(() => {
        try {
          child.kill();
        } catch {}
        done(null);
      }, timeoutMs);
      if (typeof timer.unref === "function") timer.unref();
      child.stdout?.on("data", (chunk) => {
        if (out.length < 262_144) out += chunk.toString("utf8");
      });
      child.on("error", () => {
        clearTimeout(timer);
        done(null);
      });
      child.on("close", () => {
        clearTimeout(timer);
        if (!out) return done(null);
        try {
          done(JSON.parse(out));
        } catch {
          done(null);
        }
      });
      try {
        if (stdinObj === undefined) child.stdin?.end();
        else child.stdin?.end(JSON.stringify(stdinObj));
      } catch {}
    });

  const finishInboxWithRetry = async (sessionId, payload) => {
    const delays = [0, 200, 600];
    for (const d of delays) {
      if (d > 0) await sleep(d);
      const res = await runMesh(["inbox-finish", "--client=dsh", `--session=${sessionId}`], payload);
      if (res && (res.ok === true || res.result_durable === true)) return;
    }
  };

  const isRoot = (agent) =>
    Boolean(agent && typeof agent.id === "string" && !agent.parentId && SESSION_RE.test(agent.id));
  const listRoots = () => {
    try {
      const list = service("agents")?.list?.();
      return Array.isArray(list) ? list.filter(isRoot) : [];
    } catch {
      return [];
    }
  };

  const currentTurnId = (agent) => {
    const rt = agent?.runningTurn ?? agent?.currentTurn;
    if (!rt) return undefined;
    return typeof rt === "string" ? rt : typeof rt.id === "string" ? rt.id : "active";
  };

  const hasPendingInbox = (sessionId) => {
    try {
      const dir = path.join(dataDir, "inbox", "dsh", sessionId);
      for (const entry of fs.readdirSync(dir)) {
        if (!entry.endsWith(".json") || entry.endsWith(".result.json")) continue;
        const stem = entry.slice(0, -5);
        if (!UUID_RE.test(stem)) continue;
        // Round 2 P2-b: skip withdrawn or already-claimed messages too!
        if (fs.existsSync(path.join(dir, `${stem}.result.json`))) continue;
        if (fs.existsSync(path.join(dir, `${stem}.claim`))) continue;
        return true;
      }
    } catch {}
    return false;
  };

  const sendHeartbeat = async () => {
    if (stopped) return;
    const roots = listRoots();
    const sessions = roots.map((agent) => {
      const running = currentTurnId(agent) !== undefined;
      return {
        session_id: agent.id,
        state: running ? { kind: "running" } : { kind: "idle" },
        project_key: typeof agent.cwd === "string" ? agent.cwd : null,
        title: typeof agent.title === "string" ? agent.title : null,
        can_steer: false,
        can_receive: true,
        updated_at_ms: Date.now(),
      };
    });
    await runMesh(["plugin-ipc", "--client=dsh"], {
      action: "report_presence_heartbeat",
      heartbeat: {
        client: "dsh",
        host_instance_id: instanceId,
        client_version: null,
        plugin_version: "0.1.0",
        host_kind: inDesktop ? "desktop" : "cli",
        can_steer: false,
        can_start_session: false,
        // Honest reporting (P0-1c): approval/question only true after ctx.on succeeds;
        // completion stays Unknown (`null`) until in-host turn-end fields are empirically verified.
        watch_approval_supported: approvalHooked ? true : null,
        watch_question_supported: questionHooked ? true : null,
        watch_completion_supported: null,
        superseded_session_ids: [],
        sessions,
      },
    });
  };

  const emitWatchEvent = (sessionId, turnId, interactionId, kind) => {
    if (stopped || !SESSION_RE.test(sessionId)) return;
    quietly(() =>
      runMesh(["plugin-ipc", "--client=dsh"], {
        action: "report_watch_event",
        event: {
          host: "local",
          host_label: "Local",
          client: "dsh",
          session_id: sessionId,
          turn_id: turnId,
          interaction_id: interactionId,
          kind,
          source: "native_read_only",
          project_key: null,
          event_ts_ms: Date.now(),
        },
      }),
    );
  };

  const clearWatch = (sessionId, interactionId) => {
    if (stopped || !SESSION_RE.test(sessionId)) return;
    quietly(() =>
      runMesh(["plugin-ipc", "--client=dsh"], {
        action: "clear_watch_waits",
        session_id: sessionId,
        ...(interactionId ? { interaction_id: interactionId } : {}),
      }),
    );
  };

  // STRICTLY READ-ONLY passthrough observers: never answer, never abort, never block `next()`!
  const observeInteractive = (kindTag, prefix, request, next) => {
    const agent = request?.agent;
    if (!stopped && isRoot(agent)) {
      const sid = agent.id;
      const askId =
        typeof request?.callId === "string" && request.callId.trim()
          ? request.callId.trim()
          : crypto.randomUUID();
      const interactionId = `${prefix}:${askId}`;
      const turnId = currentTurnId(agent) || `turn:${Date.now()}`;
      const kind =
        kindTag === "approval"
          ? { kind: "approval_required", detail: "permission" }
          : { kind: "question_required" };
      emitWatchEvent(sid, turnId, interactionId, kind);

      const clearOnce = (() => {
        let cleared = false;
        return () => {
          if (cleared) return;
          cleared = true;
          clearWatch(sid, interactionId);
        };
      })();

      request?.signal?.addEventListener?.("abort", clearOnce, { once: true });
      const result = Promise.resolve().then(next);
      result.then(
        () => clearOnce(),
        () => clearOnce(),
      );
      return result;
    }
    return next();
  };

  const first = { prepend: true };
  try {
    ctx.on("approval/request", (request, next) => observeInteractive("approval", "dsh_approval", request, next), first);
    approvalHooked = true;
  } catch {}
  try {
    ctx.on("user-questions/request", (request, next) => observeInteractive("question", "dsh_q", request, next), first);
    questionHooked = true;
  } catch {}

  // Active MCP tool call correlation (`F05`, P0-2):
  // - Non-AgentMesh tools and `mesh_list_sessions` pass straight through untouched.
  // - Caller-bound `mcp__agent-mesh__*` tools await canonical sorted-key `args_hash` + `host_pid`
  //   registration BEFORE `next()`, failing closed if daemon registration fails so no other session's
  //   note can ever be matched by mistake.
  ctx.on("tools/execute", async (exec, next) => {
    const toolName =
      typeof exec?.toolName === "string"
        ? exec.toolName
        : typeof exec?.name === "string"
          ? exec.name
          : "";
    if (!toolName.startsWith(MCP_PREFIX) || !CALLER_BOUND_TOOLS.has(toolName)) {
      return next();
    }
    const callId = typeof exec?.callId === "string" ? exec.callId : "";
    const agent = exec?.agent;
    if (!callId || !isRoot(agent)) {
      throw new Error("CALLER_UNIDENTIFIED: missing root dsh agent or callId for agent-mesh tool");
    }
    const rawArgs = canonicalJson(exec?.arguments ?? exec?.input ?? {});
    const argsHash = crypto.createHash("sha256").update(rawArgs).digest("hex");
    const noted = await runMesh(["plugin-ipc", "--client=dsh"], {
      action: "report_call_note",
      note: {
        host_instance_id: instanceId,
        host_pid: process.pid,
        call_id: callId,
        agent_id: agent.id,
        tool_name: toolName,
        args_hash: argsHash,
        ts_ms: Date.now(),
      },
    });
    if (!noted || noted.ok !== true) {
      throw new Error("CALLER_UNIDENTIFIED: failed to register dsh call note with agent-mesh daemon");
    }
    try {
      return await next();
    } finally {
      quietly(() =>
        runMesh(["plugin-ipc", "--client=dsh"], {
          action: "clear_call_note",
          call_id: callId,
        }),
      );
    }
  });

  ctx.on("agent/created", (event) => {
    quietly(() => {
      if (isRoot(event?.agent)) return sendHeartbeat();
    });
  });

  ctx.on("agent/disposed", (event) => {
    quietly(() => {
      const sid = event?.agent?.id;
      if (typeof sid === "string" && SESSION_RE.test(sid)) {
        activeTurns.delete(sid);
        clearWatch(sid, undefined);
      }
      return sendHeartbeat();
    });
  });

  const pollTransitions = () => {
    if (stopped) return;
    for (const agent of listRoots()) {
      const prev = activeTurns.get(agent.id);
      const cur = currentTurnId(agent);
      if (prev !== undefined && cur === undefined) {
        activeTurns.delete(agent.id);
        const stopReason = String(agent?.lastTurnStatus ?? agent?.lastStopReason ?? "completed").toLowerCase();
        if (
          stopReason === "cancelled" ||
          stopReason === "canceled" ||
          stopReason === "aborted" ||
          stopReason === "interrupted"
        ) {
          clearWatch(agent.id, undefined);
        } else if (stopReason === "error" || stopReason === "failed") {
          emitWatchEvent(agent.id, prev, `turn_end:${prev}`, { kind: "task_error" });
        } else {
          emitWatchEvent(agent.id, prev, `turn_end:${prev}`, { kind: "task_done" });
        }
      } else if (cur !== undefined) {
        activeTurns.set(agent.id, cur);
      }
    }
  };

  const pollInbox = async () => {
    if (stopped) return;
    const controller = service("sessionController");
    if (typeof controller?.prompt !== "function") return;
    for (const agent of listRoots()) {
      const sid = agent.id;
      if (draining.has(sid) || !hasPendingInbox(sid)) continue;
      draining.add(sid);
      try {
        const claim = await runMesh([
          "inbox-claim",
          "--client=dsh",
          `--session=${sid}`,
          `--holder-pid=${process.pid}`,
        ]);
        if (!claim || claim.ok !== true) continue;
        let state = "queued";
        let reason = null;
        try {
          const result = await controller.prompt(
            {
              requestId: String(claim.msg_id),
              sessionId: sid,
              mode: "queue",
              content: [{ type: "text", text: claim.framed_prompt }],
            },
            new AbortController().signal,
          );
          if (result?.accepted === false) {
            state = "refused";
            reason = "dsh_prompt_refused";
          } else {
            state = "queued";
          }
        } catch {
          // P1-3 + P2: Host exception after possible acceptance MUST be `uncertain` with fixed reason!
          state = "uncertain";
          reason = "dsh_host_exception";
        }
        await finishInboxWithRetry(sid, {
          claim_id: claim.claim_id,
          permit_id: claim.permit_id,
          from_host: claim.from_host,
          msg_id: claim.msg_id,
          state,
          reason,
          turn_id: null,
        });
      } finally {
        draining.delete(sid);
      }
    }
  };

  const every = (ms, fn) => {
    const t = setInterval(() => quietly(fn), ms);
    t.unref?.();
    timers.add(t);
    return t;
  };

  quietly(sendHeartbeat);
  every(HEARTBEAT_MS, sendHeartbeat);
  every(TRANSITION_MS, pollTransitions);
  every(POLL_MS, pollInbox);

  return {
    stop() {
      if (stopped) return;
      stopped = true;
      for (const t of timers) clearInterval(t);
      timers.clear();
      quietly(() =>
        runMesh(
          ["plugin-ipc", "--client=dsh"],
          {
            action: "unregister_presence",
            host_instance_id: instanceId,
          },
          2_000,
        ),
      );
    },
  };
}
