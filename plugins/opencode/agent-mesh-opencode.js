// AgentMesh thin plugin strictly for OpenCode >= 2.1 (Phase 2, §5.3 & §7.1).
// Never exports OpenCode 1.x hooks; versions < 2.1 are reported as Unavailable(VersionMismatch).
// Uses async child-process spawning against `agent-mesh` (never blocks host event loop).
// Zero approval takeover; never throws uncaught errors into OpenCode.
import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

const BIN = process.env.AGENT_MESH_BIN || "__AGENT_MESH_BIN__";
const DATA_DIR = process.env.AGENT_MESH_DATA_DIR || path.join(os.homedir(), ".agent-mesh");
const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const SESSION_RE = /^[A-Za-z0-9._:-]{1,128}$/;
const HEARTBEAT_MS = 5_000;
const POLL_MS = 1_000;
const CLI_TIMEOUT_MS = 12_000;

function runMesh(args, stdinObj, timeoutMs = CLI_TIMEOUT_MS) {
  return new Promise((resolve) => {
    let settled = false;
    const done = (val) => {
      if (settled) return;
      settled = true;
      resolve(val);
    };
    let child;
    try {
      child = spawn(BIN, ["--data-dir", DATA_DIR, ...args], {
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
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function finishInboxWithRetry(sessionId, payload) {
  const delays = [0, 200, 600];
  for (const d of delays) {
    if (d > 0) await sleep(d);
    const res = await runMesh(["inbox-finish", "--client=opencode", `--session=${sessionId}`], payload);
    if (res && (res.ok === true || res.result_durable === true)) return;
  }
}

function hasPendingInbox(sessionId) {
  try {
    const dir = path.join(DATA_DIR, "inbox", "opencode", sessionId);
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
}

function setup(ctx) {
  if (!ctx?.event?.subscribe || !ctx?.session) return;
  const instanceId = `opencode:${process.pid}:${Date.now()}:${Math.random().toString(16).slice(2, 8)}`;
  const here = ctx.location?.directory;
  const controller = new AbortController();
  const busySessions = new Set();
  const draining = new Set();
  let stopped = false;

  const listMainSessions = async () => {
    if (!here) return [];
    const answer = await ctx.session.list({ directory: here, parentID: null, order: "desc", limit: 200 });
    const list = Array.isArray(answer) ? answer : Array.isArray(answer?.data) ? answer.data : [];
    return list.filter((item) => item && typeof item.id === "string" && !item.parentID && SESSION_RE.test(item.id));
  };

  const sendHeartbeat = async () => {
    if (stopped) return;
    const list = await listMainSessions().catch(() => []);
    const sessions = list.slice(0, 30).map((item) => {
      const time = item.time || {};
      const busy = busySessions.has(item.id) || Number(time.busy) > Number(time.idle || 0);
      return {
        session_id: item.id,
        state: busy ? { kind: "running" } : { kind: "idle" },
        project_key: item.location?.directory || here || null,
        title: typeof item.title === "string" ? item.title : null,
        can_steer: false,
        can_receive: !item.revert,
        updated_at_ms: Number(time.updated || time.idle || time.busy || Date.now()),
      };
    });
    await runMesh(["plugin-ipc", "--client=opencode"], {
      action: "report_presence_heartbeat",
      heartbeat: {
        client: "opencode",
        host_instance_id: instanceId,
        // P0-1a: Never invent a fallback version; send `null` if host omits `ctx.version`.
        client_version: typeof ctx.version === "string" ? ctx.version : null,
        plugin_version: "0.1.0",
        host_kind: "opencode2",
        can_steer: false,
        can_start_session: false,
        // Honest Unknown until read-only watch events are verified inside real OpenCode 2.x host (P0-1c).
        watch_approval_supported: null,
        watch_question_supported: null,
        watch_completion_supported: null,
        superseded_session_ids: [],
        sessions,
      },
    });
  };

  const drainInbox = async () => {
    if (stopped) return;
    const list = await listMainSessions().catch(() => []);
    for (const item of list) {
      const sid = item.id;
      // P2: Do NOT skip busy sessions — OpenCode 2 `delivery: "queue"` supports queuing behind running turns!
      if (draining.has(sid) || !hasPendingInbox(sid)) continue;
      draining.add(sid);
      try {
        const info = await ctx.session.get({ sessionID: sid }).catch(() => null);
        if (!info || info.parentID || info.revert || (here && info.location?.directory !== here)) continue;

        const claim = await runMesh([
          "inbox-claim",
          "--client=opencode",
          `--session=${sid}`,
          `--holder-pid=${process.pid}`,
        ]);
        if (!claim || claim.ok !== true) continue;

        let state = "queued";
        let reason = null;
        try {
          await ctx.session.prompt({
            sessionID: sid,
            text: claim.framed_prompt,
            metadata: { agentMesh: { msgId: claim.msg_id } },
            delivery: "queue",
          });
          busySessions.add(sid);
          state = "queued";
        } catch {
          // P1-3 + P2: Host exception after possible acceptance MUST be `uncertain` with fixed reason!
          state = "uncertain";
          reason = "opencode_host_exception";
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

  // Subscribe to OpenCode >= 2.1 execution lifecycle events (§7.1).
  (async () => {
    const types = [
      "session.execution.started",
      "session.execution.succeeded",
      "session.execution.failed",
      "session.execution.interrupted",
      "session.deleted",
    ];
    for await (const event of ctx.event.subscribe({ types, signal: controller.signal })) {
      try {
        const sid = event?.data?.sessionID;
        if (typeof sid !== "string" || !SESSION_RE.test(sid)) continue;
        const at = Number(event?.created || Date.now());
        if (event.type === "session.execution.started") {
          busySessions.add(sid);
          continue;
        }
        if (event.type === "session.deleted") {
          busySessions.delete(sid);
          await runMesh(["plugin-ipc", "--client=opencode"], {
            action: "clear_watch_waits",
            session_id: sid,
          });
          continue;
        }
        busySessions.delete(sid);
        // §7.1 Priority 1: `reason === "shutdown"` ALWAYS silent-clears (never false Done/Error!).
        if (event?.data?.reason === "shutdown" || event.type === "session.execution.interrupted") {
          await runMesh(["plugin-ipc", "--client=opencode"], {
            action: "clear_watch_waits",
            session_id: sid,
          });
          continue;
        }
        const info = await ctx.session.get({ sessionID: sid }).catch(() => null);
        if (!info || info.parentID || (here && info.location?.directory !== here)) continue;

        const turnId = String(event?.data?.turnID || event?.data?.executionID || at);
        if (event.type === "session.execution.failed") {
          await runMesh(["plugin-ipc", "--client=opencode"], {
            action: "report_watch_event",
            event: {
              host: "local",
              host_label: "Local",
              client: "opencode",
              session_id: sid,
              turn_id: turnId,
              interaction_id: `turn_end:${turnId}`,
              kind: { kind: "task_error" },
              source: "native_read_only",
              project_key: info.location?.directory || here || null,
              event_ts_ms: at,
            },
          });
        } else if (event.type === "session.execution.succeeded") {
          const messages = await ctx.session.context({ sessionID: sid }).catch(() => []);
          const last = Array.isArray(messages) ? messages.at(-1) : null;
          if (last && last.type === "assistant" && !last.error && last.finish === "stop") {
            await runMesh(["plugin-ipc", "--client=opencode"], {
              action: "report_watch_event",
              event: {
                host: "local",
                host_label: "Local",
                client: "opencode",
                session_id: sid,
                turn_id: turnId,
                interaction_id: `turn_end:${turnId}`,
                kind: { kind: "task_done" },
                source: "native_read_only",
                project_key: info.location?.directory || here || null,
                event_ts_ms: at,
              },
            });
          }
        }
      } catch {
        // Never interrupt OpenCode.
      }
    }
  })().catch(() => {});

  sendHeartbeat().catch(() => {});
  const hbTimer = setInterval(() => sendHeartbeat().catch(() => {}), HEARTBEAT_MS);
  hbTimer.unref?.();
  const pollTimer = setInterval(() => drainInbox().catch(() => {}), POLL_MS);
  pollTimer.unref?.();

  return () => {
    stopped = true;
    controller.abort();
    clearInterval(hbTimer);
    clearInterval(pollTimer);
    runMesh(
      ["plugin-ipc", "--client=opencode"],
      {
        action: "unregister_presence",
        host_instance_id: instanceId,
      },
      2_000,
    ).catch(() => {});
  };
}

export default { id: "agent-mesh", setup };
