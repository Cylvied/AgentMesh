// AgentMesh thin plugin for Claude Code >= 2.1 (Phase 2, §5.3 & §7.1).
// Real Claude Code hooks modules run inside a strict static-compiled sandbox:
// - Only `"claude-code"` type imports (zero `node:*` imports).
// - Every `$` capability MUST be spelled directly as `$.noun.event(...)` at the call site
//   (no optional chaining on `$` and never passing `$` as a function parameter).
// Communicates solely through `~/.agent-mesh/inbox/claude/` (`0700` daemon-owned dirs).
// Zero approval takeover; never throws uncaught errors into Claude Code.
import type { Register } from "claude-code";

const DEFAULT_DATA_DIR = "__AGENT_MESH_DATA_DIR__";
const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const HEARTBEAT_MS = 5_000;
const POLL_MS = 1_000;

function joinPath(...parts: string[]): string {
  return parts
    .filter((p) => p.length > 0)
    .map((p, idx) => (idx === 0 ? p.replace(/[\\/]+$/, "") : p.replace(/^[\\/]+|[\\/]+$/g, "")))
    .join("/");
}

function classifyReason(reason: unknown, isAborted?: unknown): "task_done" | "task_error" | "silent" | "unknown" {
  if (isAborted === true) return "silent";
  const r = typeof reason === "string" ? reason.toLowerCase() : "";
  if (r === "" || r === "answer" || r === "answered" || r === "completed" || r === "end_turn") return "task_done";
  if (r === "error" || r === "api_error" || r === "failed") return "task_error";
  if (r === "interrupted" || r === "cancelled" || r === "canceled" || r === "aborted" || r === "refused") return "silent";
  return "unknown";
}

export const register: Register = (on) => {
  const instanceId = `claude:${Math.random().toString(16).slice(2, 10)}`;
  const seenSessionIds = new Set<string>();
  let dataDir = "";
  let currentSessionId = "";
  let clientVersion = "";
  let interactiveSurface: boolean | null = null;
  let isRunning = false;
  let polling = false;
  let stopped = false;
  let hbHandle: { cancel: () => void } | undefined;
  let pollHandle: { cancel: () => void } | undefined;
  let triggerDrain: (() => void) | undefined;

  const trackSession = (sessionId: string): string[] => {
    if (currentSessionId && currentSessionId !== sessionId) {
      seenSessionIds.add(currentSessionId);
    }
    currentSessionId = sessionId;
    return [...seenSessionIds].filter((id) => id !== sessionId);
  };

  try {
    on("turn.start", async ($, e, next) => {
      if ((e as { agentId?: unknown }).agentId === undefined) {
        isRunning = true;
        try {
          const sid = await $.session.id();
          if (sid && dataDir) {
            const presenceDir = joinPath(dataDir, "inbox", "claude", "_presence");
            if (await $.fs.exists(presenceDir)) {
              const superseded = trackSession(sid);
              await $.fs.write(
                joinPath(presenceDir, `${sid}.json`),
                JSON.stringify({
                  host_instance_id: instanceId,
                  session_id: sid,
                  ended: false,
                  client_version: clientVersion || null,
                  state: { kind: "running" },
                  project_key: null,
                  superseded_session_ids: superseded,
                  updated_at_ms: await $.clock.now(),
                }),
              );
            }
          }
        } catch {}
      }
      return next(e);
    });

    on("turn.complete", async ($, e, next) => {
      const ev = e as {
        agentId?: unknown;
        turnId?: unknown;
        promptId?: unknown;
        reason?: unknown;
        stopReason?: unknown;
        isAborted?: unknown;
        error?: unknown;
      };
      if (ev.agentId === undefined) {
        isRunning = false;
        try {
          const sid = (await $.session.id()) || currentSessionId;
          const now = await $.clock.now();
          const turnId = String(ev.turnId ?? ev.promptId ?? now);
          const cls = classifyReason(
            ev.reason ?? ev.stopReason ?? (ev.error ? "error" : "answer"),
            ev.isAborted,
          );
          if (sid && dataDir) {
            const eventsDir = joinPath(dataDir, "inbox", "claude", "_events");
            if (await $.fs.exists(eventsDir)) {
              const fileName = `${now}-${Math.random().toString(16).slice(2, 10)}.json`;
              if (cls === "silent") {
                await $.fs.write(
                  joinPath(eventsDir, fileName),
                  JSON.stringify({
                    action: "clear_watch_waits",
                    session_id: sid,
                    event_ts_ms: now,
                  }),
                );
              } else if (cls === "task_done" || cls === "task_error") {
                await $.fs.write(
                  joinPath(eventsDir, fileName),
                  JSON.stringify({
                    action: "report_watch_event",
                    session_id: sid,
                    turn_id: turnId,
                    kind: cls,
                    interactive_surface: interactiveSurface,
                    event_ts_ms: now,
                  }),
                );
              }
            }
            const presenceDir = joinPath(dataDir, "inbox", "claude", "_presence");
            if (await $.fs.exists(presenceDir)) {
              const superseded = trackSession(sid);
              await $.fs.write(
                joinPath(presenceDir, `${sid}.json`),
                JSON.stringify({
                  host_instance_id: instanceId,
                  session_id: sid,
                  ended: false,
                  client_version: clientVersion || null,
                  state: { kind: "idle" },
                  project_key: null,
                  superseded_session_ids: superseded,
                  updated_at_ms: now,
                }),
              );
            }
          }
          triggerDrain?.();
        } catch {}
      }
      return next(e);
    });
  } catch {
    // Older Claude builds without turn hooks still support session.start / session.end.
  }

  on("session.start", async ($, e, next) => {
    const started = next(e);

    const resolveDataDir = async (): Promise<string> => {
      try {
        const envDir = await $.env.get("AGENT_MESH_DATA_DIR");
        if (typeof envDir === "string" && envDir.trim().length > 0) return envDir.trim();
      } catch {}
      if (DEFAULT_DATA_DIR && DEFAULT_DATA_DIR !== "__AGENT_MESH_DATA_DIR__") {
        return DEFAULT_DATA_DIR;
      }
      try {
        const home = (await $.env.get("HOME")) || (await $.env.get("USERPROFILE"));
        if (typeof home === "string" && home.trim().length > 0) {
          return joinPath(home.trim(), ".agent-mesh");
        }
      } catch {}
      return ".agent-mesh";
    };

    const writePresence = async (sid: string) => {
      if (!sid || !dataDir || stopped) return;
      try {
        const presenceDir = joinPath(dataDir, "inbox", "claude", "_presence");
        if (!(await $.fs.exists(presenceDir))) return;
        const superseded = trackSession(sid);
        await $.fs.write(
          joinPath(presenceDir, `${sid}.json`),
          JSON.stringify({
            host_instance_id: instanceId,
            session_id: sid,
            ended: false,
            client_version: clientVersion || null,
            state: isRunning ? { kind: "running" } : { kind: "idle" },
            project_key: null,
            superseded_session_ids: superseded,
            updated_at_ms: await $.clock.now(),
          }),
        );
      } catch {}
    };

    const drain = async () => {
      if (polling || stopped || !dataDir) return;
      polling = true;
      try {
        const id = await $.session.id();
        if (typeof id !== "string" || !id) return;
        if (id !== currentSessionId) await writePresence(id);

        const sessionDir = joinPath(dataDir, "inbox", "claude", id);
        if (!(await $.fs.exists(sessionDir))) return;
        const entries = await $.fs.list(sessionDir);
        if (!Array.isArray(entries)) return;

        const pending: Array<{ msgId: string; msg: Record<string, unknown> }> = [];
        for (const entry of entries) {
          if (!entry || entry.kind !== "file" || typeof entry.name !== "string") continue;
          const name = entry.name;
          if (!name.endsWith(".json") || name.endsWith(".result.json")) continue;
          const stem = name.slice(0, -5);
          if (!UUID_RE.test(stem)) continue;
          if (await $.fs.exists(joinPath(sessionDir, `${stem}.result.json`))) continue;
          if (await $.fs.exists(joinPath(sessionDir, `${stem}.claim`))) continue;
          if (await $.fs.exists(joinPath(sessionDir, `${stem}.dispatching`))) continue;
          try {
            const raw = await $.fs.read(joinPath(sessionDir, name));
            const msg = JSON.parse(raw) as Record<string, unknown>;
            if (msg && msg.msg_id === stem && typeof msg.framed_prompt === "string") {
              pending.push({ msgId: stem, msg });
            }
          } catch {}
        }
        if (pending.length === 0) return;

        pending.sort(
          (a, b) =>
            Number(a.msg.created_at_ms || 0) - Number(b.msg.created_at_ms || 0) ||
            a.msgId.localeCompare(b.msgId),
        );

        for (const item of pending) {
          const now = await $.clock.now();
          const msg = item.msg;
          const claimId = `claude-file-${now}-${Math.random().toString(16).slice(2, 8)}`;
          const resultPath = joinPath(sessionDir, `${item.msgId}.result.json`);
          const dispPath = joinPath(sessionDir, `${item.msgId}.dispatching`);

          if (typeof msg.expires_at_ms === "number" && now >= msg.expires_at_ms) {
            await $.fs.write(
              resultPath,
              JSON.stringify({
                from_host: String(msg.from_host || "local"),
                msg_id: item.msgId,
                permit_id: null,
                claim_id: claimId,
                state: "expired",
                reason: "expired_before_dispatch",
                turn_id: null,
                finished_at_ms: now,
              }),
            );
            continue;
          }

          // Fail-Closed PauseGate verification against `runtime-state.json` (§5.3 & §6.3)!
          let rt: Record<string, unknown> | null = null;
          try {
            const rtPath = joinPath(dataDir, "runtime-state.json");
            if (await $.fs.exists(rtPath)) {
              rt = JSON.parse(await $.fs.read(rtPath)) as Record<string, unknown>;
            }
          } catch {
            rt = null;
          }
          if (!rt || typeof rt.paused !== "boolean" || typeof rt.pause_epoch !== "number") {
            await $.fs.write(
              resultPath,
              JSON.stringify({
                from_host: String(msg.from_host || "local"),
                msg_id: item.msgId,
                permit_id: null,
                claim_id: claimId,
                state: "refused",
                reason: "runtime_state_missing",
                turn_id: null,
                finished_at_ms: now,
              }),
            );
            continue;
          }
          if (rt.paused || (typeof msg.pause_epoch === "number" && rt.pause_epoch !== msg.pause_epoch)) {
            await $.fs.write(
              resultPath,
              JSON.stringify({
                from_host: String(msg.from_host || "local"),
                msg_id: item.msgId,
                permit_id: null,
                claim_id: claimId,
                state: "refused",
                reason: rt.paused ? "paused" : "pause_epoch_mismatch",
                turn_id: null,
                finished_at_ms: now,
              }),
            );
            continue;
          }

          // Hold while a turn is actively running so we never disrupt an active turn.
          if (isRunning) return;

          // Dekker mutual-exclusion protocol (write-first, then re-check) against daemon timeout withdrawal:
          // 1. Write durable `.dispatching` FIRST.
          await $.fs.write(
            dispPath,
            JSON.stringify({
              claim_id: claimId,
              from_host: String(msg.from_host || "local"),
              msg_id: item.msgId,
              permit_id: "claude-file-channel",
              started_at_ms: now,
            }),
          );

          // 2. Re-check daemon withdrawal `.claim` AND `runtime-state.json` AFTER `.dispatching` is durable!
          // If the daemon already published `.claim` (or paused), abort BEFORE `$.prompt.submit`!
          if (await $.fs.exists(joinPath(sessionDir, `${item.msgId}.claim`))) {
            await $.fs.write(
              resultPath,
              JSON.stringify({
                from_host: String(msg.from_host || "local"),
                msg_id: item.msgId,
                permit_id: null,
                claim_id: claimId,
                state: "refused",
                reason: "withdrawn_before_submit",
                turn_id: null,
                finished_at_ms: await $.clock.now(),
              }),
            );
            continue;
          }
          try {
            const rtCheck = JSON.parse(await $.fs.read(joinPath(dataDir, "runtime-state.json"))) as Record<string, unknown>;
            if (
              !rtCheck ||
              rtCheck.paused !== false ||
              (typeof msg.pause_epoch === "number" && rtCheck.pause_epoch !== msg.pause_epoch)
            ) {
              await $.fs.write(
                resultPath,
                JSON.stringify({
                  from_host: String(msg.from_host || "local"),
                  msg_id: item.msgId,
                  permit_id: null,
                  claim_id: claimId,
                  state: "refused",
                  reason: "paused",
                  turn_id: null,
                  finished_at_ms: await $.clock.now(),
                }),
              );
              continue;
            }
          } catch {
            await $.fs.write(
              resultPath,
              JSON.stringify({
                from_host: String(msg.from_host || "local"),
                msg_id: item.msgId,
                permit_id: null,
                claim_id: claimId,
                state: "refused",
                reason: "runtime_state_missing",
                turn_id: null,
                finished_at_ms: await $.clock.now(),
              }),
            );
            continue;
          }

          let state = "queued";
          let reason: string | null = null;
          let turnId: string | null = null;
          try {
            const res = await $.prompt.submit({ text: String(msg.framed_prompt) });
            if (res && (res as { drop?: unknown }).drop !== undefined) {
              state = "refused";
              reason = "claude_prompt_dropped";
            } else {
              if (res && typeof (res as { promptId?: unknown }).promptId === "string") {
                turnId = (res as { promptId: string }).promptId;
              }
              state = "queued";
            }
          } catch {
            // P1-3 + P2: Host exception MUST be `uncertain` with fixed allowlisted reason!
            state = "uncertain";
            reason = "claude_host_exception";
          }

          await $.fs.write(
            resultPath,
            JSON.stringify({
              from_host: String(msg.from_host || "local"),
              msg_id: item.msgId,
              permit_id: "claude-file-channel",
              claim_id: claimId,
              state,
              reason,
              turn_id: turnId,
              finished_at_ms: await $.clock.now(),
            }),
          );
          break;
        }
      } catch {
        // Never throw into Claude Code.
      } finally {
        polling = false;
      }
    };

    try {
      dataDir = await resolveDataDir();
      try {
        const ver = await $.session.version();
        if (typeof ver?.version === "string") clientVersion = ver.version;
      } catch {}
      try {
        // Conservative headless detection (PR #5 P2-5): only mark `interactive_surface = false`
        // when positive headless print/SDK evidence is present, never guessing from an empty
        // `surfaces()` list that Claude Desktop app sessions might also report.
        const entry = await $.env.get("CLAUDE_CODE_ENTRYPOINT");
        if (typeof entry === "string" && (entry === "sdk-cli" || entry === "print")) {
          interactiveSurface = false;
        } else {
          const surfaces = await $.session.surfaces();
          if (Array.isArray(surfaces) && surfaces.length > 0) {
            interactiveSurface = true;
          }
        }
      } catch {}
      const sid = await $.session.id();
      if (typeof sid === "string" && sid) await writePresence(sid);

      triggerDrain = () => {
        void drain();
      };
      hbHandle = $.clock.every(HEARTBEAT_MS, () => {
        void (async () => {
          try {
            const id = await $.session.id();
            if (typeof id === "string" && id) await writePresence(id);
          } catch {}
        })();
      });
      pollHandle = $.clock.every(POLL_MS, () => {
        void drain();
      });
    } catch {}

    return started;
  });

  on("session.end", async ($, e, next) => {
    stopped = true;
    triggerDrain = undefined;
    try {
      hbHandle?.cancel();
      pollHandle?.cancel();
      const sid =
        typeof (e as { sessionId?: unknown }).sessionId === "string"
          ? (e as { sessionId: string }).sessionId
          : currentSessionId;
      if (sid && dataDir) {
        const presenceDir = joinPath(dataDir, "inbox", "claude", "_presence");
        if (await $.fs.exists(presenceDir)) {
          await $.fs.write(
            joinPath(presenceDir, `${sid}.json`),
            JSON.stringify({
              host_instance_id: instanceId,
              session_id: sid,
              ended: true,
              updated_at_ms: await $.clock.now(),
            }),
          );
        }
      }
    } catch {}
    return next(e);
  });
};
