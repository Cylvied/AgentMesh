# AgentMesh

> **Single-binary cross-host Rust communication core, minimalist native status bar, and notify-only Bark watch for AI coding agents.**
>
> 单个跨平台 Rust 二进制，连接 macOS、Windows 与本机内的多款 AI 编程 Agent（Antigravity、Codex、Claude Code、`dsh`、OpenCode `>= 2.1`）：极简跨机通信核 + 零 WebView 原生状态栏 + 脱敏只提醒不接管的 Bark 通知。

---

## Why AgentMesh?

当你同时在 **macOS 与 Windows** 多台机器、多个 AI 编程客户端之间协作时，往往会遇到三个痛点：

1. **客户端各自为战**：Antigravity、Codex、Claude Code、`dsh`、OpenCode 之间无法跨客户端/跨主机协作传话或等待回信。
2. **重型面板开销大**：Electron / WebView 监控面板常驻内存高、跨端依赖复杂、列表里堆满历史归档会话。
3. **提醒噪点多或越权危险**：要么错过审批/提问干等半天，要么被自动审批、Agent 间内部对话和无头子进程刷屏；更有工具试图接管审批、放宽沙盒或把敏感路径/命令正文发到公网推送服务。

**AgentMesh** 用一个原生 Rust 单二进制（`agent-mesh`）把通信核、极简原生托盘与脱敏提醒合而为一：

- **极简原生托盘（Zero WebView）**：基于 `tray-icon` + `muda`，macOS 使用自适应浅/深色状态栏的极简 3 节点单色模板图标，面板只按主机逐行展示当前在线 Agent（不堆叠历史/归档会话），原生监听 AppKit `NSMenu` 追踪状态避免悬停刷新闪退。
- **确定性跨主机通信（Tailscale Direct & DERP）**：支持 Tailscale 私网直连与 DERP 中继，强制校验节点身份 + 双向 HMAC-SHA256 + ±120s 防重放窗口，通过 6 个标准 stdio MCP 工具实现跨客户端/跨机发信、回复、长轮询拾取与会话启动。
- **只提醒、不接管的脱敏 Bark 推送**：统一承接审批、提问、完成与报错提醒；标题带域加盐 SHA-256 4 位会话短标（如 `[Mac] Claude Code #e12a`），**绝不外发**原始提示词、命令、密钥或未授权路径，默认静默 Agent 间通信回合与无头子调用的常规完成通知。
- **Fail-Closed 安全边界**：严禁自动放行或接管审批；私有配置文件（`~/.agent-mesh/config.json`）在权限过宽（非 `0600` / 非当前用户独占 ACL）或符号链接逃逸时拒绝加载；本地 IPC 双向校验对端身份（macOS/Linux `getpeereid`/`SO_PEERCRED`、Windows Named Pipe 所有者 SID）。

---

## Supported Clients

能力矩阵严格遵循「实证优先、绝不伪报 `Supported`」原则：

| Client | Messaging / Wake | Watch: Approval | Watch: Question | Watch: Completion | Integration Mechanism |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Antigravity App** | Send / Receive / Wake / Start* | Supported | Supported | Supported | Global Sidecar (`agy-sidecar` + `language_server agentapi`) + RO `conversation_summaries.db` + `Stop` hook |
| **Antigravity CLI** | Send / Pickup only | Supported | Supported | Supported | RO `conversation_summaries.db` + `Stop` hook |
| **Codex** (`0.180+`) | Send / Queue / Wake / Start* | Supported | Unsupported (client) | Supported | Short-lived `codex app-server` (`thread/queue/*`) + `PermissionRequest`/`Stop` hooks + Desktop log fallback |
| **Claude Code** (`2.1+`) | Send / Receive / Steer / Pickup | Supported | Supported | Supported | Pure `$.fs` sandboxed plugin channel + hooks (`PermissionRequest` / `Notification` / `Stop`) |
| **DeepSeek Harness (`dsh`)** | Send / Receive / Pickup | Supported | Supported | Supported | Cordis thin plugin (`agent-mesh-dsh.mjs`) + stdio MCP |
| **OpenCode** (`>= 2.1`) | Send / Receive / Pickup | Unverified / Plugin-reported | Unverified / Plugin-reported | Supported | OpenCode 2.1+ thin plugin (`agent-mesh.js`) + stdio MCP |

> \* `mesh_start_session` 默认关闭（`allow_start_session: false`），需在私有配置中显式开启并配置 `allowed_folders` 白名单。

---

## Architecture

```mermaid
flowchart LR
    subgraph Local["Local Host (macOS / Windows)"]
        Clients["Antigravity / Codex / Claude / dsh / OpenCode"]
        MCP["agent-mesh mcp (stdio)"]
        Hooks["agent-mesh hook (sync <=800ms)"]
        Plugins["Sidecar & Thin Plugins"]
        Daemon["agent-mesh run / daemon"]
        Store[("SQLite WAL\n(Single Writer)")]
        Tray["Native Tray\n(tray-icon + muda)"]

        Clients <--> MCP
        Clients --> Hooks
        Clients <--> Plugins
        MCP <-->|OS-Verified IPC| Daemon
        Hooks -->|OS-Verified IPC| Daemon
        Plugins <-->|IPC / File Inbox| Daemon
        Daemon <--> Store
        Daemon -->|Immutable Snapshot| Tray
    end

    Daemon <-->|"Tailscale HTTP\n(Direct / DERP + HMAC-SHA256)"| Peer["Peer Host (agent-mesh)"]
    Daemon -->|"HTTPS POST /push\n(Allowlisted Sanitized JSON)"| Bark["Bark Notification Service"]
```

### Workspace Crates

| Crate | Responsibility |
| :--- | :--- |
| `crates/mesh-protocol` | Zero-I/O types, canonical UUIDs, bidirectional HMAC-SHA256, prompt framing, config validation |
| `crates/mesh-store` | Bundled SQLite WAL (`>= 3.53`) dedicated single-writer thread, idempotent ledger, hop-budget escrow, external RO readers |
| `crates/mesh-platform` | Sole OS isolation layer (`src/os/{unix,windows}`): private permissions, atomic hardlink locks, authenticated IPC, single-instance lock, process birth identity, Tailscale verification, Windows Job Object |
| `crates/mesh-watch` | Single-authoritative-source notification kernel, source-switch baseline freeze, priority queue, anti-spam filters, redacted Bark HTTPS POST notifier |
| `crates/mesh-core` | `PauseGate`, two-phase mailbox engine, deterministic 6-step router, Tailscale HTTP server/client, MCP JSON-RPC 2.0 server, client adapters |
| `crates/mesh-app` | Single `agent-mesh` binary: CLI, pure-sync `<= 800ms` `hook`, `agy-sidecar`, plugin installer, native `tray_loop` |

Static architecture gate [`tools/check-platform-boundary.py`](tools/check-platform-boundary.py) forbids `cfg!(target_os)` / `#[cfg(target_os|unix|windows)]` outside `crates/mesh-platform/src/os/` and `crates/mesh-app/src/tray_loop/`.

---

## Quick Start

### 1. Build from Source

Requires Rust `>= 1.90` (or download prebuilt macOS/Windows artifacts from GitHub Actions).

```bash
git clone https://github.com/Cylvied/AgentMesh.git
cd AgentMesh
cargo build --release --bin agent-mesh
```

### 2. Create Private Config (`~/.agent-mesh/config.json`)

Copy [`templates/config.example.json`](templates/config.example.json) to `~/.agent-mesh/config.json` (Windows: `%USERPROFILE%\.agent-mesh\config.json`), then fill in:

- `host` / `host_label`: e.g. `mac` / `Mac` or `win` / `Windows`
- `bind_tailscale_ip` & `self_node_id`: from `tailscale status --json`
- `peers.<name>`: peer Tailscale IP (`100.64.0.0/10`), optional `node_id`, and a shared 32-byte hex secret (`openssl rand -hex 32`)
- `watch.notifier.bark_key`: your Bark device key (optional; set `shadow_mode: true` to dry-run into `~/.agent-mesh/logs/watch-shadow.jsonl` first)

Tighten file permissions (required — AgentMesh refuses to start if permissions are too broad):

```bash
# macOS / Linux
chmod 700 ~/.agent-mesh
chmod 600 ~/.agent-mesh/config.json
```

```powershell
# Windows (PowerShell — ensure current user owns .agent-mesh)
icacls "$env:USERPROFILE\.agent-mesh" /setowner "$env:COMPUTERNAME\$env:USERNAME" /T /C /Q
```

### 3. Verify Environment & Install Client Plugins

```bash
# Check config permissions, adapters, client versions, and Tailscale status
agent-mesh doctor

# Preview plugin installation (dry-run by default)
agent-mesh install-plugins --client=all

# Write plugin/sidecar files
agent-mesh install-plugins --client=all --write
```

For Antigravity App, open **Antigravity → Automations** and enable the `AgentMesh` sidecar so incoming cross-host messages can wake initialized conversations.

### 4. Register MCP & Hooks

Register `agent-mesh mcp --client=<antigravity|codex|claude|dsh|opencode>` in each client's MCP configuration, and wire client hooks to `agent-mesh hook <client> <event>` (pure synchronous, guaranteed exit `0` within `<= 800ms`):

- **Antigravity** (`~/.gemini/config/hooks.json`): `Stop` → `agent-mesh hook antigravity stop`
- **Codex** (`~/.codex/hooks.json`): `Stop`, `PermissionRequest`, `PostToolUse`, `Interrupt` → `agent-mesh hook codex <event>`
- **Claude Code** (`~/.claude/settings.json`): `PermissionRequest`, `PostToolUse`, `PermissionDenied`, `Notification`, `Stop` → `agent-mesh hook claude <event>`

### 5. Run & Keep Alive in Background (No Terminal Required)

Running `agent-mesh run` directly in a terminal will exit when that terminal closes. For daily background operation:

- **macOS (`LaunchAgent`, Aqua GUI session)** — create `~/Library/LaunchAgents/local.agent-mesh.tray.plist` (`RunAtLoad: true`, `LimitLoadToSessionType: Aqua`, `KeepAlive: { SuccessfulExit: false }`, `ProgramArguments: ["/path/to/agent-mesh", "run"]`, and `EnvironmentVariables.PATH` including `/opt/homebrew/bin:/usr/local/bin:~/.local/bin:/usr/bin:/bin:/usr/sbin:/sbin` so `tailscale` and client CLIs resolve under `launchd`), then load it once:
  ```bash
  launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/local.agent-mesh.tray.plist
  ```
- **Windows (Silent Session 1 Tray via Task Scheduler)** — launch through a one-line hidden VBScript (`launch-tray.vbs`: `CreateObject("WScript.Shell").Run """C:\Users\<You>\.agent-mesh\bin\agent-mesh.exe"" run", 0, False`) registered as an Interactive `AtLogOn` scheduled task executing `wscript.exe "C:\Users\<You>\.agent-mesh\bin\launch-tray.vbs"` so zero console window pops up.

```bash
# Foreground test run (native tray + background daemon)
agent-mesh run

# Headless daemon (e.g. Linux / server)
agent-mesh daemon

# Verify Bark sanitized push end-to-end
agent-mesh test-push
```

---

## CLI & MCP Reference

2026-12-27 · `Codex_GPT-6` added the [opt-in local project tray](docs/local-projects.md). This preview tracks one local assignment and human-submitted commit references. All six existing MCP tools keep their original roles.

2026-12-27 · `Codex_GPT-6` added [read-only project mirrors](docs/project-mirrors.md). Both machines must opt into a specific project and pair of pinned devices. The recipient has no project write or takeover capability.

2026-12-27 · `Codex_GPT-6` added [planned management handoff](docs/project-handoff.md) for a new, separately authorized pair. Both native trays must be online. Read-only grants remain read-only.

2026-12-27 · `Codex_GPT-6` added [restricted recovery](docs/project-recovery.md) for newly authorized V2 pairs. A disconnected replica stays read-only until the prior manager records a durable stop and a user selects a new local session. Reconciliation preserves the pause.

2026-12-27 · `Codex_GPT-6` added [one read-only checklist task](docs/project-dispatch.md) for separately enrolled V3 pairs. Users dispatch, accept and start through the native trays. A result stays pending for review through online handoff. The built-in check does not wake a model or run commands.

2026-12-27 · `Codex_GPT-6` added an opt-in [single Codex run](docs/project-codex-run.md) for fresh V4 pairs. The partner prepares a new isolated session. A separate start confirmation releases at most one subscription turn for synthetic integers. Reconciliation never resends a prompt.

### CLI Commands

| Command | Description |
| :--- | :--- |
| `agent-mesh run` | Start native status bar tray + background daemon (default) |
| `agent-mesh run --project ID` | Add the local project menu for an allowlisted folder |
| `agent-mesh projects --project ID` | Run only that menu with a separate private profile |
| `agent-mesh project-station ID --check-codex-worker` | Check a new V4 partner's subscription and temporary worker before enrollment, with zero turns |
| `agent-mesh project-station ID [--check-codex]` | Print a local enrollment pin and optionally verify one new isolated empty session |
| `agent-mesh project-handoff --project ID [--review-commit SHA]` | Open the paired tray for an explicitly approved new project |
| `agent-mesh project-status ID` | Inspect local status, use `--export` for pending work or `--receipt PROJECT OP` for a historical result |
| `agent-mesh project-status ID --view-template PEER EPOCH` | Print a private, inactive project pairing template |
| `agent-mesh project-mirror --init NEW_DIR` | Create an empty, private profile at a new absolute path |
| `agent-mesh project-mirror [--once]` | Follow the approved view in a native tray or perform one bounded sync cycle |
| `agent-mesh mirror-status [--page DIGEST OFFSET]` | Inspect the local mirror, pinned to one authorized version when paging |
| `agent-mesh daemon` | Start headless background daemon |
| `agent-mesh doctor` | Verify config security, local adapters, client versions, and Tailscale peers |
| `agent-mesh status` | Print JSON health, live sidecars/plugins, connected clients, and sessions |
| `agent-mesh pause` / `resume` | Globally pause or resume message dispatch (persisted across restarts) |
| `agent-mesh away on` / `off` | Toggle Away quiet mode (only approvals, questions, and errors notify) |
| `agent-mesh reload` | Atomically hot-reload verified `config.json` and refresh hook capabilities |
| `agent-mesh test-push` | Send a sanitized test notification to the configured Bark server |
| `agent-mesh install-plugins` | Preview or write thin plugins (`--client=all --write`) |
| `agent-mesh inbox reset <client> <session>` | Manual recovery escape hatch for a stalled local mailbox |

### MCP Tools (`agent-mesh mcp --client=<name>`)

| Tool | Purpose |
| :--- | :--- |
| `mesh_list_sessions` | Discover local and peer sessions with explicit per-capability status |
| `mesh_send` | Send a framed, idempotent message (`msg_id`) to a target session with hop-budget control |
| `mesh_reply` | Reply to an inbound message (`reply_to_msg_id`) with strict object-level ACL enforcement |
| `mesh_get_replies` | Long-poll pickup queue for inbound messages/replies |
| `mesh_start_session` | Start a new session in an allowlisted folder (`allow_start_session: true` required) |
| `mesh_status` | Inspect daemon pause/away state, Tailscale link mode, and delivery health |

---

## Security & Privacy Guarantees

1. **No Approval Takeover**: AgentMesh never auto-approves, denies, or proxies permission dialogs; all approval decisions stay strictly inside the client's native UI.
2. **Sanitized Bark Payloads**: Outbound Bark HTTPS POST bodies carry only 5 allowlisted fields (`device_key`, `title`, `body`, `group`, `level`). Raw prompts, shell commands, error traces, credentials, and unaliased paths never leave the machine or enter local logs.
3. **No Auto-Retry on `uncertain`**: Once a delivery enters `uncertain`, AgentMesh never blindly re-sends it; reconciliation uses read-only state checks or explicit manual recovery.
4. **Zero Secrets in Repo**: All real keys live strictly in `~/.agent-mesh/config.json` (gitignored, verified owner-private).

---

## Development & Verification

```bash
python3 tools/check-platform-boundary.py
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

For full architecture specifications and empirical client findings, see:
- [`docs/architecture-spec.md`](docs/architecture-spec.md)
- [`docs/phase0-findings.md`](docs/phase0-findings.md)
- [`DECISIONS.md`](DECISIONS.md)

## License

[MIT](LICENSE)
