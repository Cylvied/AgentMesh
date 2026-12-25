# AgentMesh 架构决策记录

2026-12-25　初稿 `Antigravity_Gemini-4-Neon`

## D-01　Rust 单二进制 + 原生托盘零 WebView
- **决定**：采用单 Rust 二进制 `agent-mesh` 统一承载常驻守护、原生状态栏（`tray-icon` + `muda`）、stdio MCP 桥、纯同步 `hook` 与 `agy-sidecar`，不引入 Tauri / WebView / React。
- **依据**：常驻开销极低、避免双端 Node 环境漂移、可直接复用 Agent HUD 的 Rust 跨平台 OS 隔离经验。

## D-02　整合 AgentWatch 为只提醒、不接管的单向订阅模块
- **决定**：将审批/提问/完成提醒整合进 `mesh-watch`（首版 Bark HTTPS POST 脱敏推送），砍掉 `guard_mode`、`task_boundary`、人格包与审批接管，所有审批交互留在客户端原生界面。
- **依据**：复用同一份本地会话状态感知，消除多份常驻进程与托盘图标，同时严守安全与脱敏边界。

## D-03　Antigravity App 与 CLI 宿主拆分及跨项目投递方式（Phase 0 实证）
- **决定**：Antigravity App 通过直调 `language_server`（Mac）/ `language_server.exe`（Win，绕过 `.bat`）运行 `agentapi send-message`（不加 `--as-user`，剥离 `ANTIGRAVITY_PROJECT_ID`/`CONVERSATION_ID`），0 轮空对话标 `Unavailable(ConversationUninitialized)`，新建会话经 `ConversationService/CreateConversation` 携带首条 `prompt`；Antigravity CLI 因不支持 Sidecar，入站与新建标 `Unavailable(UnsupportedByClient)`。
- **依据**：Phase 0 Mac/Win 双机实测（见 [docs/phase0-findings.md](docs/phase0-findings.md)）。

## D-04　Tailscale 兼容 DERP 中继 + 节点身份核验
- **决定**：允许 Tailscale 直连与 DERP 中继通信，但强制校验本地 `tailscale status --json` 节点身份、来源 IP 与双向 HMAC-SHA256，并在状态栏如实区分直连与中继。
- **依据**：Phase 0 实测当前 Mac ↔ Windows 经 `hkg`/`sin` DERP 中继。

## D-05　构建与 OpenCode 版本基线
- **决定**：双端正式产物与 Windows 测试由 GitHub Actions（`macos-latest` + `windows-latest`）自动构建；OpenCode 统一要求 `>= 2.1`（Windows 已为 `2.5.1`，Mac 计划升级至 `2.5.x` 接入 Phase 2）。
- **依据**：用户确认 + Phase 0 实测 Windows 未装 `rustc`、Mac OpenCode 为 `1.19.6`。
