# AgentMesh 架构方案 v2（实证定稿版：极简跨机 Agent 通信 + 状态栏 + 审批提醒）

- 2026-12-25　初稿 `Antigravity_Gemini-4-Neon`
- 2026-12-25　v2 重整 `Antigravity_Gemini-4-Neon`：结合双机 Phase 0 实证结论（见 [phase0-findings.md](phase0-findings.md)）重构定稿，完整覆盖此前所有失败用例、双端构建与 OpenCode `>= 2.1` 策略。
- 2026-12-25　v2 复核修订 `Antigravity_Gemini-4-Neon`：按 `Codex_gpt-6` v2 初审及第 1 轮复验彻底闭环全部阻断项：邮箱恢复拆分为「Phase A 终态结果先单调对账、Phase B 锁与队列互斥裁决」；Pause（`<= 2s`）与优雅退出（`<= 3s`）全过程共用 `t0` 绝对截止时间与分段预算；审批权威源切换加入 `switched_at_ms` 基线截断与活跃等待冻结；`start_session` 与普通投递入账严格互斥并确立 `retired / frozen / bound` 三态唯一裁决。
- 2026-12-27　`Codex_GPT-6` 补充同机 Codex 新发消息的原生优先规则、显式例外及既有回执处理。`Codex_GPT-6`（s2_recheck）独审。

---

## 1. 定位、目标、能力边界与非目标

**一句话定位**：用单个跨平台 **Rust 二进制（`agent-mesh`）**，统一提供 **macOS ↔ Windows（Tailscale 私网）+ 本机** 的极简 **5 主力 Agent 通信核心 + 原生状态栏在线看板 + 审批/提问/完成手表提醒**，在安全边界与可审计性优先的前提下，替代单机版 Agent HUD 的消息能力与独立运行的 AgentWatch。

### 覆盖范围与双端环境基线（经 Phase 0 实测）
- **5 个主力客户端**：
  1. **Antigravity**：App `2.43.1`（双端均已安装）+ `agy` CLI（Mac `1.6.4` / Win `1.6.3`），严格区分 App 与 CLI 能力；
  2. **Codex**：双端均为 `0.180.0-alpha.5.1`（Mac ChatGPT.app 内置 / Win WindowsApps `app\resources\codex.exe`）；
  3. **Claude Code**：Mac `2.1.347`；Windows 未装 CLI 时优雅降级为 `Unavailable(PluginNotLoaded)`；
  4. **DeepSeek Harness（`dsh`）**：Mac `0.3.0-rc.2` / Win `0.2.2-rc.3`（均由桌面内置路径发现）；
  5. **OpenCode**：统一限定 **`>= 2.1`**（Windows 已是 `v2.5.1`，Mac 计划由 `1.19.6` 升级至 `2.5.x` 后接入 Phase 2；低于 2.1 一律标 `Unavailable(VersionMismatch)`）。
- **构建与分发**：macOS 本机（`rustc 1.99.1`）可本地编译与测试；**Windows x64 与 macOS arm64 正式发布产物与 CI 测试统一由 GitHub Actions（`macos-latest` + `windows-latest`）自动构建**（Windows 开发机无需强制预装 `rustc`）。
- **网络拓扑**：macOS ↔ Windows（Tailscale `1.104.7` 私网组网，**明确兼容 DERP 中继与直连两种链路**，并在状态栏如实标注直连/中继；每对端独立密钥，天然支持扩展更多私网节点）+ 同机互通。

### 一致性与安全信任边界（诚实声明）
1. **投递一致性**：定位为**可审计的至多一次自动投递尝试，允许并显式暴露 `uncertain`（结果不确定）状态**；不承诺外部客户端进程级别的严格 exactly-once。
2. **安全信任边界**：本机 IPC（Unix Socket / Windows Named Pipe）与文件邮箱防范跨用户访问、网络访问和误路由，**不防御已在本机同一 OS 用户权限下运行的恶意进程**；客户端元数据仅在约定信任边界内有效。
3. **合规与零审批接管**：
   - Antigravity 绝不撬私有 Language Server 内部未公开协议，仅走官方 `language_server(.exe) agentapi` 与本机官方内置技能文档化的 `ConversationService`。
   - **只提醒、不接管**：审批/提问确认严格留在各客户端原生界面，Mesh 消息绝不能代表用户授予审批、放宽沙盒或切换权限模式。

### 明确非目标（防膨胀红线）
- **不做重 UI 面板**：不做悬浮岛 / 刘海 HUD、WebView / Tauri / React 前端、Token/费用统计账本、账号 OAuth/配额爬取、手机/手表双向控制页。
- **不做审批接管与旧 AgentWatch 冗余功能**：不拦截工具审批、不自动放行；不移植 `guard_mode` 拦截、`task_boundary` 跑偏检测和通知人格包。
- **不做长尾客户端**：不适配 Cursor / TRAE / WorkBuddy / ZCode / Qoder / Kimi / Devin / Hermes / Droid / Goose / Pi。
- **不替代 Git 主线**：代码与状态交接仍以 GitHub 分支/PR 为准，AgentMesh 仅传递短协作消息（单条正文上限 `16 KiB`）、送审通知与回执。

---

## 2. 单二进制进程模型、事件循环与生命周期

### 2.1 系统拓扑

```mermaid
flowchart LR
    subgraph Local["单机节点 (macOS 或 Windows)"]
        APP["agent-mesh run / daemon\n(run: 主线程原生事件循环 + tray-icon/muda\n后台 Tokio: 路由/HTTP/IPC/观测 + 单写 SQLite 线程)"]
        MCP["agent-mesh mcp --client=X\n(无状态 stdio JSON-RPC 2.0 桥, 6 固定工具)"]
        HOOK["agent-mesh hook <client> <event>\n(纯同步无 Tokio, 全程 <=800ms, 恒 exit 0)"]
        SIDECAR["agent-mesh agy-sidecar\n(由 Antigravity App 拉起, 反向连本机 IPC)"]
        INBOX["本机非同步目录文件邮箱 + 只读观测\n(~/.agent-mesh/inbox & presence)"]
        DB[("~/.agent-mesh/state.sqlite\nSQLite WAL >=3.53.2 单写者 + secure_delete")]
        BARK["Bark HTTPS POST\n(脱敏白名单, 优先级队列异步派发)"]

        MCP <-->|"Unix Socket / Win Named Pipe (双向核验+角色ACL)"| APP
        HOOK -->|"同步 IPC (全链路 <=800ms)"| APP
        SIDECAR <-->|"反向长连 IPC (退避重连)"| APP
        APP <--> INBOX
        APP <--> DB
        APP -.->|"单向订阅 (故障不阻塞通信)"| BARK
    end

    APP <-->|"Tailscale 核验节点 HTTP/JSON (直连/DERP) + 双向 HMAC-SHA256"| PEER["对端主机 agent-mesh"]
```

### 2.2 入口子命令（唯一二进制 `agent-mesh`）
- `agent-mesh run`（默认，开机自启）：获取全局单实例锁，主线程运行原生事件循环与托盘，后台 Tokio 驱动核心服务。
- `agent-mesh daemon`：无托盘后台模式，**与 `run` 竞争同一用户级单实例锁**（绝不同时存在两个权威实例）。
- `agent-mesh mcp --client=<name>`（同时兼容 `--mcp --client=<name>` 别名）：纯 Rust stdio JSON-RPC 2.0 桥接进程，内置全部 **6 个工具的静态 schema**（daemon 重启期间 `tools/list` 照常返回，规避 Codex 忽略 `tools/list_changed` 的限制）；原样保留并解析 JSON-RPC `_meta`。不得拉起第二个 daemon。
- `agent-mesh hook <client> <event>`：**纯同步实现，不初始化 Tokio runtime、不打开业务 SQLite、不输出任何审批决策**；启动即拉起独立 watchdog 线程实施**全链路 `800ms` 硬期限**（涵盖初始化、限长 `<= 1 MiB` stdin 读取、JSON 解析、同步 IPC 上报与退出，已在 Phase 0 `S05` 实测 stdin 不关闭场景 `614ms` 退出 `0`），超时或异常输入立即退出并返回 `0`（Antigravity `Stop` 钩子必输出 `{"decision":"stop"}`）。
- `agent-mesh agy-sidecar`：由 Antigravity App 全局插件拉起，主动反向连接本机 IPC，携带宿主实例 ID 注册其服务范围；断连后按指数退避重连（`1s -> 2s -> 5s -> 15s`），重连时按宿主实例重新登记，避免重复注册；多 Sidecar 实例按宿主实例与会话归属隔离路由。
- `agent-mesh pause | resume | away on | away off | status | doctor | test-push | install-plugins`：本地运维与自检命令。

### 2.3 主线程事件循环、单实例锁与优雅退出契约
1. **双平台主线程模型**：
   - **主线程独占 UI**：所有 `TrayIcon` / `muda::Menu` 创建与刷新严格在主线程执行；主线程严禁同步等待网络、SQLite 或外部子进程。后台 Tokio 通过线程安全的事件循环代理（`EventLoopProxy` / `dispatch_async_f` / `PostMessageW`）投递不可变 `TraySnapshot`。
   - **macOS**：应用启动即设置 `NSApplicationActivationPolicyAccessory`（无 Dock 图标），**先启动主线程事件循环再在回调中创建 `TrayIcon`**（满足 `tray-icon` macOS 平台契约）。
   - **Windows**：创建真实的隐藏顶级窗口（**严禁使用 `HWND_MESSAGE` 纯消息窗口**，因其收不到系统广播），监听 `WM_QUERYENDSESSION` / `WM_ENDSESSION` 优雅关机以及 `TaskbarCreated` 广播以在 Explorer 重启后自动重建托盘图标。
2. **单实例锁与启动项退避**：
   - macOS：在私有目录持有 `flock` 打开文件描述符（绝不用裸 PID 文件做互斥）。
   - Windows：创建用户范围的命名互斥体（带 Owner-only DACL）。
   - **仅成功持锁者**才允许清理残留的失效 Unix Socket 路径。
   - **主动退出 vs 崩溃区分**：用户点击托盘「退出」返回退出码 `0`，`launchd` 配置 `KeepAlive: { SuccessfulExit: false }`、Windows 计划任务仅在非零异常退出时重启，防止系统将主动退出重新拉起。
3. **固定优雅退出顺序（全过程共用绝对截止时间 `deadline = t0 + 3000ms`）**：
   - 记录 `t0 = Instant::now()` 并拉起独立退出 watchdog（到达 `t0 + 3000ms` 兜底 `std::process::exit(0)`，防系统关机 `WM_ENDSESSION` 无限卡死）：
   1) **`t0 + 0ms`（微秒级）**：`PauseGate` 互斥锁内立即置 `shutting_down = true`（不持锁等任何 I/O，瞬间拒收一切新投递与新提交许可，返回 `DAEMON_SHUTTING_DOWN`）；
   2) **预算段 1（上限 `1500ms`，截止 `t0 + 1500ms`）**：通过 `Notify` 等待在途 `PreHost` 提交许可清空；到期未决者标为 `uncertain` / `committed_cannot_revoke` 并立即进入下一步；
   3) **预算段 2（上限 `1000ms`，截止 `t0 + 2500ms`）**：终止托管短命外部子进程（Windows Job Object 瞬时回收）、关闭 Tailscale HTTP 与本机 IPC 监听、并给 SQLite 单写线程有界刷盘时间（剩余 `<= 500ms`；若 DB 仍阻塞则记诊断告警后放弃等待 WAL checkpoint 直接关闭句柄，依赖 WAL 崩溃安全与重启对账）；
   4) **预算段 3（截止 `t0 + 3000ms`）**：释放单实例锁、销毁托盘图标，以退出码 `0` 正常结束。

---

## 3. Rust Workspace 分层与基础契约

保持精简清晰的 **6 Crate** 无环依赖结构：

```text
AgentMesh/
├── Cargo.toml                         # Rust workspace (edition 2021, rust-version 1.90)
├── crates/
│   ├── mesh-protocol/                 # 零 IO 纯类型与算法：Address、CapabilitySet、CallerContext、
│   │                                  #   Envelope、双向 HMAC 规范签名、Prompt Framing、配置校验
│   ├── mesh-store/                    # SQLite WAL (rusqlite + libsqlite3-sys >= 0.38.2，绑定 SQLite >= 3.53.2)：
│   │                                  #   独立单写线程、双端幂等账本、Nonce 唯一约束、分片预算账本、回信队列、脱敏日志
│   ├── mesh-platform/                 # 唯一允许 OS 分支层：os/{macos,windows,unix}
│   │                                  #   - 私有目录/文件权限校验 (0700/0600+O_NOFOLLOW; Win Owner DACL)
│   │                                  #   - 本机 IPC (macOS 双向 getpeereid; Win Named Pipe 首实例独占+双向 SID 校验+reject_remote_clients)
│   │                                  #   - 单实例锁、进程出生代次核验、Win32 Job Object、Tailscale 状态核验
│   ├── mesh-watch/                    # 纯通知内核：统一事件模型、SessionEventMerger、生命周期去重、
│   │                                  #   优先级队列、Away/定时勿扰、白名单脱敏模板、Bark HTTPS POST (留 Notifier trait)
│   ├── mesh-core/                     # 编排与适配：SessionRegistry、PauseGate、Router(授权/分片预算/熔断)、
│   │                                  #   Tailscale HTTP Server/Client、IPC 分角色派发、5 客户端适配器 + 内嵌薄插件、MCP Server
│   └── mesh-app/                      # 唯一二进制 `agent-mesh`：CLI + 纯同步 hook + 主线程原生托盘 (tray-icon + muda)
├── templates/                         # config.example.json / mac.launchd.plist / win.install-task.ps1
├── .github/workflows/ci.yml           # macOS arm64 + Windows x64 自动测试、clippy、边界检查与双端产物构建
└── tools/
    └── check-platform-boundary.py     # CI 静态门禁：检查非 os/ 与非 tray_loop/ 目录下的 cfg!(...)、#[cfg(target_os...)] 与平台模块越权引用
```

### 3.1 SQLite WAL 并发与降级契约（`mesh-store`）
- 锁定 `libsqlite3-sys >= 0.38.2`（Phase 0 已验证绑定 **SQLite 3.53.2**，包含官方 3.51.3+ WAL-reset 修复）。
- **单写者模型**：所有写操作通过有界命令队列串行送入独立 DB 写入线程；启用 `WAL`、`synchronous = FULL`、`busy_timeout = 5000`、`PRAGMA secure_delete = ON`，定期有界 `wal_checkpoint(TRUNCATE)` 限制 WAL 体积。
- **短事务红线**：SQLite 事务内**严禁**执行网络请求、IPC 阻塞或外部进程调用。
- **失败分级**：安全账本 / Nonce / 预算写入失败 → **Fail-Closed 拒绝投递**；Watch 诊断表写入失败 → 仅记 stderr 计数，允许降级继续运行。
- 读取外部客户端 SQLite（Codex `state_5.sqlite`、Antigravity `conversation_summaries.db`、OpenCode `opencode.db`）一律使用**短生命周期只读连接（`?mode=ro`）**。

### 3.2 本机 IPC 双向身份核验与角色隔离（`mesh-platform`）
- **macOS（客户端与服务端双向核验，已在 Phase 0 `S03` 实测通过）**：
  - 端点路径：`$HOME/.agent-mesh/run/daemon.sock`。
  - **服务端**：父目录严格 `0700`（非符号链接）、socket 权限 `0600`，accept 后调用 `getpeereid(fd)` 验证客户端有效 UID 等于当前 `geteuid()`。
  - **客户端（`mcp`/`hook`/`sidecar`/`admin`/`inbox_plugin`）**：连接前先 `lstat` 核验父目录非符号链接、归属 `geteuid()`、权限 `0700` 且 socket 文件归属 `geteuid()`、权限 `0600`；connect 成功后客户端同样调用 `getpeereid(fd)` 确认服务端有效 UID 等于 `geteuid()`，任一不符立即断开拒绝发送敏感数据。
- **Windows（双向核验）**：`\\.\pipe\agentmesh-<channel>-<sha256(sid, canonical_data_dir)>`，首实例强制 `first_pipe_instance(true)`、`reject_remote_clients(true)`、Owner-only SID DACL；客户端打开命名管道时通过安全描述符/所有者 SID 校验服务端归属当前用户。
- **分角色端点 / 握手能力隔离**：
  - `mcp`：仅允许调用 6 个 MCP 业务 RPC；
  - `hook`：仅允许单向提交白名单 `HookEvent`；
  - `inbox_plugin`：仅允许调用 3 类白名单 RPC：(1) 文件邮箱提交许可生命周期（`acquire_dispatch_permit` / `report_dispatch_entered` / `report_dispatch_result`）、(2) 绑定本插件 `client + host_instance_id` 的会话心跳（`report_presence_heartbeat`）、(3) 绑定本插件 `client + host_instance_id` 的白名单原生提醒事件上报（`report_watch_event`，如 Claude `turn.complete`、`dsh` `approval/request`/`user-questions/request`、OpenCode `session.execution.*`；服务端校验上报的 `client` 归属与字段白名单，拒绝跨客户端冒报）；
  - `sidecar`：仅允许注册/心跳与承接分配给该实例的 Antigravity 下行指令；
  - `admin`：仅托盘与本机 CLI 执行 `pause` / `away` / `status` / `reload` / `inbox reset`。
- 帧协议携带版本号、最大帧长上限（`128 KiB`），按操作类型采用明确的三档 IPC 超时：`control`（`5s`，含状态/暂停/许可/心跳/Watch 上报）、`long_poll_replies`（`25s`，专用于 `mesh_get_replies(wait_sec <= 20)`）、`delivery`（`30s`，用于同步投递/启动会话）。

---

## 4. 统一能力模型、逐调用身份契约与对象级授权

### 4.1 统一细粒度能力矩阵（全方案唯一枚举）
所有模块（含通信与 Watch 提醒）统一使用以下枚举，**禁止引入未定义状态名**：

```rust
enum CapabilityStatus {
    Supported,
    Unavailable(ReasonCode), // 严格有限枚举，禁止自由文本透传
    Unknown,                 // 尚未实证或当前无法观测
}

enum ReasonCode {
    UnsupportedByClient,         // 宿主官方明确不支持该能力
    UnverifiedInPhase0,          // 尚未在真机实证，默认关闭
    ConversationUninitialized,   // 如 Antigravity 0 轮空对话无法被 send-message 唤醒
    SidecarOffline,
    PluginNotLoaded,
    PluginStalled,               // 存活插件持有过期租约阻塞队列
    InboxCorrupt,                // 邮箱存在损坏锁待人工隔离
    VersionMismatch,             // 如 OpenCode < 2.1 或 dsh-mcp-client 版本失配
    SchemaDrift,                 // 外部 DB/Hook/事件结构漂移无法安全解析
    CodexQueueHeld,              // 线程被人工打断或无 writer 持有
    ClaudeAsleep,                // Claude Desktop 预热会话等待首条人工输入
    DisabledByConfig,            // 如 allow_start_session=false
}

struct SessionCapabilities {
    can_send: CapabilityStatus,
    can_receive: CapabilityStatus,
    can_wake: CapabilityStatus,
    can_steer: CapabilityStatus,
    can_start_session: CapabilityStatus,
    can_pickup: CapabilityStatus,
    watch_approval: CapabilityStatus,
    watch_question: CapabilityStatus,
    watch_completion: CapabilityStatus,
}
```
- `state`: `Idle | Running | WaitingApproval(ApprovalKind) | WaitingQuestion | Asleep | Interrupted | Offline`
- `project_alias`: 仅当用户配置了 `project_aliases` 时对外提供别名，跨机/Bark 默认不泄露原始目录名；本机托盘可按配置显示本机目录 basename。
- `title`: 跨机 `/v1/sessions` **默认不共享**（`share_session_titles: false`）。

### 4.2 逐调用身份解析契约（`CallerContext`）
所有需要身份的操作（`mesh_send`、`mesh_reply`、`mesh_start_session`、`mesh_status`、`mesh_get_replies`）必须先唯一解析出 `CallerContext`：

```text
CallerContext {
  host: HostId,
  client: ClientKind,
  session_id: String,
  turn_id: Option<String>,
  invocation_id: Option<String>,
  host_instance_id: String,    // PID + 精确进程出生时间戳（防 PID 重用）
  evidence_source: EvidenceKind,
  verified_at_ms: i64,
}
```
- **零猜测原则**：身份缺失、格式非法、证据过期、字段冲突或命中多个候选会话 → **立即拒绝**（`CALLER_UNIDENTIFIED` / `CALLER_AMBIGUOUS`），严禁通过最近活跃会话、同目录会话或参数相似度猜测。
- **五端绑定策略**：
  - **Antigravity**：解析 `_meta["antigravity.google/conversation_id"]`，校验为顶层主会话（`parentConversationId == ""`）且归属当前宿主实例（Phase 1B 实跑 `A04` 双会话并发验证）。
  - **Codex**：兼容对象与 JSON 字符串形式的 `_meta["x-codex-turn-metadata"]` 及 `thread_id`/`threadId`、`turn_id`/`turnId` 命名差异，叠加进程出生代次 + 活跃主会话校验（Phase 1B 实跑 `C03`）。
  - **Claude Code**：读取 `CLAUDE_CODE_SESSION_ID` 并结合插件实例代次核验；Phase 2 `F02` 验证 `/resume` 后若环境变量不更新则以插件会话刷新绑定或拒绝旧绑定。
  - **DeepSeek Harness（`dsh`）**：Cordis `tools/execute` 提供唯一 `exec.callId` 与 `exec.agent.id`；若同一宿主多会话并发调用同一 MCP 工具产生无法唯一关联的多个候选 note，daemon 直接拒绝 `CALLER_AMBIGUOUS`（Phase 2 `F05` 实测）。
  - **OpenCode（`>= 2.1`）**：仅使用原生 `_meta["ai.opencode/sessionID"]`。

### 4.3 对象级授权矩阵（本地与跨机双端独立闭环，严格前置）

| 操作 / 通道 | 强制授权校验（在任何幂等返回、Nonce 消费或预算扣减之前执行） |
| :--- | :--- |
| 本地 `mesh_reply(reply_to, ...)` | `caller == local_inbound[reply_to].to`（仅原消息接收者可发起回复） |
| **跨机入站回复 `POST /v1/deliver`（含 `reply_to`）** | 接收端独立查本机 `outbound_messages[reply_to]`，验证五项：(1) 原发送记录存在、(2) `envelope.from == orig.to`、(3) `envelope.to == orig.from`、(4) 已验签 `X-Mesh-From-Host == orig.to.host`、(5) `envelope.thread_chain_id == orig.thread_chain_id`。任一不符一律 `403 REPLY_AUTHORIZATION_FAILED`，**绝不返回既有回执、绝不投递、绝不写回信箱** |
| 本地 `mesh_get_replies(msg_id?, ack_ids?, ...)` | 仅返回且仅允许确认 `caller == local_outbound.from` 的回信 |
| 本地 `mesh_status(msg_id)` | `caller == original.from \|\| caller == original.to` |
| 跨机 `GET /v1/receipt/:msg_id` | 已验签 `X-Mesh-From-Host == original.from.host` |

---

## 5. 五大客户端适配方案与文件邮箱 6 类崩溃恢复协议

### 5.1 Antigravity 宿主拆分（App vs CLI，按 Phase 0 实证定型）

| 能力 | Antigravity App（`2.43.1`） | Antigravity CLI（`agy 1.6.x`） |
| :--- | :--- | :--- |
| MCP 出站身份 (`can_send`) | `_meta`（Phase 1B `A04` 实跑双会话并发后置 `Supported`） | 同左 |
| 已有已初始化会话入站 (`can_receive`) | **已实证可行**：直调底层 `language_server`（Mac）/ `language_server.exe`（Win，绕开 `.bat` 转义注入）执行 `agentapi send-message <conv_id> <text>`（**不加 `--as-user`**，且**主动剥离** `ANTIGRAVITY_PROJECT_ID`/`ANTIGRAVITY_CONVERSATION_ID`，仅保留 `ANTIGRAVITY_LS_ADDRESS` + `ANTIGRAVITY_CSRF_TOKEN`，已实测可跨项目在 `0.5s` 内唤醒空闲会话及在运行中并发入队）；**0 轮空对话（`step_count == 0` / `updateTime == null`）明确标 `Unavailable(ConversationUninitialized)`**；待 Phase 1B 实测正式 Sidecar 环境注入（`A01`/`A07`）后启用 | **`Unavailable(UnsupportedByClient)`**（CLI 不运行 Sidecar） |
| 指定项目目录新建会话 (`can_start_session`) | `ConversationService/CreateConversation`（已实证 `HTTP 200` 精确绑定 `projectId`，**必须直接携带首条 `prompt`**，禁止创建空对话后再 `send-message`）；待 `A01` 确认 Sidecar 环境下稳定可用且 `allow_start_session=true` 时开放 | **`Unavailable(UnsupportedByClient)`** |
| 主动拉取回信 (`can_pickup`) | `Supported`（仅用于发信方取回信，不等于入站派活或自动唤醒） | `Supported`（同左） |
| 审批 / 提问 / 完成提醒 | 只读 `conversation_summaries.db` protobuf + `Stop` hook | 同左（CLI DB 已含 `has_waiting_steps` 快筛列） |

> **已知同用户 argv 边界**：Phase 0 证实 `agentapi send-message` 仅接受命令行位置参数，无 `--stdin`/`--file` 选项，记入已知同用户进程列表可见边界（不超出第 1 节同用户信任边界声明）。

### 5.2 Codex 单次提交、互斥边界与队列对账（双端 `0.180.0-alpha.5.1` 实证）
- **严格单次提交原则**：`thread/queue/add` 一旦进入 `dispatching` 或返回成功，**绝对禁止**再用 `codex exec resume` 提交同一正文。
- **二进制发现与实验握手**：Mac 优先 `/Applications/ChatGPT.app/.../codex` 与配置路径；Windows 优先通过 Appx `OpenAI.Codex` 定位 `app\resources\codex.exe` 与配置路径。每次短命 `codex app-server --listen stdio://` 显式握手 `initialize { capabilities: { experimentalApi: true } }`，提交必填 `threadId`、`clientUserMessageId = "agent-mesh:<msg_id>"`、`input`。
- **对账增强**：`uncertain` 对账时可调用已实证存在的只读 `thread/queue/list` 按 `clientUserMessageId` 核查消息是否仍在队列中。
- **唤醒与 `exec resume` 严格互斥**：
  - Desktop 存在时：`codex://threads/wake/<thread>` **仅唤醒界面，绝不携带正文**。
  - 无 writer 时：默认返回 `held` 并**默认禁用自动 `codex exec resume`**（`allow_codex_exec_resume: false`）；仅在用户显式开启、未曾走队列提交、无 writer 锁且执行环境/权限策略可证一致时，才允许走单独的 `exec resume` 分支。
- **状态与进程清理**：回执区分 `queued` / `held` / `started` / `refused` / `uncertain`；Windows 用 Win32 Job Object 托管短命 `app-server` 防止孤儿进程。

### 5.3 共用本机文件邮箱协议与 6 类全覆盖崩溃恢复（Claude Code / `dsh` / OpenCode `>= 2.1`）

**目录与文件名硬约束**：
- 仅允许本机非同步文件系统 `~/.agent-mesh/inbox/<client>/<session_id>/`（拒绝网络共享/Syncthing/云盘；Unix `0700`/文件 `0600`，Windows Owner-only DACL）。
- 正文文件名仅接受**规范 RFC 4122/9562 小写 36 字符 UUID**（经 `uuid::Uuid::parse_str` 解析且 `uuid.hyphenated().to_string() == stem`）。

**完整单调状态机（禁止旧态覆盖新态）**：
```text
published → claimed → permit_granted → dispatching → queued → started / steered
                   ↘ expired / refused             ↘ refused
                                                   ↘ uncertain
```

**原子发布机制（从根源消除空锁/半写锁窗口，已在 APFS & NTFS `S04` 实测通过）**：
- `.claim` 与 `.active` 均**禁止**先建空文件再写内容，统一采用 **临时文件完整写入 + `fsync` + 原子硬链接发布**（macOS APFS `link(2)` / Windows NTFS `CreateHardLinkW`；目标已存在时原子报错 `EEXIST` / `ERROR_ALREADY_EXISTS`），发布后立删临时文件。

**正常投递与释放顺序**：
1. 按 `(created_at_ms, msg_id)` 升序推进单会话 FIFO（concurrency = 1）：依次硬链接发布 `<session_id>.active` → `<msg_id>.claim`。
2. 经本机 IPC（`inbox_plugin` 角色）向 daemon 申请同步提交许可 `acquire_dispatch_permit(msg_id, client, session_id, pause_epoch)`（见 §6.3 第 3 项）；未获 `PermitGranted`、daemon 不可达、或 `runtime-state.json` 代次不一致均 Fail-Closed 写 `refused`/`expired` 并释放 `.active`，**绝不调用宿主**。
3. 获准后先原子写 `<msg_id>.dispatching`（`fsync`），随即经 IPC 上报 `report_dispatch_entered(permit_id)` 将许可转为 `InHost`，立即调用宿主 API（Claude `$.prompt.submit` / `dsh` session controller / OpenCode 2 `ctx.session.prompt(..., delivery: "queue")`）。
4. 宿主返回后按严格顺序：**原子写 `<msg_id>.result.json`（`fsync`）→ IPC 回报 `report_dispatch_result(permit_id, msg_id, result)` 落入 SQLite 并释放许可 → 校验 `.active` 内的 `claim_id == my_claim_id` 后删除 `<session_id>.active`**（防极端迟到进程误删他人新锁）。

**两阶段严格互斥邮箱恢复契约（彻底分离「消息终态对账」与「锁/队列推进」，零裁决冲突）**：

每次扫描会话邮箱（含 daemon 重启初始化与定期巡检）严格按 **Phase A → Phase B** 两阶段执行：

- **Phase A：可靠终态证据优先单调对账（永远最先执行）**
  - 检查会话邮箱中所有合法且归属可核实（`msg_id` 合法 UUID、`permit_id`/会话归属匹配、终态枚举合法）的 `.result.json`；
  - 只要存在此类合法终态 `.result.json`，**无论 `.claim` 或 `.active` 是否损坏、持有者是否存活**，先将该终态单调幂等同步入 SQLite（`fsync`）。**任何已确认的终态绝不允许被后续损坏锁分支降级为 `uncertain`**。

- **Phase B：锁与队列推进互斥决策树（基于 Phase A 同步后的权威状态，自上而下首条命中即止）**

| 优先级 | 精确互斥判定条件 | 唯一允许的锁与队列动作 |
| :--- | :--- | :--- |
| **B0：空锁 / 损坏锁** | `.claim` 或 `.active` 文件 JSON 解析/字段校验失败 | 若关联消息在 Phase A **尚未有可靠终态**，则将其标为 **`uncertain`** 禁重投；若 Phase A **已同步可靠终态**，则**维持该终态不降级**。锁处理：仅在确认本机同客户端无存活插件进程且超过静默期 `60s` 后，将损坏锁移入 `.corrupt/` 隔离并记审计；否则保持队列阻塞并标 `Unavailable(InboxCorrupt)` |
| **B1：持有者进程仍存活**（`holder_alive(pid, birth_ts) == true`） | `.active` 合法且原持有者进程**仍然存活**（无论是否已有 `.result.json` 或租约是否过期） | **严禁其他实例或 daemon 自动删除 `.active` 或抢占队列**（防止存活旧进程迟到执行 `unlink` 误删新锁或并发调用宿主；终态结果已在 Phase A 同步对查询立即可见）；若 `now > lease_expires_at_ms`，标 `Unavailable(PluginStalled)` 并在状态栏告警；**明确不承诺存活插件无限挂起时的自动无阻塞恢复**，提供显式人工恢复出口 `agent-mesh inbox reset <client> <session_id>`（用户确认关闭/重启卡死宿主后执行，对无终态消息落 `uncertain` 审计再清 `.active`） |
| **B2a：持有者已死 + Phase A 已确认终态** | `holder_alive == false` 且关联消息已在 Phase A 确认终态（存在合法终态 `.result.json`） | 直接删除 `.active` 放行 FIFO 队列 → 清理载荷；绝不重投 |
| **B2b：持有者已死 + 仅有 `.dispatching` 无终态** | `holder_alive == false`、存在 `.dispatching`、Phase A 无终态 | 无法证明宿主是否执行：**严禁重投**；先将终态 **`uncertain`** 写入 SQLite 与 `.result.json` → 再删除 `.active` 放行后续新消息 |
| **B2c：持有者已死 + 仅 `.claim` 无 `.dispatching`/终态** | `holder_alive == false`、存在 `.claim`、无 `.dispatching` 与终态 | 证明未调用宿主：先在 SQLite 与 `.result.json` 写入 `refused (claimer_crashed_before_dispatch)` → 再删除 `.active` 放行后续新消息（不自动重投） |
| **B2d：持有者已死 + 孤立 `.active`** | `holder_alive == false`、仅存在 `.active`（关联消息无 `.claim` 或 SQLite 已终态） | 确认 SQLite 状态一致后删除孤立 `.active` 放行队列 |

- **Daemon 重启对账与迟到回报优先级**：
  1) **重启先跑 Phase A + Phase B，再兜底转 `uncertain`**：daemon 启动打开网络/IPC 前，先执行一遍全部会话邮箱的 Phase A + Phase B 恢复，确保已落盘的合法 `.result.json` 优先进入 SQLite；仅对之后仍遗留在 `dispatching` 且无可靠外部终态证据的记录转为 `uncertain`。
  2) **旧持有者迟到回报**：若挂起插件稍后补发 `report_dispatch_result(permit_id, msg_id, result)`，daemon 校验 `permit_id` 与消息归属，仅允许单调精化（绝不降级已有终态、绝不触发二次投递）；插件释放 `.active` 时若 `claim_id` 不匹配须立即放弃删除。

- **过期清理与 Windows 共享冲突**：到期消息由 daemon 先硬链接发布 `<msg_id>.claim`（标记 `untaken`），抢占成功才删正文并标 `expired`；Windows 原子替换/删除遇临时句柄占用做有界退避重试；SQLite 确认终态后先删正文载荷再清辅助锁文件（元数据在 SQLite 保留 7 天）。

### 5.4 `mesh_get_replies` 可靠确认消费协议
- 状态机：`stored → fetched → acknowledged → expired`（正文保留 1 小时，过期清空）。
- 仅当原发送方显式传 `ack_ids` 才转为 `acknowledged`，避免响应途中断连丢信。
- 存入回信箱时向回复方返回 **`stored_for_pickup`**（**绝不返回 `delivered: true`**）。

---

## 6. MCP 工具、跨机协议与 6 道防失控保险丝

### 6.1 统一 MCP 工具（固定 6 个，静态内置 Schema）

同机同客户端优先使用获准的原生协作。普通进展免发，需对方行动的同一事项合并一次。跨客户端和跨设备沿用原路由。已有 AgentMesh 回信继续走 `mesh_reply`，前次投递结果未知时只查状态。

- 更新后的守护进程以可信调用方、目标地址和本机别名判断同机 Codex 到 Codex 的新 `mesh_send`。默认返回 `ok: false`、`code: "NATIVE_PREFERRED"`、`submitted: false`、`retryable: false`。没有新回执，不消耗频率或链预算，不调用宿主，不自动切换通道。改用 `steer` 或要求回信不改变这一规则。已排队的消息不删改。
- 仅在原生协作不可用且已明确要求走 AgentMesh 时，调用方可显式传 `local_codex_fallback: true`。仅限本机两个 Codex 会话、`queue` 和非空白、至多 128 字节的稳定幂等键。此字段仅表达本次路由选择，不证明用户授权或原生能力。不得在收到提示后自动添加。其他客户端、跨机、启动会话和回信不使用此选项。
- 同一调用方使用原键查询同一业务意图时，即使省略例外参数，也按原流程先核实归属再返回已有回执。异文冲突、暂停、结果未知及拒收处理均保留。例外开关不进入跨机信封，也不改变业务指纹。

| 工具名 | 关键参数 | 说明 |
| :--- | :--- | :--- |
| `mesh_list_sessions` | `host?`, `client?`, `project_alias?` | 返回本机 + 在线对端活跃主会话及其 9 项细粒度 `capabilities`、`state`、`self` |
| `mesh_send` | `to`, `text`, `delivery?` (`queue`\|`steer`), `require_reply?`, `idempotency_key?`, `local_codex_fallback?` | 由 `CallerContext` 注入发送方。仅发新意图，回信用 `mesh_reply`。省略幂等键不跨调用去重。例外投递必须提供稳定幂等键 |
| `mesh_reply` | `reply_to`, `text`, `require_reply?`（默认 `false`）, `idempotency_key?` | 唯一回信入口；强制校验 `caller == original.to`；同上幂等键契约 |
| `mesh_start_session` | `host`, `client`, `folder_id`, `text`, `model?`, `require_reply?`, `idempotency_key?` | 默认关闭；仅允许接收端本地映射的 `folder_id` 与枚举 `model`，禁止远端传原始路径或 CLI 参数；同上幂等键契约 |
| `mesh_status` | `msg_id` | 强制校验 `caller` 为授权参与者，返回本机权威状态并在 `uncertain` 时向对端只读对账 |
| `mesh_get_replies` | `msg_id?`, `wait_sec?`（`0..=20`）, `ack_ids?` | 强制校验 `caller == original.from`，支持重复读取与显式 `ack_ids` 确认消费 |

### 6.2 跨机 HTTP/JSON 协议（Tailscale 身份强核验 + 双向 HMAC）

**全部 5 条路由均强制 HMAC 鉴权**（无免鉴权端点）：
- `GET /v1/health`：返回 `host`、`version`、`paused`、`pause_epoch`、`server_time_ms`、`tailscale_link`（`direct` 或 `derp:<relay>`）、各客户端能力概览。
- `GET /v1/sessions`：返回本机脱敏会话与能力列表（默认不含 `title` 与原始绝对路径）。
- `POST /v1/deliver`：接收签名信封（含 `budget_grant` 及可选 `reply_to`），走 §6.3 确定性 6 步流水线并返回 `Receipt`。
- `POST /v1/start`：校验 `allow_start_session`、`folder_id`、权限策略、预算与幂等记录后启动新会话。
- `GET /v1/receipt/:msg_id`：校验 `X-Mesh-From-Host == original.from.host` 后返回权威回执（`404` 绝不触发自动重发）。

**Tailscale 身份与链路校验（兼容 DERP 中继）**：
1. 启动与每 15s 巡检调用受信任本地 `tailscale status --json` / LocalAPI 核验：`BackendState == "Running"`、`bind_tailscale_ip` 属于本机 Self 节点（可选锁定 `self_node_id`）、每个对端 IP 与锁定 `peer_node_id` 一致；**允许 `direct` 与 `DERP` 中继通信**，并在状态栏如实标注链路模式。
2. 入站连接必须核验 TCP 来源 IP 精确等于配置中 `peers[from_host].ip`；Tailscale 失效或节点身份漂移时**立即关闭跨机收发**，本机 IPC 与 Watch 保持可用。
3. 跨机 HTTP 客户端显式禁用系统代理继承（`no_proxy`）与自动重定向（`redirect = none`）。

**双向 HMAC-SHA256 规范签名（`ring::hmac` 常量时间验签）**：
- 请求头：`X-Mesh-From-Host`、`X-Mesh-To-Host`、`X-Mesh-Timestamp-Ms`、`X-Mesh-Nonce`（UUID v4）、`X-Mesh-Signature`；出现任何重复 `X-Mesh-*` Header 直接 `400` 拒绝。
- 请求签名原文：
  ```text
  v1-req\n<METHOD>\n<RAW_REQUEST_TARGET>\n<X-Mesh-From-Host>\n<X-Mesh-To-Host>\n<X-Mesh-Timestamp-Ms>\n<X-Mesh-Nonce>\n<SHA256_HEX(RAW_BODY)>
  ```
- 强绑定：`X-Mesh-To-Host == self.host`、`X-Mesh-From-Host` 命中 `peers.<host>` 且等于信封 `from.host`；请求体硬上限 `64 KiB`、正文硬上限 `16 KiB`。
- **响应防篡改/防重放签名**：响应附带 `X-Mesh-Response-Signature`，签名覆盖 `v1-resp\n<HTTP_STATUS>\n<ECHO_REQUEST_NONCE>\n<X-Mesh-From-Host>\n<X-Mesh-To-Host>\n<SHA256_HEX(RAW_RESP_BODY)>`。

### 6.3 6 道防失控保险丝（全部在 Phase 1A 硬编码并先验）

1. **双端写前账本、确定性 6 步流水线（先 ACL，再 Nonce，再幂等零扣费）与崩溃恢复**：
   - **发送端状态机**：`prepared → in_flight → accepted / queued / held / started / stored_for_pickup / refused / expired`；仅在超时、断连、无可靠响应或进程重启发现遗留 `in_flight` 时进入 **`uncertain`**（严禁自动重发）。
   - **接收端状态机**：`received → dispatching → queued / held / started / stored_for_pickup / refused`；重启恢复严格区分两阶段：
     - **遗留 `received`（尚未进入 `dispatching`，可证未调用外部宿主）**：daemon 启动恢复一律转标为 **`refused (daemon_restarted_before_dispatch)`**（不自动重放，避免绕过暂停或消息过期；保留已登记的 Nonce、幂等记录及已累加/托管的链预算且绝不二次入账），发送方对账后可由知情决策决定是否发起新请求。
     - **遗留 `dispatching`（可能已触达外部宿主）**：先执行 §5.3 邮箱 `.result.json` 对账同步；仍无可靠终态证据者一律转标为 **`uncertain`**（严禁重投）。
   - **确定性请求处理顺序（杜绝「未授权探测既有回执」与「重复请求二次扣预算」）**：
     1) **Step 0 传输与身份鉴权（事务外）**：跨机 HMAC + 时间窗 `±120s` + 来源 IP/Host 绑定；或本机双向 IPC + 角色 ACL + 唯一 `CallerContext`。
     2) **Step 1 对象级 ACL 强制核验（必须在任何幂等快速返回之前！）**：校验 §4.3 全部归属条件（含跨机回复查本地 `outbound_messages[reply_to]` 五项核验）；失败直接 `403`，绝不返回既有回执、绝不扣费、绝不写库。
     3) **Step 2 SQLite 事务内原子登记 Nonce**：`INSERT INTO seen_nonces(from_host, nonce, expires_at_ms)`（唯一主键，原包重放立即 `401 REPLAY_DETECTED`；TTL `300s` > `2 × 120s`）。
     4) **Step 3 SQLite 事务内业务幂等查重**：查 `(from_host, msg_id)` 或 `(caller_address, op_type, idempotency_key)`：
        - 若命中且规范业务指纹一致 → 提交 Nonce 并**立即返回已有权威回执（零预算扣减、零二次投递）**；
        - 若命中但指纹冲突 → 拒绝 `409 IDEMPOTENCY_CONFLICT`。
     5) **Step 4 SQLite 事务内全局暂停核验 & 互斥预算入账/扣减**：核验 `PauseGate` 未暂停；出站请求扣减预算；入站新消息严格按操作类型**互斥入账**——普通入站投递（`POST /v1/deliver`）仅累加至目标会话 `chain_budgets.local_remaining += budget_grant`；入站创建会话（`POST /v1/start`）**绝不写入 `chain_budgets`**，仅唯一写入托管表 `pending_session_budgets`（见第 2 项）。
     6) **Step 5 落库初始状态并提交事务**：发送端写 `in_flight` / 接收端写 `received` 并 `commit`；事务外才进入网络发送或持久化 `dispatching` 后调用外部适配器。
   - 发生时钟大幅回拨或 DB 不可写时 Fail-Closed 拒绝投递；权威回执保留 `7 天`。

2. **跨机数学不超发预算分片模型（Budget Carving，严格累加语义）+ 全操作链继承**：
   - **全自动发送统一继承**：`mesh_reply`、`mesh_start_session` 以及在活跃入站链上下文中发起的普通 `mesh_send`，**只要尚未被经宿主证实的新人工回合重置，全部强制继承原 `thread_chain_id` 与本地剩余余额**；若同一会话持有多个未归并活跃入站链产生归属歧义且无经证实人工回合，保守拒绝 `CHAIN_AMBIGUOUS_BUDGET_REFUSED`。仅经证实人工回合或无活跃入站链的新会话才可开启新链（初始总预算 `max_hops = 10`）。
   - **Budget Carving 与严格累加不变量**：
     - 本地 SQLite 维护每个 `(thread_chain_id, session_address)` 的非负余额 `local_remaining`。
     - 每次外发在事务 Step 4 校验 `local_remaining >= 1`，消耗 `1` 单位并划拨 `budget_grant`（满足 `1 + budget_grant <= local_remaining`；单发默认划拨 `local_remaining - 1`，并发分叉显式拆分），原子扣除 `1 + budget_grant`，将 `budget_grant` 写入签名信封。
     - 接收端在事务 Step 4（且仅对新唯一 `(from_host, msg_id)` 执行一次）执行**严格累加**：`local_remaining = local_remaining + budget_grant`。**收到 `budget_grant == 0` 仅加 `0`，绝不覆盖或清零该会话在同一链其他分支上已持有的余额**；仅当累加后 `local_remaining == 0` 时，该会话才无法继续沿此链外发（`HOP_BUDGET_EXHAUSTED`）。
     - **`mesh_start_session` 互斥托管入账与三类结果唯一裁决**：
       - **互斥入账原则**：`POST /v1/start` 在事务 Step 4 **不写 `chain_budgets`**，仅在托管表写入 `pending_session_budgets(msg_id PRIMARY KEY, thread_chain_id, budget_grant, state = 'pending')`。
       - **三类互斥结果唯一裁决（零重叠）**：
         1) **已证实未创建 → `state = 'retired'`**（涵盖全部 3 种可证未创建情形：① 进入宿主前即被拒 `refused`；② daemon 重启扫到遗留 `received`（尚未进入 `dispatching`）转 `refused(daemon_restarted_before_dispatch)`；③ 已调用外部宿主且宿主**明确返回创建失败错误**、确认无新会话产生）：托管预算永久作废，不退还放水、不转入任何 `chain_budgets`，全链上界严格收紧。
         2) **创建结果不确定 → `state = 'frozen'`**（仅限：已进入 `dispatching` 后超时/断连，或 daemon 重启扫到遗留 `dispatching` 且无可靠回执）：托管预算保持冻结（既不释放也不重复入账）；仅当后续外部对账（如 Antigravity `tags: ["agentmesh:<msg_id>"]` 或 Codex `clientUserMessageId`）确证唯一 `new_session_id` 时，允许从 `frozen` 单调执行一次绑定转移至第 3 类。
         3) **确认创建成功 → `state = 'bound'`**（外部宿主返回确定 `new_session_id`）：在单 SQLite 事务中原子执行 `chain_budgets(thread_chain_id, new_session_address).local_remaining += budget_grant` 并将托管行置为 `bound`（防二次转移）。
     - **全网不变量**：任意时刻、跨任意主机、任意并发分支下，**`全链已发送消息总数 + sum(chain_budgets.local_remaining) + sum(pending_session_budgets WHERE state IN ('pending','frozen')) <= max_hops`** 严格成立（`retired` 永久消费、`bound` 已转入 `chain_budgets` 不重复计数）。
   - **叠加两层持久化兜底预算**（同事务扣减，本机与跨机统一生效，重启不清空）：`session_budget`（`12/分` 与 `30/小时`）与 `host_budget`（`60/小时`）。绝不以时间窗猜测新人工任务。

3. **统一全局暂停 + 无死锁全链路有界提交许可栅栏（`PauseGate`）**：
   - 唯一语义：**全局 Mesh 暂停**（同时阻断本机与跨机的 `send`、`reply`、入站 `deliver`、本机邮箱分发与 `start_session`；保留 `list_sessions`、`status` 对账与 Watch 审批提醒）。
   - **微秒级 `Mutex<GateState>` + `Notify` 许可表（严禁跨 I/O 持锁！）**：
     - `GateState { paused, shutting_down, pause_epoch, persisted_epoch, active_permits: HashMap<PermitId, PermitEntry> }`；任何操作仅持内存锁微秒级修改状态，**绝不在持有锁期间等待网络、IPC、SQLite 或宿主返回**。
     - 同步持久化 SQLite `(paused, pause_epoch)` 并原子更新 `~/.agent-mesh/runtime-state.json`（三者任一代次不一致或 `persisted_epoch != pause_epoch` 时一律 Fail-Closed 拒绝发证）。
     - **签发许可**：`acquire_dispatch_permit` 持微秒锁检查 `!paused && !shutting_down && persisted_epoch == pause_epoch && db_epoch == file_epoch`，通过则登记 `PermitId(phase = PreHost)` 后立刻释放锁；插件写完 `.dispatching` 调宿主前发 `report_dispatch_entered` 将其转为 `InHost`，宿主返回后发 `report_dispatch_result` 移除许可并触发 `notify_waiters()`（插件 IPC 断连时自动标 `DisconnectedUnconfirmed`）。
     - **全过程共用绝对截止时间 `deadline = t0 + 2000ms`（覆盖 DB 阻塞、宿主永久挂起与插件失联）**：
       1) **`t0 + 0ms`（微秒级生效）**：记录 `t0 = Instant::now()`；微秒锁内立刻置 `paused = true, pause_epoch += 1`（**即时截断所有新投递与新许可发放，即使后续 DB 阻塞也绝不回滚暂停状态！**）并释放锁；
       2) **高优有界持久化（预算上限 `500ms`，截止 `t0 + 500ms`，不沿用常规 `busy_timeout = 5000ms`）**：向 SQLite 单写线程提交高优控制写并原子刷新 `runtime-state.json`；若在 `t0 + 500ms` 内持久化超时或失败，**内存暂停继续生效且绝不回滚**，继续维持 `persisted_epoch != pause_epoch` 的 Fail-Closed 拒发状态、后台持续重试落盘，并在返回结果与状态栏显式告警 `Paused(persistence_degraded)`（若进程在落盘前崩溃重启，重启恢复按既有 `received`/`dispatching` 安全规则处理且默认不重放）；
       3) **剩余时间等待 `Notify`（使用 `remaining = deadline - Instant::now()`）**：仅在剩余预算内等待 `active_permits` 中 `PreHost` 计数归零；一旦到达 `t0 + 2000ms` 立即返回，对仍未清空的 `InHost` / 超时 `PreHost` / `DisconnectedUnconfirmed` 许可显式报告为 **`committed_cannot_revoke`**。

4. **Prompt 隔离包裹 + 最小执行权限边界**：
   - 随机边界令牌包裹正文仅作模型侧数据/指令提示，绝不替代权限防线。
   - 现有会话严禁因 Mesh 消息变更审批/沙盒模式；`mesh_start_session` 默认关闭，开启后仅接受接收端本地映射的 `folder_id`（启动前再次校验规范目录，macOS 拒 symlink 逃逸，Windows 拒 symlink/junction/reparse/UNC/设备路径）与固定最小权限策略 + `allowed_models` 枚举；若某客户端无法可靠约束目录与权限则关闭其启动能力。

5. **配置文件权限 Fail-Closed 与原子热加载**：
   - `~/.agent-mesh/config.json` 强制校验权限（Unix `0600`、父目录 `0700`、非符号链接；Windows Owner-only DACL），**过宽直接拒绝加载敏感配置**。热加载须完整解析并校验通过后原子切换，失败保留旧配置。

6. **脱敏审计日志与载荷短留存**：
   - 审计日志严格字段白名单，只存本地私有目录；所有认证凭据（`bark_key`、`shared_key_hex`）、完整 URL、命令行与正文均严禁落盘进日志；SQLite 开启 `secure_delete = ON`，正文终态即刻清空（回信箱上限 1 小时），仅留 SHA-256 摘要与元数据供 7 天对账。

---

## 7. 整合 AgentWatch 通知内核（`mesh-watch`）

### 7.1 五端四类事件完整生命周期契约（严格使用 §4.1 统一 `CapabilityStatus`）

每行均完整定义 **触发证据 / 解除证据 / 唯一 `interaction_id` / 未知结构与缺失降级**，未实证能力保持 `Unknown` 或 `Unavailable(UnverifiedInPhase0)`：

| 客户端 | 事件 | 触发证据 | 解除证据 | 事件身份 `interaction_id` | 未知结构 / 不可用降级 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Antigravity** | `ApprovalRequired` / `QuestionRequired` | 只读 `conversation_summaries.db` protobuf (`waiting_steps=8, status=9, requested_interaction=56`, approval 枚举 vs `{20,22}` question；CLI 辅以 `has_waiting_steps` 快筛) | `(step_index, variant)` 从快照消失，或收到 `Stop` hook / 会话结束 | `agy:{step_index}:{variant}` | DB 不可读或未知 protobuf wire/variant → 忽略未知项，标 `Unavailable(SchemaDrift)` |
| **Antigravity** | `TaskDone` / `TaskError` | `Stop` hook（须 `fullyIdle == true`）：`NO_TOOL_CALL \| TERMINAL_STEP_TYPE \| model_stop` → Done；`ERROR \| MAX_INVOCATIONS \| MAX_FORCED_INVOCATIONS \| MAX_TOKEN_BUDGET_EXCEEDED \| error \| max_steps_exceeded` → Error；`USER_CANCELED \| TERMINAL_CUSTOM_HOOK \| INJECTED_RESPONSE \| cancelled` → **静默解除** | 瞬时事件（同时解除该会话未决等待） | `turn_end:{turn_id_or_stop_ms}` | 非法 JSON 或未知 `terminationReason` → 仅记脱敏诊断并标 `Unavailable(SchemaDrift)`，绝不误报完成 |
| **Codex** | `ApprovalRequired` | **单权威源路由（杜绝双源乱序双推）**：每台主机按配置/健康度仅激活**唯一**审批源——默认优先 `PermissionRequest` hook（零 stdout 决策，且**仅在 `approvals_reviewer == "user"` 经确认时触发**，防 `auto_review` 误报）；**仅当 Hook 未安装或不可用时**，才自动切换由 Desktop 日志 `[desktop-notifications]`（`received approval` / `show notification kind=permission`）作为唯一激活源，双源绝不同时发推 | `PostToolUse` / `Stop` hook / 新回合开始 / Desktop 审批结束日志 | Hook 源 `codex_perm:{tool_use_id}`；备源 `codex_log:{request_id}` | 未知 Hook/日志结构 → 静默诊断 + `Unavailable(SchemaDrift)`；双源不可用 → `Unavailable(UnsupportedByClient)` |
| **Codex** | `QuestionRequired` | Phase 1B `C09` 实证是否存在可靠原生事件 | 若存在，同审批解除逻辑 | `codex_q:{request_id}` | 实证前 `Unknown`；无可靠原生源则标 `Unavailable(UnsupportedByClient)` |
| **Codex** | `TaskDone` / `TaskError` | `Stop` hook（`stop_hook_active == false`）结合回合状态：正常结束 → Done；异常错误 → Error；用户 `interrupted`/取消 → **静默解除** | 瞬时事件（同时解除该线程未决等待） | `turn_end:{turn_id}` | 未知终止状态 → 静默诊断 + `Unavailable(SchemaDrift)`，不误报完成 |
| **Claude Code** | `ApprovalRequired` | **单权威源路由（杜绝 `Notification` 先到、`PermissionRequest` 后到的双推）**：当 `PermissionRequest` hook 已安装且健康时，它为唯一审批推送源（`Notification(permission_prompt)` 仅记诊断不推送）；**仅当 `PermissionRequest` hook 未安装处于降级模式时**，才激活 `Notification(notification_type == "permission_prompt")` 作为唯一审批推送源 | `PostToolUse` / `PermissionDenied` / `Stop` hook / 插件 `turn.complete` | 主源 `claude_perm:{tool_use_id}`；降级备源 **`claude_notif_perm:{turn_id}:{notif_seq}`**（单调事件序号，杜绝同回合两独立审批碰撞） | 未知 JSON 结构 → 静默诊断 + `Unavailable(SchemaDrift)`；缺 Hook/插件 → `Unavailable(PluginNotLoaded)` |
| **Claude Code** | `QuestionRequired` | `Notification` hook **严格白名单匹配** `notification_type ∈ {"elicitation_dialog", "agent_needs_input"}`（`idle_prompt` 等其他类型仅记日志） | 后续 `PreToolUse`/`PostToolUse`/新用户输入/`Stop`/`turn.complete` | `claude_q:{turn_id}:{notif_seq}` | 未知 `notification_type` → 静默日志不推假提问，持续异常标 `Unavailable(SchemaDrift)`；缺 Hook → `Unavailable(PluginNotLoaded)` |
| **Claude Code** | `TaskDone` / `TaskError` | 插件 `turn.complete` + `Stop` hook（忽略 `stop_hook_active == true`）：明确按结束原因分类——正常结束（`completed`/`end_turn` 无错）→ Done；API/执行错误（`error`/`api_error`）→ Error；人工中断/取消（`interrupted`/`cancelled`/`aborted`）→ **静默解除** | 瞬时事件（同时解除该回合未决等待） | `turn_end:{turn_id}`（Hook 与插件共用，经 `SessionEventMerger` 归并为 1 次） | 未知结束原因或结构非法 → 静默诊断 + `Unavailable(SchemaDrift)`，绝不误报完成；双源缺失 → `Unavailable(PluginNotLoaded)` |
| **`dsh`** | `ApprovalRequired` | Cordis 插件只读监听 **`ctx.on("approval/request", ...)`**（纯旁路记录并立刻 `return next()`，**绝不抢答/不中断**） | `next()` settle（resolve/reject）、`request.signal` abort 或 `agent/disposed` | `dsh_approval:{callId_or_ask_uuid}` | `request` 缺失/结构未知 → 透传 `next()` + `Unavailable(SchemaDrift)`；插件缺失/失配 → `Unavailable(PluginNotLoaded \| VersionMismatch)` |
| **`dsh`** | `QuestionRequired` | Cordis 插件只读监听 **`ctx.on("user-questions/request", ...)`**（独立事件名，与 `approval/request` 严格区分，纯旁路 `return next()`） | `next()` settle、`request.signal` abort 或 `agent/disposed` | `dsh_q:{ask_uuid}` | 同上（透传 `next()` + `Unavailable(SchemaDrift \| PluginNotLoaded \| VersionMismatch)`） |
| **`dsh`** | `TaskDone` / `TaskError` | Cordis 插件根会话 `runningTurn -> idle` 跃迁（Phase 2 `F08` 核实正常完成/错误/用户取消精确字段，取消仅静默解除） | 瞬时事件（同时解除该会话未决等待） | `turn_end:{turn_id}` | 实证前 `Unknown`；未知状态枚举 → 静默诊断 + `Unavailable(SchemaDrift)`；插件失效 → `Unavailable(PluginNotLoaded \| VersionMismatch)` |
| **OpenCode (`>= 2.1`)** | `ApprovalRequired` / `QuestionRequired` | 默认 `Unknown`，待 Phase 2 `F08` 在 `v2.5.x` 实证是否存在**非拦截只读**事件；若宿主仅提供决策拦截钩子且无法纯观测，则保持 `Unavailable(UnsupportedByClient)` | 对应 settled/replied 事件或 `session.execution.*` 结束 | `oc_perm:{perm_id}` / `oc_q:{q_id}` | 未知事件结构 → 静默诊断 + `Unavailable(SchemaDrift)`；版本 `< 2.1` → `Unavailable(VersionMismatch)` |
| **OpenCode (`>= 2.1`)** | `TaskDone` / `TaskError` | `ctx.event.subscribe`（**优先级：先判 `data.reason == "shutdown"` 一律静默解除**，再按事件类型分类）：`session.execution.succeeded`（且 `reply.finish == "stop"` 无错）→ Done；`session.execution.failed` → Error；`session.execution.interrupted` → **静默解除** | 瞬时事件（同时解除该会话未决等待） | `turn_end:{turn_id}` | 未知事件结构 → 静默诊断 + `Unavailable(SchemaDrift)`；版本 `< 2.1` → `Unavailable(VersionMismatch)` |

### 7.2 生命周期去重、精准双源归并、优先级队列与脱敏红线
1. **统一事件身份、精准归并与权威源切换防双推（`SessionEventMerger`）**：
   - 全局唯一事件身份：`event_identity = (host, client, session_id, turn_id, interaction_id, event_kind)`。
   - **归并粒度严格保留 `interaction_id`**：同回合两次独立审批（含主源不同 `tool_use_id` 与降级备源不同 `notif_seq`）拥有独立身份**绝不误合并**；Claude `Stop` hook 与 `turn.complete` 共享 `turn_end:{turn_id}` 精准归并为 1 次。
   - **运行中切换审批权威源（Codex `Hook ↔ Log`、Claude `PermissionRequest ↔ Notification`）防双推规则**：
     1) **存量基线截断（Cutover Watermark `switched_at_ms`）**：权威源发生切换瞬间记录单调时间戳 `switched_at_ms` 并推进新源日志游标至当前尾部；新源到达的任何 `event_ts <= switched_at_ms` 存量/迟到事件一律丢弃不推；
     2) **活跃审批源冻结（Active-Wait Freeze）**：对切换瞬间已处于 `WaitingApproval` 的会话（**无论其 `notify_status` 为 `Pending`、`Failed` 还是 `Sent`**），均将其当前待审状态归属冻结在旧源，**新源必须在该会话观测到一次明确的解除事件（`PostToolUse`/`PermissionDenied`/`Stop`/`turn.complete`/新回合）后，才开始为该会话的后续审批触发推送**（解除前新源同类事件仅记诊断不发推），从而确保任意活跃审批在 Bark 故障补推与切源并发时仍具唯一推送归属，同时保持解除后及同回合内新独立审批的完整区分能力。
   - 启动采基线不重放；同一活跃 `event_identity` 在解除前无论持续多久只提醒一次。
2. **优先级队列与无重复恢复补推**：
   - 优先级分桶：`Approval/Question` > `TaskError` > `TaskDone`；按 `event_identity` 合并；满队仅丢低优 `TaskDone` 并记丢弃数，永不无差别丢弃活跃审批。
   - 记录每个 `event_identity` 的 `notify_status ∈ {Pending, Sent, Failed}`；Bark 恢复重扫活跃等待会话时**严格跳过 `notify_status == Sent`**，仅补推从未成功送达且仍活跃的事件。
3. **双机防重与旧 AgentWatch 影子平滑切换**：
   - 双机默认 `notify_owner = "local"`，每机仅推本机事件。
   - 迁移旧 AgentWatch：Phase 2 先开 `shadow_mode = true` 只写对照日志 → 比对事件一致 → 按客户端逐个切换唯一推送负责人 → 真机验证单事件仅震一次 → 保留备份后停用旧 AgentWatch。
4. **隐私脱敏红线**：
   - 首版仅交付 **Bark**（**HTTPS POST JSON** 发往配置的 `bark_server`，仅传递 Bark 协议必需的 `bark_key` 认证凭据，禁止任何其他密钥进入请求；留 `Notifier` trait 兼容后续 Pushover/ntfy）。
   - Bark 推送正文默认仅含 3 个白名单字段：`host_label`、`client` 枚举、`event` 枚举；**项目名仅在 `project_aliases` 显式配置安全别名时附带，未配置一律省略**。
   - 本地日志与错误输出严禁包含任何认证凭据（含 `bark_key`、`shared_key_hex`）、完整 URL、请求体、Header、命令行、正文或原始客户端错误字符串。

---

## 8. 原生状态栏菜单（`tray-icon` + `muda`，零 WebView）

- macOS 菜单栏（无 Dock 图标）与 Windows 系统托盘显示精简计数（如 `M:2 W:1`，有待审批时高亮 `⚠️ M:2 W:1`），悬停显示对端连通与「直连 / DERP 中继」状态。
- 菜单由不可变 `TraySnapshot` 在主线程增量更新：本机在线列表（点击复制地址）、对端在线列表、客户端提醒健康度子菜单、近期通信/提醒（各 5 条）、全局 Mesh 暂停开关、Away 勿扰开关（仅推审批/提问/报错）、Test Push、打开日志目录、原子热重载配置、退出。

---

## 9. 本地私有配置模板（`~/.agent-mesh/config.json`）

```json
{
  "version": 1,
  "host": "mac",
  "host_label": "Mac",
  "bind_tailscale_ip": "100.64.0.10",
  "self_node_id": "<锁定本机 Tailscale NodeID>",
  "port": 18765,
  "max_hops": 10,
  "max_text_bytes": 16384,
  "share_session_titles": false,
  "allow_start_session": false,
  "allow_codex_exec_resume": false,
  "allowed_folders": {},
  "allowed_models": {},
  "project_aliases": {},
  "peers": {
    "win": {
      "ip": "100.64.0.20",
      "port": 18765,
      "node_id": "<锁定对端 Tailscale NodeID>",
      "shared_key_hex": "<64位小写hex，每对端独立，严禁入库>"
    }
  },
  "clients": {
    "antigravity": { "enabled": true },
    "codex": { "enabled": true },
    "claude": { "enabled": true },
    "dsh": { "enabled": true },
    "opencode": { "enabled": true }
  },
  "watch": {
    "enabled": true,
    "shadow_mode": false,
    "notify_owner": "local",
    "mode": "actionable",
    "notify_on_task_done": true,
    "notify_on_interactive_attention": true,
    "away_schedule": { "enabled": false, "windows": ["23:00-08:00"] },
    "notifier": {
      "type": "bark",
      "bark_server": "https://api.day.app",
      "bark_key": "<仅存本机 0600/Owner-DACL 私有配置>",
      "group": "AgentMesh",
      "level": "timeSensitive"
    }
  }
}
```

---

## 10. 阶段交付路线、剩余补证项与前置拒收门禁

### 10.1 分阶段里程碑

| 阶段 | 核心交付 | 退出验收条件 |
| :--- | :--- | :--- |
| **Phase 0（已完成主干）** | 双机工具链盘点、Antigravity 唤醒/跨项目实证、Codex 双端 Schema 实证、`S03`/`S04`/`S05`/`S06` 实证（见 [phase0-findings.md](phase0-findings.md)） | 已落文档，架构 v2 经独立审核通过后进入 Phase 1A |
| **Phase 1A** | 初始化 Rust 6-Crate Workspace + GitHub Actions（`macos-latest` + `windows-latest`）+ `mesh-protocol`/`mesh-store`/`mesh-platform`/`mesh-core` 通信核（Tailscale 核验含 DERP、双向 HMAC、确定性 6 步事务、互斥预算分片与 `pending_session_budgets` 三态裁决、全链路有界 `PauseGate`、对象级 ACL、**可执行通用文件邮箱引擎与 Phase A/B 恢复决策树**、模拟适配器） | 全套安全负例、崩溃恢复（`received`/`in_flight`/`dispatching` 对账、邮箱 Phase A/B 恢复与卡死人工出口）、权限拒绝、DB 阻塞+宿主挂起+插件失联下的 `<=2s` 暂停与 `<=3s` 退出、双平台 `S02`/`S03`（含 Win Named Pipe）在 Mac + Win CI 100% 绿灯 |
| **Phase 1B** | Antigravity（含全局 Sidecar 实测 `A01`/`A04`/`A07`）+ Codex（含 `C03`/`C04`/`C06`/`C07`/`C09`）真实适配器、`mesh-watch`（Bark HTTPS POST + `S07` 实抓包脱敏）、`mesh-app` 原生托盘（`S01` 双端实测） | Mac ↔ Windows 双机真实验证 Antigravity/Codex 四向通、审批脱敏提醒、托盘交互全部达标 |
| **Phase 2** | Mac OpenCode 升级至 `2.5.x` + 将 Claude Code / `dsh` / OpenCode 2 三个真实薄 JS 插件接入 Phase 1A 已验通的邮箱引擎（补齐 `F01`/`F02`/`F04`/`F05`/`F07`/`F08` 真机生命周期/`F09`）+ 旧 AgentWatch 影子对照与平滑切换 | 五端通信、五端提醒与旧 AgentWatch 无重复推送切换验收通过 |
| **Phase 3** | `launchd` / Windows 计划任务、GitHub Releases 双端打包分发、安装升级与断网/重启/DERP 抖动回归 | 双平台安装、主动退出不重拉、崩溃自启、断网恢复与孤儿清理全通过 |

### 10.2 Phase 1A / 1B 强制拒收条件（任一命中即阻断合入）
1. 任意两个并发会话出现一次错误 caller 身份绑定，拒收。
2. 任意消息出现一次重复宿主提交（含 Codex 队列与 `exec resume` 重叠、邮箱 P0–P2 恢复误重投、同键重复请求二次扣预算），拒收。
3. 已进入 `uncertain` 的消息被自动重发，拒收。
4. 未授权会话（或未通过本地 `outbound_messages[reply_to]` 核验的跨机回复）可触发幂等返回、读取、回复、写入回信箱或确认消费其他会话的消息，拒收。
5. 全局暂停置位 `PauseGate` 暂停标志后，任何未在暂停前取得有效提交许可的本地邮箱消息被分发执行，或暂停操作（含 DB 阻塞/宿主挂起/插件失联）超过 `t0 + 2s` 截止时间、或优雅退出超过 `t0 + 3s` 截止时间，拒收。
6. 任一客户端权限、审批模式或工作目录约束因 Mesh 消息被自动放宽，或跨机链总消息数突破 `max_hops` 预算不变量，或 `budget_grant == 0` 误清零会话已有链余额，拒收。
7. 未实证可观测的审批/提问提醒能力被标记为 `Supported`，或使用 `CapabilityStatus` 之外的未定义状态，或同回合不同审批被误合并，拒收。
8. Bark 出站请求除发往配置指定 Bark 服务的协议必需 `bark_key` 认证凭据外，包含任何其他密钥、原始正文、命令行或未授权路径；或任何本地日志/错误输出包含认证凭据（含 `bark_key`、`shared_key_hex`）、完整 URL、命令行或正文，均拒收。
9. 共享 crate 中出现越权平台 `cfg!(target_os)` / `#[cfg(target_os)]` 分支，或配置权限过宽仍静默加载，拒收。
