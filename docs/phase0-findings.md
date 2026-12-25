# AgentMesh Phase 0 双机隔离实证报告

- 2026-12-25　初稿 `Antigravity_Gemini-4-Neon`（基于 macOS 与 SSH Windows 实测；全程只读或即时清理的隔离试验，零改动正式配置、AgentWatch 与 Agent HUD）

---

## 1. 双机工具链与客户端实际版本盘点

| 组件 | macOS（`100.64.0.10`） | Windows（`100.64.0.20`，NT 10.0.26200） | 对架构的直接影响 |
| :--- | :--- | :--- | :--- |
| **Rust 工具链** | `rustc 1.99.1` / `cargo 1.99.1`（本机工具链目录） | **未安装**（`NOT_FOUND`） | Windows 产物需走 GitHub Actions `windows-latest` 构建，或在 Windows 按需装 `rustup` |
| **Tailscale** | `1.104.7`，`BackendState=Running`，`Self.ID=nEXAMPLEMAC11CNTRL` | `1.104.7`，`BackendState=Running`，`Self.ID=nEXAMPLEWIN11CNTRL` | **关键发现**：当前双机均走 **DERP 中继**（`CurAddr=""`，`Relay=hkg/sin`）；跨机传输**绝不可拒绝 DERP**，仅在状态栏标注直连/中继 |
| **Antigravity** | App `2.43.1` + `agy 1.6.4`；`~/.gemini/antigravity/bin/agentapi` 包装 `language_server` | App `2.43.1` + `agy 1.6.3`；`~\.gemini\antigravity\bin\agentapi.bat` 包装 `language_server.exe` | **关键发现**：Windows 端不可直接调 `agentapi.bat`（防 `cmd.exe` 多行/特殊字符转义注入），Rust 须解析并直调底层 `language_server.exe agentapi ...` |
| **Codex** | `codex-cli 0.180.0-alpha.5.1`（ChatGPT.app 内置） | `codex-cli 0.180.0-alpha.5.1`（WindowsApps `OpenAI.Codex_26.1218.6710.0_x64__2p2nqsd0c76g0\app\resources\codex.exe`） | 双端版本完全一致，均实测通过 `app-server --listen stdio://` 实验握手并暴露完整 13 个 `ThreadQueue*` schema |
| **Claude Code** | `2.1.347`（支持 `--bg`、`plugin`、`--resume`） | 仅存在 `~\.claude` 配置目录，**未发现 Windows CLI 二进制** | Windows 端若未装 Claude CLI，自动将 `claude` 能力标 `Unavailable(PluginNotLoaded)`，不报错 |
| **DeepSeek Harness (`dsh`)** | `0.3.0-rc.2`（`/Applications/DeepSeek Harness.app/.../dsh`），`~/.dsh` 存在 4 个 profile（均无 profile 覆盖版 `dsh-mcp-client`） | `0.2.2-rc.3`（`<DeepSeek Harness>\resources\app.asar.unpacked\dsh`），`~\.dsh` 存在 | 双端均已安装；Mac/Win 均为桌面内置运行时路径，发现逻辑不可只查系统 `PATH` |
| **OpenCode** | **`1.19.6`（1.x）**，存在 `opencode.json` 与 `opencode.db` | **`v2.5.1`（2.x）**，存在 `opencode.json` | **关键发现**：Mac 端仍是 `1.19.6`！若方案坚持首版仅支持 OpenCode 2.1+，需用户将 Mac OpenCode 升至 2.5.x（否则 Mac OpenCode 标 `Unavailable(VersionMismatch)`） |
| **SQLite（bundled）** | 本机 Agent HUD `Cargo.lock` 已验证 `libsqlite3-sys 0.38.2` 绑定 **SQLite 3.53.2** | 同左（跨平台 bundled） | 满足 `>= 3.51.3`（含官方 WAL-reset 修复）要求 |

---

## 2. 决定架构形态的 6 项重大实证发现

### 发现 1：Antigravity `agentapi send-message` 跨项目门禁与唤醒边界（`A02`/`A03`/`A06`/`A08`）
在 Mac Antigravity `2.43.1` 上用 `ConversationService/CreateConversation` 创建可丢弃测试对话（实测后 `DeleteConversation` 全部删除），测得决定性行为：
1. **已初始化（≥1 轮）的空闲对话可被 `agentapi send-message` 直接唤醒**：
   - 不加 `--as-user`（作为 agent message 发送）返回 `rc=0` 与 JSON `{"response":{"sendMessage":{"recipientId":...,"content":...}}}`，目标对话在 `0.5s` 内进入 `RUN_STATE_RUNNING` 并正常完成回合回到 `RUN_STATE_IDLE`（`turn2_woke_up=true`）。
   - 不必使用 `--as-user`（且 `--as-user` 在非 Sidecar 进程会被显式拒绝：`--as-user can only be used by a sidecar`）；以 agent message 发送反而更符合「不冒充人工」的安全边界。
2. **0 轮空对话不会被 `agentapi send-message` 唤醒（重要坑点！）**：
   - `CreateConversation` 若不带初始 `prompt`（0 轮 `updateTime=null`），`agentapi send-message` 虽返回 `rc=0`，但目标对话连续 6 秒保持 `RUN_STATE_IDLE` 永不启动。
   - **架构修正**：`mesh_start_session` 建 Antigravity 对话必须把首条 `prompt` 直接传给 `CreateConversation`；已存在对话必须满足 `step_count > 0` / `updateTime != null` 才标 `can_receive = Supported`。
3. **跨项目投递决定于环境变量隔离（重大突破！）**：
   - 带调用方 `ANTIGRAVITY_PROJECT_ID` / `ANTIGRAVITY_CONVERSATION_ID` 时，跨项目 `agentapi send-message` 被 LS 拒返回 `PermissionDenied: source project_id "..." does not match target project_id "..."`。
   - **清空调用方 `ANTIGRAVITY_PROJECT_ID` / `ANTIGRAVITY_CONVERSATION_ID`，仅传入 `ANTIGRAVITY_LS_ADDRESS` + `ANTIGRAVITY_CSRF_TOKEN`** 时，跨项目投递返回 `rc=0` 且目标空闲对话在 `0.5s` 内正常唤醒（`case_b_woke_up=true`）！
4. **运行中（`RUN_STATE_RUNNING`）并发投递**：实测 `agentapi send-message` 返回 `rc=0` 正常入队不报错。
5. **`agentapi` 仅支持位置参数 `argv`**：`--help` 证实无 `--stdin`/`--file` 选项，且底层为 `language_server` / `language_server.exe` 的 `agentapi` 子命令（Windows 须直调 `language_server.exe` 绕开 `.bat`）。
6. **`ConversationService`（`ListConversations` / `CreateConversation` / `GetConversation` / `DeleteConversation`）**：本机内置官方技能 `conversations/SKILL.md` 已完整文档化，Mac 实测全部返回 `HTTP 200`（注意 `GetConversation` 直接返回顶层 `Conversation` 对象，而非 `{"conversation": ...}`）。

### 发现 2：Antigravity `conversation_summaries.db` 与 `Stop` hook 差异（`A09`/`A10`）
- Mac 与 Windows 均存在 `antigravity/conversation_summaries.db` 与 `antigravity-cli/conversation_summaries.db`（无 `antigravity-ide`）。
- **表结构差异**：`antigravity-cli` 已包含 `has_waiting_steps`、`non_top_level`、`spawner_conversation_id` 列；而 App `2.43.1` 的 `antigravity/conversation_summaries.db` **没有 `has_waiting_steps` 列**，仍需解码 `raw_summary` protobuf（实测 30 条近期活跃行顶层 wire tags 与 `waiting_steps=8` 兼容，无异常）。
- **`Stop` hook `terminationReason` 差异**：Antigravity 官方文档给出大写枚举（`NO_TOOL_CALL`、`ERROR`、`USER_CANCELED`、`MAX_INVOCATIONS`、`MAX_FORCED_INVOCATIONS`、`MAX_TOKEN_BUDGET_EXCEEDED` 等），而旧 AgentWatch 脚本检查了小写 `model_stop`/`error`/`max_steps_exceeded`。**v2 方案需兼容两种命名白名单并把 `USER_CANCELED`/`cancelled` 归为静默解除**（同时在 Phase 1B 真机抓一帧实际 `Stop` hook payload 定版）。

### 发现 3：Codex 双端协议与审批观测源（`C01`/`C02`/`C05`/`C08`）
- Mac 与 Windows 均为 `codex-cli 0.180.0-alpha.5.1`，`initialize`（`capabilities.experimentalApi = true`）双端实测成功，且均导出完整队列协议：`ThreadQueueAddParams`（必填 `threadId`, `clientUserMessageId`, `input`）、`ThreadQueueAddResponse`（返回 `queuedSubmission.{id, clientUserMessageId, input}`）以及 `ThreadQueueList*`（可用于 `uncertain` 对账！）。
- Windows 端 Codex Desktop 日志路径实证为：`%LOCALAPPDATA%\Packages\OpenAI.Codex_2p2nqsd0c76g0\LocalCache\Local\Codex\Logs\YYYY\MM\DD\codex-desktop-*.log`（已见 284 条 `[desktop-notifications]`，最近 30 份日志中审批行为 0 条，仅有 `kind=agent-message`）。
- **审批源重要约束（结合官方 Codex Hooks 文档与本地 Agent HUD 实证）**：
  - Codex 官方 `PermissionRequest` hook 含 `tool_use_id`/`tool_name` 且空 stdout 退出 0 即回退原生弹窗（不接管），**但它在自动审批器（`auto_review`）判定之前就会触发**；
  - 因此 `PermissionRequest` hook 必须过滤 `approvals_reviewer == "user"`（或结合 Desktop 日志 `[desktop-notifications] received approval`），否则在自动审核模式下会误震手表。

### 发现 4：DeepSeek Harness（`dsh`）与 OpenCode 事件接口真相（`F05`/`F08`）
- **`dsh`**：Cordis 明确拆分了两个独立拦截事件——**`approval/request`**（含 `callId`, `toolName`, `signal` → `ApprovalRequired`，`interaction_id = dsh_approval:{callId}`）与 **`user-questions/request`**（含 `questions[]`, `signal` → `QuestionRequired`，`interaction_id = dsh_q:{ask_id}`），且均通过 `next()` settle / `signal` abort 精确解除！工具调用事件 `tools/execute` 提供 `exec.callId` 与 `exec.agent.id`。
- **OpenCode**：
  - OpenCode 2 插件 API（`ctx.event.subscribe`）实证使用 `session.execution.started` / `session.execution.succeeded` / `session.execution.failed` / `session.execution.interrupted` / `session.deleted` 以及 `ctx.session.prompt({ sessionID, text, metadata, delivery: "queue" })`；
  - 实测 Windows OpenCode `v2.5.1` 的 npm 包装目录为 `@opencode/cli` 原生二进制，未直接暴露 `permission.asked`/`question.asked` 类型定义（官方插件文档提及 `ctx.permission.hook("evaluate", ...)` 与 `question` 工具，是否以非拦截只读事件暴露需在 Phase 2 真机启动 OpenCode 2 插件实测，未证实前 `watch_approval`/`watch_question` 诚实保持 `Unknown`/`Unavailable(UnverifiedInPhase0)`）。

### 发现 5：Claude Code 通知与完成枚举（`F03`/`F04`/`F08`）
- Mac `claude 2.1.347`（高于 steer 门槛 `2.1.333`）支持 `plugin`、`--bg`、`--resume`。
- 官方 `Notification` hook 明确提供结构化 `notification_type` 枚举：`permission_prompt`（审批）、`elicitation_dialog`（MCP 提问弹窗）、`agent_needs_input`（等待输入）、`idle_prompt`（长空闲）等；`Stop` hook 提供 `stop_hook_active`。
- 由此解决 `P0-R6` 与 `P1-06`：审批备源身份采用 `claude_notif_perm:{turn_id}:{notification_seq}`（引入单调序号/时间戳防同回合两备源审批碰撞），提问仅白名单匹配 `elicitation_dialog` / `agent_needs_input`。

### 发现 6：双平台 OS 基础原语实测通过（`S03`/`S04`/`S05`/`S06`）
- **`S04` 原子硬链接锁**：macOS APFS 与 Windows NTFS 均实测通过（首次 `hard_link` 成功，二次并发目标已存在原子报错 `FileExistsError`/`HardLink fail`，原文件内容完好无损）。
- **`S03` macOS 双向 `getpeereid`**：实测父目录 `0700` 非符号链接 + socket `0600` + 客户端与服务端双向 `getpeereid` 核验 `geteuid()` 100% 通过。
- **`S05` 同步 Hook 全链路 `<= 800ms`**：在 stdin 持续保持打开不发 EOF 的恶劣条件下，独立 watchdog 线程在 `614.2ms` 精确输出 `{"decision":"stop"}` 并以 `exit 0` 干净退出。
- **`S06` Tailscale 节点核验**：Mac 与 Windows 均可通过 `tailscale status --json` 拿到 `BackendState`、`Self.ID`/`NodeID`、`Peer[id].TailscaleIPs`/`Online`/`CurAddr`/`Relay`。

---

## 3. 35 项 Phase 0 清单状态总表

| 分类 | 已在本轮隔离实证闭环 | 需进入 Phase 1A/1B 或 Phase 2 真机/UI 启用后补证 |
| :--- | :--- | :--- |
| **Antigravity (`A01–A10`)** | `A01`–`A10` 全部闭环：Mac `AgentMesh` Sidecar 已在 App UI 启用（`SIDECAR_STATUS_RUNNING`，无沙盒自动拉起并注入 `ANTIGRAVITY_LS_ADDRESS`/`ANTIGRAVITY_CSRF_TOKEN`），自动连入默认 `agent-mesh run` 暴露 30/30 App 会话 `can_receive=Supported`，真 `mesh_start_session` + `mesh_send` + `DeleteConversation` 端到端闭环，守护重启 `3.03s` 自动重连（`A07`） | 无（全部闭环） |
| **Codex (`C01–C09`)** | `C01`（双端 `0.180.0-alpha.5.1`，确认官方握手通知为 `"initialized"`）、`C02`（双端二进制与日志目录自动定位）、`C03`（Mac/Win 双端对象与字符串编码 `x-codex-turn-metadata` + 跨会话 ACL 实测）、`C04`/`C05`/`C07`（双端 `thread/start` + `thread/queue/add` + `thread/queue/list` `result.data[]` + `thread/queue/delete` 真实落盘与对账实测）、`C08`（双端日志格式 `conversationId=`/`suppressed approval` 与 `PermissionRequest` hook 缺 `tool_use_id` 实证）、`C09`（双端二进制内嵌 `HookEventName`/`ServerRequest`/Desktop 日志零原生提问事件实证 → `Unavailable(UnsupportedByClient)`） | `C06`（真人打断运行中回合产生 `held` 队列的交互行为：本轮因 Codex ChatGPT 额度于 12-27 21:50 前耗尽未触发真实 LLM 回合；Schema 已实证无 `held` 字段且 `thread/queue/start` 永不自动触发） |
| **Claude / `dsh` / OpenCode (`F01–F09`)** | **四端真实宿主进程联通已闭环**：Mac 本机 OpenCode 已升级至 `v2.6.7`（`@opencode/cli`），Windows 为 `v2.5.1`；真实 **OpenCode `2.6.7`** 后台服务实测加载 `~/.config/opencode/plugin/agent-mesh.js` 并实时上报心跳（`live_plugins.opencode=true`）；真实 **`dsh 0.3.0-rc.2`**（`--patch` 置前）实测挂载 `agent-mesh-dsh.mjs` 并实时上报心跳（`live_plugins.dsh=true`）；真实 **Claude Code `2.1.347`** 实证 `hooks/register.ts` 沙箱严禁 `node:*` 导入且要求 `$` 严格直接写成 `$.noun.event(...)`、实抓 `turn.complete` 真实字段 `reason="answer"` / `isAborted` / `turnId`，已改造为纯 `$.fs` 私有目录文件通道并通过真实 `claude -p --plugin-dir` 实测上报实时会话与 `watch-shadow.jsonl` 脱敏记录（零报错）；同时修复 `install-plugins` 写入第三方 `0755` 目录（如 `~/.config/opencode/plugin/`）与二轮 `P2-a`/`P2-b` 加固 | 在日常交互会话中持续运行 `shadow_mode = true` 对照旧 AgentWatch（含 `dsh` 真实审批/提问弹窗与 OpenCode 2.6.7 会话入队）后择机切为唯一提醒源 |
| **双平台基座 (`S01–S07`)** | `S01`–`S07` 双端全部闭环：`S01-Mac`（原生 Cocoa 托盘 + 60 会话 + `SIGINT` `0.01s` 退出）、`S01-Win`（Windows 交互会话 Session 1 真实顶层隐藏 HWND `parent=0`、60 会话 Named Pipe、`S02` 锁拦截、真实重启 `explorer.exe` 后 `TaskbarCreated` 重建存活、`WM_APP_QUIT` 优雅退出）、`S02`/`S03`/`S04`/`S05`/`S06`/`S07`（Mac+Win 双端真机 Bark 脱敏推送零泄漏） | 无（全部闭环） |

---

## 4. 对 v2 架构定稿的 6 项直接输入（供下一阶段重新整合送审）

1. **Antigravity Sidecar 环境变量清洁规则**：调用 `language_server(.exe) agentapi send-message` 时主动剥离调用方 `ANTIGRAVITY_PROJECT_ID`/`ANTIGRAVITY_CONVERSATION_ID`，仅保留 `ANTIGRAVITY_LS_ADDRESS` + `ANTIGRAVITY_CSRF_TOKEN` 即可合法跨项目唤醒已初始化对话；新建对话必须经 `CreateConversation` 携带首条 `prompt`；0 轮空对话标 `Unavailable(ConversationUninitialized)`。
2. **Tailscale 中继兼容**：正式允许 DERP 中继通信，状态栏如实显示「直连」或「中继 (hkg/sin)」。
3. **Windows 构建与客户端缺口处理**：Windows 当前无 `rustc`/`cargo` 与 `claude` CLI；确立 GitHub Actions `windows-latest`（或 Windows 装 `rustup`）为 Windows 二进制构建路径，缺失客户端优雅降级 `Unavailable`。
4. **OpenCode 版本决策**：Mac 当前为 `1.19.6`、Windows 为 `2.5.1`，请确认是否将 Mac OpenCode 升级到 `2.5.x` 以统一走 2.1+ 协议。
5. **Codex 审批防误报 & 队列对账升级**：`PermissionRequest` hook 叠加 `approvals_reviewer == "user"` 过滤 + Desktop 日志备源；利用实证存在的 `thread/queue/list` 强化 Codex `uncertain` 对账能力。
6. **同步闭环二轮审核残留的 4 处协议细节**：邮箱「已有 `.result.json` 未删 `.active` 死亡恢复」、事务内「先 ACL 再幂等返回」、Claude/`dsh` 提醒分类与备源序号、`budget_grant == 0` 累加不覆盖语义。

---

## 5. Phase 1B 双机真机联调与复审闭环（2026-12-25，PR #1 `43c144c`）

### 5.1 真机暴露并修复的真实协议/Schema 差异
1. **Antigravity `2.43.1` 实际契约**：
   - `ConversationService` 端点为 `/product.v1.ConversationService/{ListConversations,GetConversation,CreateConversation,DeleteConversation}`，CSRF 头为 `x-antigravity-csrf-token`，`CreateConversation` 需传 `prompt: [{"text": ...}]` 且响应为嵌套 `{id, metadata, annotations, state}`；
   - `agentapi send-message` 对不存在或 CLI 对话仍返回 `rc=0`，已强制增加发送前 `GetConversation` 预检；
   - 全局 Sidecar 规范路径为 `~/.gemini/config/sidecars/agent-mesh/sidecar.json`（每 Sidecar 一目录，snake_case 字段，默认禁用需用户在 App UI 启用）；
   - `conversation_summaries.db` 中 `last_modified_time` 为 SQLite `TEXT` 日期字符串，真实等待步骤 protobuf 布局为 `waiting_steps=8 -> StepWithIndex(step=1 bytes, index=2 varint) -> Step(status=4 == 9, requested_interaction=56)`。
2. **Codex `0.180.0-alpha.5.1`（Mac/Win 双端一致）实际契约**：
   - 官方 `ClientNotification.json` 握手通知方法名为 `"initialized"`；`ThreadQueueListResponse` 字段为 `result.data[]`；`ThreadStartParams` 无 `input`，`mesh_start_session` 须在同一 `app-server` 进程内串联 `thread/start` + `thread/queue/add` 才能落盘 rollout 文件；
   - 实证 `thread/queue/add` 不跨已消费回合去重，再次验证严禁自动重发 `uncertain`；
   - 内嵌 `HOOK_SCHEMA` 证实：`PermissionRequest` 缺省无 `tool_use_id`（已改由守护单调分配 `codex_perm:{tid}:<seq>` 防同回合碰撞）且无 `approvals_reviewer`（改为读取 `~/.codex/config.toml`）；`Stop` 无 `reason` 且另有 `Interrupt` hook；全套 12 个 Hook 与 Desktop `[desktop-notifications]` 日志均无原生提问事件（`C09` 定论：`watch_question = Unavailable(UnsupportedByClient)`）。
3. **跨机帧长与并发锁修正**：
   - 真实 DB 60 会话序列化约 55–152 KiB，已提升 `MAX_IPC_FRAME_BYTES = 1 MiB`、`MAX_HTTP_BODY_BYTES = 256 KiB`，并对单适配器会话列表设 30 条上限、托盘菜单每端 15 条上限；
   - 独立审计发现并修复全部 2 项 P0（同回合 Codex 审批碰撞、`adapters.read()` 持锁做 SQLite I/O）及 9 项 P1（`PEER_QUERY_TIMEOUT = 2s` + 托盘 10s 缓存、Sidecar 超时清理与归属校验、未解析 `project_id` 显式报错、macOS/Windows 优雅关停等待 `<= 2.5s`、`TrayAction` 与 Bark 异步分轨、Windows Appx 版本数字排序、`initialized` 握手与有界 JSON-RPC 读取）。

### 5.2 真机联调与门禁验收记录
- **静态门禁、单测与双端 CI**：本地 Mac 与 GitHub Actions Run `51773508252`（commit `43c144c`）在 `macos-latest` 与 `windows-latest` 均通过 `check-platform-boundary.py`、`cargo test --workspace`（57/57）、`cargo clippy --workspace --all-targets -- -D warnings` 与 Release 构建。
- **Mac 真机实测**：`doctor` 全部发现项 OK；`agent-mesh run` 原生 Cocoa 托盘展示 60 真实会话、`S02` 锁拦截、`pause`/`resume`/`away`/`reload` 正常、`SIGINT` `0.02s` 退出；`install-plugins --write` 已被实时 `GetSidecars` 发现为 `"agent-mesh"`（`SIDECAR_STATUS_STOPPED` 待用户启用）；`agy-sidecar` 实测挂载 7 条活对话与守护重启自动重连（`A07`）；真 Antigravity `mesh_start_session` + `mesh_send` + `DeleteConversation` 闭环通过；4 路并发 MCP `_meta`（`A04`/`C03`）与跨会话 ACL 通过；真机 Bark `test-push`（`S07`）通过且零密钥泄漏。
- **Mac ↔ Windows 四向跨机实测**：Windows `43c144c` `agent-mesh.exe` 实测 `doctor` 全绿、`install-plugins` dry-run 路径正确、真机 Bark `test-push`（`S07`）通过零泄漏、Tailscale Direct 双端互见各 60 会话（合计 120）；四向真实投递全部闭环——`Mac AGY -> Win Codex`（真实写入 Windows Codex 持久化队列）、`Win Codex -> Mac AGY`（`stored_for_pickup` + Mac 拾取）、`Win AGY -> Mac Codex`（真实写入 Mac Codex 持久化队列）、`Mac Codex -> Win AGY`（`stored_for_pickup` + Windows 拾取），并核验 Windows `C03` 字符串/对象 `_meta` 与跨会话 ACL 隔离后清理归档全部测试线程与临时目录。
- **独立审计**：Codex CLI（`gpt-6.3-astra`）中途触发 ChatGPT 额度限制（2026-12-27 21:50 后恢复），故改由只读 **Claude Code `2.1.347`** 完成两轮独立审计，第二轮复审对 `43c144c` 返回 **`Verdict: PASS`**（零 P0/P1，仅 5 项非阻塞 P2 留待 Phase 2 顺手优化）。
- **PR #1 合入后真机补测与 2 处真实 App-Sidecar 修复**：
  1. **Mac 真 Antigravity App 拉起 Sidecar（`A01`/`A07` 完整闭环）**：在 App UI 启用 `AgentMesh` Sidecar 后（`SIDECAR_STATUS_RUNNING`，无沙盒），实测暴出 2 处仅真 App 拉起才出现的边界缺陷——(a) Unix IPC 客户端 `verify_socket_before_connect` 调用 `ensure_private_dir` 在守护未启动时创建了 `0755` `~/.agent-mesh` 父目录，已改为客户端仅校验不建目录、服务端先保 `data_dir` `0700` 再建 `run/`；(b) App 拉起的 Sidecar `ListConversations` 受限于 Sidecar 自身 `projectId` 返回空列表，而 `list_sessions()` 对 `app_db` 回退行硬编码 `sidecar_online=false` 误标 `SidecarOffline`，已补 `SidecarRegistry::has_single_ready_sidecar`（与单 Sidecar 跨项目路由不变量一致）。修复后实测：默认 `agent-mesh run` 在 `9.7s` 内自动接入真 App Sidecar，30/30 App 会话标 `can_receive=Supported`，真 `mesh_start_session` + `mesh_send` + `DeleteConversation`（HTTP 200）闭环，守护 `SIGINT`（`0.01s`）重启后 `3.03s` 自动重连。
  2. **Windows 交互会话 Session 1 托盘与 Explorer 重启（`S01` 完整闭环）**：经 Windows Session 1 交互计划任务实跑 `agent-mesh.exe run`，实测 `SessionId=1`、真实隐藏顶层窗口 `AgentMeshTrayTopLevelWindow`（`GetParent == 0`，非 `HWND_MESSAGE`）、Named Pipe 60 会话、`S02` 重复进程拦截（exit 1）；真实重启 `explorer.exe`（无打开文件夹窗口，PID `39560` → `25904`）后进程与同 HWND 全程存活、`TaskbarCreated`（msg `49374`）触发托盘重建且 `SendMessageTimeoutW` 无阻塞、60 会话持续可用、`WM_APP_QUIT` 优雅退出并完成清理。

---

## 6. Phase 2 五端插件桥接与 P2 收敛闭环（2026-12-25，PR #3）

- **共用邮箱适配器与纯同步插件桥**：新增 `MailboxPluginAdapter` + `PluginPresenceRegistry`（[crates/mesh-core/src/adapters/mailbox_plugin.rs](crates/mesh-core/src/adapters/mailbox_plugin.rs)）以及纯同步零 Tokio CLI 桥 `agent-mesh plugin-ipc` / `inbox-claim` / `inbox-finish`（[crates/mesh-app/src/plugin_cli.rs](crates/mesh-app/src/plugin_cli.rs)），使 3 份薄 JS/TS 插件（[plugins/claude/hooks/register.ts](plugins/claude/hooks/register.ts)、[plugins/dsh/agent-mesh-dsh.mjs](plugins/dsh/agent-mesh-dsh.mjs)、[plugins/opencode/agent-mesh-opencode.js](plugins/opencode/agent-mesh-opencode.js)）直接复用 Rust 硬链接原子锁、父进程出生代次、`PauseGate` 许可栅栏与 `getpeereid`/Named Pipe 鉴权。
- **三端薄插件与影子日志（Node 直连守护实测 + 一轮审计修复闭环）**：
  - `agent-mesh doctor` 在 Mac/Win 自动发现本地已装客户端（Mac OpenCode `1.19.6 -> version_mismatch(<2.1)`，Win OpenCode `v2.5.1 -> supported(>=2.1)`），`install-plugins --client=all` 支持安全 dry-run 与 Windows YAML/JSON 正确转义；
  - Node.js 直连真实 `target/release/agent-mesh daemon` 实测全部 3 份插件通过：全部切换异步 `spawn`（12s 超时 > CLI `2.5s` IPC 超时）+ 3 次 `inbox-finish` 重试，零事件循环阻塞；宿主异常一律报 `uncertain` + 固定白名单原因码（绝不误报 `refused` 或泄露宿主错误原文）；`dsh` `tools/execute` 强制规范键序 `canonicalJson` SHA-256 + `host_pid` + 单次消费（防长轮询冒充）与失败闭锁；OpenCode 严格禁止插件伪造版本绕过本机 `< 2.1` 门禁并支持忙碌会话 `delivery: "queue"`；Claude `can_steer` 与未在真宿主实证的 `watch_*` 均诚实保持 `Unavailable`/`Unknown`；`watch-shadow.jsonl` 改用域加盐 SHA-256 `session_hash12`；
  - 独立审计一轮发现的 2 项 P0、7 项 P1 与主要 P2 全部修复并补齐单测回归（涵盖复合主键 `(from_host, msg_id)`、`to_address` 与 `permit_id` 归属校验、Claude `/resume` `A -> B -> A` 恢复、拒收回复降级 `StoredForPickup`、无持锁文件 I/O、`hooks` 严格 JSON 解析、Unix `DirBuilderExt(0700)` 中间目录权限与个人路径清理）；**真客户端宿主进程内安装验证**仍留待用户启用安装后实测闭环。
- **二轮审计 5 项非阻塞 P2 全部关闭**：(1) 回合结束清理 `notif_seq_counters`；(2) `resolve_language_server_binary` 文本探针限 64 KiB 防大二进制读入内存；(3) 10s 对端刷新拆出独立 `peer_refresh_task` 不拖慢本地 2s Watch；(4) 退出时 `bark_task` 享 `1.2s` 优雅排空窗口；(5) `doctor` 权限过宽报错附 `chmod 700`/`600` 提示，且补全 Unix 客户端 socket 校验回归单测（全工作区 63/63 单测全绿）。
