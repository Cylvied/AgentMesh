# AgentMesh 当前进度

2026-12-25　完成 `v0.1.0` 公开基线：单跨平台 Rust 二进制 `agent-mesh` 已在 macOS 与 Windows 双机完成五客户端联通、极简原生托盘与 Bark 脱敏提醒闭环。

## 当前里程碑：`v0.1.0` 开源发布基线

- **通信核与跨机传输**：Tailscale 私网（兼容直连与 DERP 中继）、节点身份核验、双向 HMAC-SHA256、6 步确定性事务、SQLite WAL 单写线程、6 工具 stdio MCP Server。
- **五客户端适配**：Antigravity App（Sidecar + `language_server agentapi`）/ CLI、Codex `0.180+`（`app-server` 队列与对账）、Claude Code `2.1+`（纯 `$.fs` 沙箱文件通道 + Dekker 互斥）、`dsh`（Cordis 薄插件）、OpenCode `>= 2.1`。
- **极简原生状态栏**：`tray-icon` + `muda` 零 WebView，macOS 反走样 3 节点单色模板图标与 `NSMenu` 追踪防消失保护，Windows Session 1 顶层隐藏窗口与 `TaskbarCreated` 重建，面板仅按主机逐行展示在线 Agent。
- **Bark 只提醒不接管**：审批/提问/完成/报错脱敏推送、域加盐 `#xxxx` 会话短标、默认静默 Agent 间对话回合与无头子调用的常规完成通知。

## 下一步

- 见 [BACKLOG.md](BACKLOG.md)（Pushover / ntfy 后端、OS 凭据库托管、第 3 节点 Linux VPS 扩展等）。
