# AgentMesh 项目规则

2026-12-25　`Antigravity_Gemini-4-Neon` 建立 Phase 1A 项目基线。

按本页规范与 [NOW.md](NOW.md) 推进开发。

## 项目定位

用单个跨平台 Rust 二进制（`agent-mesh`）在 macOS ↔ Windows（Tailscale 私网，兼容直连与 DERP 中继）及本机内，为 5 个主力客户端（Antigravity、Codex、Claude Code、`dsh`、OpenCode `>= 2.1`）提供极简通信核、原生状态栏（`tray-icon` + `muda`，零 WebView）和审批/提问/完成脱敏提醒（Bark，只提醒不接管）。

完整规范见 [docs/architecture-spec.md](docs/architecture-spec.md)，Phase 0 实证见 [docs/phase0-findings.md](docs/phase0-findings.md)。

## 目录与 Crate 边界

- `crates/mesh-protocol/`：零 IO 纯类型、规范 UUID、双向 HMAC、Prompt Framing、配置校验。
- `crates/mesh-store/`：SQLite WAL（`libsqlite3-sys >= 0.38.2` / SQLite `>= 3.53.2`）独立单写线程、双端幂等账本、预算分片与托管、回信队列。
- `crates/mesh-platform/`：唯一 OS 隔离层（`src/os/{macos,windows,unix}`），负责私有权限校验、硬链接原子锁、双向 IPC、单实例锁、进程出生代次、Tailscale 核验、Windows Job Object。
- `crates/mesh-watch/`：通知内核（单权威源、切源基线与全状态冻结、优先级队列、Bark HTTPS POST 脱敏）。
- `crates/mesh-core/`：通信编排（`PauseGate`、两阶段邮箱引擎、6 步确定性路由、Tailscale HTTP、MCP Server、适配器）。
- `crates/mesh-app/`：唯一二进制 `agent-mesh`（CLI、纯同步 `<= 800ms` `hook`、`tray_loop/`）。
- `tools/check-platform-boundary.py`：静态门禁，除 `crates/mesh-platform/src/os/` 与 `crates/mesh-app/src/tray_loop/` 外禁止任何 `cfg!(target_os)` / `#[cfg(target_os|unix|windows)]`。

## 真实入口与必跑验收命令

```bash
python3 tools/check-platform-boundary.py
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

Windows 编译与测试由 `.github/workflows/ci.yml`（`windows-latest`）自动验证；Mac 本机原生编译测试。

## 不可妥协的红线（命中即拒收）

1. 严禁审批接管、自动放行、放宽沙盒或伪报未实证能力为 `Supported`。
2. 严禁在 Bark 出站请求中夹带除发往配置 Bark 服务必需 `bark_key` 外的任何密钥、命令、正文或未授权路径；严禁任何凭据（`bark_key`、`shared_key_hex`）、完整 URL 或正文进入本地日志。
3. 严禁对已进入 `uncertain` 的消息自动重发，严禁绕过对象级 ACL 返回幂等回执，严禁在持有内存锁期间等待外部 I/O。
4. 私有配置 `~/.agent-mesh/config.json` 与密钥绝不入库；权限过宽时 Fail-Closed 拒绝加载。
