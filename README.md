# auqaflow

auqaflow is a local-first AI harness in early development. Phase 1 targets Windows 11. A desktop app and a CLI will connect to the same Rust backend for streaming conversations, tool approvals and coding tasks across model providers. The initial Rust workspace includes an offline mock provider and application request path.

[Contributor instructions](AGENTS.md)

The development roadmap and review records are maintained locally in the `docs/` directory.

## Prerequisites

- Windows 11 x64 with Visual Studio Build Tools (MSVC C++ workload).
- `rustup` with stable Rust 1.97.0 and the `rustfmt` and `clippy` components. `rust-toolchain.toml` pins the exact version, and `rustup` installs it automatically on first Cargo invocation.
- No API key, GPU or network access is needed to run tests, the mock provider or the daemon/CLI. Network access is only needed to download Rust components or crate dependencies on first fetch.

## Build, test and run the mock

Run these from the repository root in PowerShell:

```powershell
cargo build --workspace --locked
cargo build --workspace --locked --release
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo test --workspace --locked --offline
```

Run the deterministic offline mock request end to end (prints the mock reply and token usage, then cleans up its temporary workspace):

```powershell
cargo run -p auqaflow-application --locked --example mock_chat
```

To run only the application integration test that covers both mock success and provider error propagation:

```powershell
cargo test -p auqaflow-application --locked --test mock_request
```

All of these instructions work without the local `docs/` directory. CI runs the formatting, lint, locked test, offline test, generation check and release build checks on `windows-latest` (`.github/workflows/ci.yml`).

## Local daemon and CLI health

`auqaflowd` is a per-logon-session Windows daemon listening on a named pipe `\\.\pipe\auqaflow-<logon-luid>-<endpoint-hash>`. It opens no TCP port. The pipe DACL grants access only to the caller's logon SID and sets `PIPE_REJECT_REMOTE_CLIENTS` to reject remote pipe clients. Both sides verify peer process identity: the daemon checks the client process token's logon LUID, and the client checks the daemon process token's logon LUID plus its canonical executable path.

Build all binaries first so `auqaflowd.exe` sits next to `auqaflow.exe`:

```powershell
cargo build --workspace --locked
.\target\debug\auqaflow.exe health
```

By default `auqaflow health` looks for `auqaflowd.exe` in the same directory as the running CLI (explicit path, never `PATH` lookup). If the daemon is not running for `--endpoint`, the CLI starts it on demand, performs the `initialize` 1.0 handshake and prints health status including a stable per-launch `instance_id` and the daemon `process_id`.

`auqaflow health` options:

| Option | Default | Description |
| --- | --- | --- |
| `--endpoint <name>` | `default` | Logical endpoint name; use separate names for isolated tests. |
| `--daemon-path <path>` | sibling `auqaflowd.exe` | Explicit expected daemon executable path (also verified as server image). |
| `--startup-timeout-ms <ms>` | `15000` | Hard bound for pipe connect, peer check and initialization combined. |
| `--idle-grace-ms <ms>` | `10000` | Idle grace passed to a daemon spawned by this CLI. |
| `--no-start` | off | Connect only to an already-running daemon; never spawn one. |
| `--json` | off | Print `HealthResult` as JSON instead of key-value lines. |

CLI exit codes:

- `0`: handshake and health check succeeded.
- `1`: daemon unavailable, startup timeout, missing daemon executable or transport I/O error.
- `2`: command-line usage error (clap).
- `3`: RPC or protocol error returned by the daemon.
- `4`: daemon peer identity verification rejected the server (wrong logon session or executable image).

`auqaflowd` standalone options and exit codes:

- `auqaflowd --endpoint <name> --idle-grace-ms 10000 --incomplete-frame-timeout-ms 5000`
- Idle grace: when there are no connected clients (or active work) for `idle-grace-ms`, the daemon closes pipe instances and exits cleanly. While any client stays connected, the daemon remains available past `idle-grace-ms`. Ctrl+C also triggers controlled shutdown.
- Incomplete frames: once the first byte of a frame arrives, the whole frame must complete within `incomplete-frame-timeout-ms` (default 5000 ms) from that first byte. Fragments do not extend the deadline; exceeding it closes only that connection while healthy clients keep working. Shutdown also interrupts incomplete reads immediately.
- Exit codes: `0` on idle/Ctrl+C shutdown; `10` when another daemon already owns the first pipe instance for the endpoint (it never serves a second copy); `1` on fatal error.

### Reproducing concurrent clients, startup races and timeouts

Two independent CLI processes reaching one daemon on an isolated endpoint:

```powershell
cargo build --workspace --locked
$cli = (Resolve-Path .\target\debug\auqaflow.exe).Path
$daemon = (Resolve-Path .\target\debug\auqaflowd.exe).Path
$ep = "demo-$PID"
$jobs = 1..2 | ForEach-Object {
    Start-Job -ScriptBlock { & $using:cli health --endpoint $using:ep --daemon-path $using:daemon --idle-grace-ms 3000 --json }
}
$jobs | Receive-Job -Wait -AutoRemoveJob
```

Both outputs report the same `instance_id` and `process_id`. After all clients close, the daemon exits after its idle grace (3 s in this example). Verify with a non-starting health check (returns exit code `1` after the timeout):

```powershell
& $cli health --endpoint $ep --no-start --startup-timeout-ms 500
```

The automated tests exercise the same behaviors in a few seconds without long sleeps:

```powershell
# Two concurrent CLI processes + idle exit, competing daemon binaries + reconnect, stale endpoint bounds
cargo test -p auqaflow-cli --locked --test health_e2e

# Controlled shutdown, idle shutdown, malformed frames, stalled frames and version errors on the wire
cargo test -p auqaflow-daemon --locked --test lifecycle

# Logon-SID DACL, first-instance exclusivity and peer identity checks on real pipe handles
cargo test -p auqaflow-platform --locked
```

### Protocol schema and TypeScript generation

Wire types in `crates/protocol` are the source of truth. Generate the JSON Schema (draft 2020-12) and TypeScript definitions from them:

```powershell
# Regenerate packages/client-ts/protocol.schema.json and packages/client-ts/wire-types.ts
cargo run -p auqaflow-protocol --locked --bin export-protocol-types

# Verify checked-in files match without writing (used in CI and reproducible checks)
cargo run -p auqaflow-protocol --locked --bin export-protocol-types -- --check
```

Generated files carry a "Do not edit by hand" notice and are never edited manually; a test in `crates/protocol/tests/generated_artifacts.rs` also checks byte-for-byte equality.

CI note: this repository uses Git SHA-256 object format (64-character commit IDs). `ci.yml` sets job-level `GIT_DEFAULT_HASH: sha256` so `actions/checkout` runs `git init --object-format=sha256` instead of creating a SHA-1 work repository (which cannot fetch a 64-character object ID), and a following step verifies `git rev-parse HEAD` equals `${{ github.sha }}`.

### Troubleshooting

- `status: ok` not reached / exit code `1` with `timed out` or `StartupTimeout`: no daemon is serving the endpoint, or an unresponsive/stale process occupies its pipe name. Retry with a longer `--startup-timeout-ms`, or pass a fresh `--endpoint` name. All connect, peer-check and handshake work stops at `--startup-timeout-ms`.
- Exit code `4` (`daemon peer rejected`): something other than the expected `auqaflowd.exe` is listening on that pipe name, or the running daemon was started from a different build directory than `--daemon-path`. Pass the matching `--daemon-path` (for example `target/release/auqaflowd.exe` for a release daemon) or choose a different `--endpoint`.
- Running `auqaflowd.exe` directly prints exit code `10`: another daemon already owns that endpoint; clients should connect to the existing instance rather than starting more daemons.
- Named pipes disappear automatically when their owning process exits; there is no socket file left behind. To clean up a manual test daemon still running, use Ctrl+C in its console or let its idle grace expire.

## Workspace layout

- `crates/core` (`auqaflow-core`): domain message/response types and `Provider` / `CredentialStore` ports, with no HTTP, database, UI or Windows dependencies.
- `crates/application` (`auqaflow-application`): use-case orchestration, workspace context loading, and synthetic test fixtures (`fixtures` module).
- `crates/providers` (`auqaflow-providers`): provider adapters; currently the deterministic offline `MockProvider`.
- `crates/protocol` (`auqaflow-protocol`): portable JSON-RPC 2.0 envelopes, 1 MiB little-endian framing, version/capability negotiation and schema/TypeScript export (no Windows APIs).
- `crates/platform` (`auqaflow-platform`): Windows named pipe creation with logon-SID DACL and remote-client rejection, logon session queries and process peer verification.
- `crates/client` (`auqaflow-client`): RPC connection with request-id correlation, peer checks and on-demand daemon startup orchestration.
- `apps/daemon` (`auqaflowd`): local RPC daemon process and lifecycle runner.
- `apps/cli` (`auqaflow`): command-line client with the `health` command.
- `packages/client-ts`: generated protocol JSON Schema and TypeScript wire types.

## 中文

auqaflow 是一个以本地运行为主的 AI 执行框架，目前处于早期开发阶段。第一阶段面向 Windows 11，桌面端和命令行将通过同一个 Rust 后端接入多家模型服务，支持流式对话、工具审批和编程任务。初始 Rust workspace 已实现离线模拟模型与应用请求路径。

[仓库协作说明](AGENTS.md)

开发路线图与审核记录保存在本地 `docs/` 目录中。

### 环境要求

- Windows 11 x64，并安装带 MSVC C++ 工作负载的 Visual Studio Build Tools。
- 已安装 `rustup`，稳定版 Rust 1.97.0 及 `rustfmt`、`clippy` 组件。`rust-toolchain.toml` 固定了工具链版本，首次执行 Cargo 命令时 `rustup` 会自动安装。
- 运行测试、mock 或 daemon/CLI 均不需要真实 API 密钥、独立显卡或运行时网络。网络仅在首次下载 Rust 组件或 crate 依赖时可能需要。

### 构建、测试与运行 mock

在 PowerShell 中进入仓库根目录后执行：

```powershell
cargo build --workspace --locked
cargo build --workspace --locked --release
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo test --workspace --locked --offline
```

离线运行确定性的端到端 mock 请求（输出 mock 回复与 token 用量，结束后自动清理临时工作区）：

```powershell
cargo run -p auqaflow-application --locked --example mock_chat
```

仅运行覆盖 mock 成功与供应商错误传递的应用层集成测试：

```powershell
cargo test -p auqaflow-application --locked --test mock_request
```

没有本地 `docs/` 目录时，以上命令同样可以正常执行。GitHub Actions 在 `windows-latest` 上运行格式检查、Clippy、测试、离线测试、生成一致性检查与 release 构建（见 `.github/workflows/ci.yml`）。

### 本地 daemon 与 CLI health

`auqaflowd` 是按 Windows 登录会话隔离的本地守护进程，监听命名管道 `\\.\pipe\auqaflow-<logon-luid>-<endpoint-hash>`，不开放任何 TCP 端口。管道 DACL 只授予当前登录 SID 访问权限，并通过 `PIPE_REJECT_REMOTE_CLIENTS` 在内核层拒绝远程管道客户端。双向都会校验对端身份：daemon 检查客户端进程令牌的登录 LUID；客户端检查 daemon 进程令牌的登录 LUID 以及其可执行文件规范路径。

先构建全部二进制，确保 `auqaflowd.exe` 与 `auqaflow.exe` 位于同一目录：

```powershell
cargo build --workspace --locked
.\target\debug\auqaflow.exe health
```

默认情况下 `auqaflow health` 会在 CLI 所在目录寻找 `auqaflowd.exe`（使用显式路径，不经过 `PATH` 查找）。如果该 `--endpoint` 尚无 daemon 运行，CLI 会按需启动它，执行 `initialize` 1.0 握手，然后输出健康状态（包含单次启动内稳定的 `instance_id` 与 daemon `process_id`）。

`auqaflow health` 参数：

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--endpoint <name>` | `default` | 逻辑端点名称；隔离测试请使用不同名称。 |
| `--daemon-path <path>` | 同目录 `auqaflowd.exe` | 期望的 daemon 可执行文件显式路径（同时用于校验服务端镜像路径）。 |
| `--startup-timeout-ms <ms>` | `15000` | 管道连接、对端校验与初始化的总超时上限。 |
| `--idle-grace-ms <ms>` | `10000` | 由本次 CLI 启动的 daemon 所使用的空闲退出宽限时间。 |
| `--no-start` | 关闭 | 只连接已运行的 daemon，绝不启动新进程。 |
| `--json` | 关闭 | 以 JSON 输出 `HealthResult`，而非键值行。 |

CLI 退出码：

- `0`：握手和健康检查成功。
- `1`：daemon 不可用、启动超时、找不到 daemon 可执行文件或传输 I/O 错误。
- `2`：命令行参数用法错误（clap）。
- `3`：daemon 返回了 RPC 或协议错误。
- `4`：对端身份校验拒绝服务端（登录会话不符或可执行镜像路径不符）。

`auqaflowd` 独立运行参数与退出码：

- `auqaflowd --endpoint <name> --idle-grace-ms 10000 --incomplete-frame-timeout-ms 5000`
- 空闲退出：当没有已连接客户端（或活动工作）持续 `idle-grace-ms` 毫秒时，daemon 关闭管道实例并干净退出。只要仍有客户端保持连接，即使超过 `idle-grace-ms` daemon 也会继续存活。Ctrl+C 同样触发受控关闭。
- 未完成帧：一旦收到一帧的第一个字节，整帧必须在该字节到达后的 `incomplete-frame-timeout-ms`（默认 5000 ms）内收齐。后续分片不会顺延截止时间；超时只关闭该连接，其他健康客户端不受影响。关闭 daemon 也会立即中断未完成帧的读取。
- 退出码：空闲或 Ctrl+C 关闭为 `0`；端点已有其他 daemon 占用首实例时为 `10`（不会重复提供服务）；致命错误为 `1`。

#### 并发客户端、竞争启动与超时复现

两个独立 CLI 进程在隔离端点上连接同一个 daemon：

```powershell
cargo build --workspace --locked
$cli = (Resolve-Path .\target\debug\auqaflow.exe).Path
$daemon = (Resolve-Path .\target\debug\auqaflowd.exe).Path
$ep = "demo-$PID"
$jobs = 1..2 | ForEach-Object {
    Start-Job -ScriptBlock { & $using:cli health --endpoint $using:ep --daemon-path $using:daemon --idle-grace-ms 3000 --json }
}
$jobs | Receive-Job -Wait -AutoRemoveJob
```

两份输出的 `instance_id` 和 `process_id` 一致。所有客户端关闭后，daemon 会在空闲宽限时间后退出（上例为 3 秒）。可用以下只连不启命令验证（在超时后以退出码 `1` 结束）：

```powershell
& $cli health --endpoint $ep --no-start --startup-timeout-ms 500
```

自动化测试在几秒内覆盖上述场景，无需长时间等待：

```powershell
# 双 CLI 并发与空闲退出、多 daemon 竞争启动与重连、过期端点超时边界
cargo test -p auqaflow-cli --locked --test health_e2e

# 受控关闭、空闲关闭、畸形帧、停滞帧与线上版本错误
cargo test -p auqaflow-daemon --locked --test lifecycle

# 真实管道句柄上的 logon SID DACL、首实例排他与对端身份校验
cargo test -p auqaflow-platform --locked
```

#### 协议 Schema 与 TypeScript 类型生成

`crates/protocol` 中的 Rust 线类型是唯一事实来源。由此生成 JSON Schema（draft 2020-12）和 TypeScript 定义：

```powershell
# 重新生成 packages/client-ts/protocol.schema.json 和 packages/client-ts/wire-types.ts
cargo run -p auqaflow-protocol --locked --bin export-protocol-types

# 只校验已提交生成文件是否与定义一致，不写入（CI 使用同一命令）
cargo run -p auqaflow-protocol --locked --bin export-protocol-types -- --check
```

生成文件带有 “Do not edit by hand” 提示，请勿手工修改；`crates/protocol/tests/generated_artifacts.rs` 中的测试也会做逐字节一致性断言。

CI 说明：本仓库使用 Git SHA-256 对象格式（64 位十六进制提交号）。`ci.yml` 在 job 级环境变量中设置了 `GIT_DEFAULT_HASH: sha256`，使 `actions/checkout` 内部的 `git init` 创建 SHA-256 仓库而不是默认的 SHA-1 仓库（SHA-1 仓库无法按 64 位对象号拉取）；随后的一步会校验 `git rev-parse HEAD` 等于 `${{ github.sha }}`。

#### 故障排查

- 返回退出码 `1` 且提示超时：该端点没有可用 daemon，或有未响应的异常进程占用了对应管道名。可加大 `--startup-timeout-ms`，或换用新的 `--endpoint` 名称。所有连接、对端校验和握手都会在 `--startup-timeout-ms` 到期时停止。
- 返回退出码 `4`（`daemon peer rejected`）：管道另一端不是期望的 `auqaflowd.exe`，或运行中的 daemon 来自与 `--daemon-path` 不同的构建目录。请传入匹配的可执行文件路径（例如 release daemon 对应 `target/release/auqaflowd.exe`），或改用其他 `--endpoint`。
- 直接运行 `auqaflowd.exe` 返回退出码 `10`：该端点已有 daemon 占用首实例，客户端应连接已有实例，无需重复启动。
- 命名管道在所属进程退出后会由内核自动销毁，不会残留 socket 文件。手动测试启动的 daemon 可在其控制台按 Ctrl+C 结束，或等待空闲宽限期自动退出。

### 目录结构

- `crates/core`（`auqaflow-core`）：领域消息与响应类型、`Provider` 和 `CredentialStore` 接口，不依赖 HTTP、数据库、UI 或 Windows API。
- `crates/application`（`auqaflow-application`）：用例编排、工作区上下文加载与合成测试 fixture（`fixtures` 模块）。
- `crates/providers`（`auqaflow-providers`）：模型供应商适配层，当前包含确定性的离线 `MockProvider`。
- `crates/protocol`（`auqaflow-protocol`）：跨平台的 JSON-RPC 2.0 信封、1 MiB 小端分帧、版本/能力协商与 Schema/TypeScript 导出（不含 Windows API）。
- `crates/platform`（`auqaflow-platform`）：带 logon SID DACL 与远端拒绝的 Windows 命名管道创建、登录会话查询与进程对端身份校验。
- `crates/client`（`auqaflow-client`）：带请求 ID 关联、对端校验和按需启动编排的 RPC 客户端。
- `apps/daemon`（`auqaflowd`）：本地 RPC daemon 进程与生命周期循环。
- `apps/cli`（`auqaflow`）：带 `health` 命令的命令行客户端。
- `packages/client-ts`：生成的协议 JSON Schema 与 TypeScript 线类型。
