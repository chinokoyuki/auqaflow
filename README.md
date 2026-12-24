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

`auqaflowd` is a per-logon-session Windows daemon listening on a named pipe `\\.\pipe\auqaflow-<logon-luid>-<endpoint-and-store-hash>`. It opens no TCP port. The pipe DACL grants access only to the caller's logon SID and sets `PIPE_REJECT_REMOTE_CLIENTS` to reject remote pipe clients. Both sides verify peer process identity: the daemon checks the client process token's logon LUID, and the client checks the daemon process token's logon LUID plus its canonical executable path.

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

## Durable sessions, mock runs and event replay (protocol 1.1)

The daemon persists workspaces, sessions, runs, messages and durable events in SQLite (`rusqlite`, bundled SQLite) using WAL mode, foreign keys and explicit versioned migrations in `schema_migrations`. All database work runs on one supervised writer OS thread behind a bounded queue, off the Tokio executor. `auqaflow-core` holds domain types and the `RunStore` port; `auqaflow-application` owns state transitions, policy and mock run supervision; `auqaflow-storage` implements the port. Neither the CLI nor `auqaflow-client` links SQLite.

### Local data directory and store ownership

- Default data directory: `%LOCALAPPDATA%\auqaflow`. It contains `state.db` (`-wal`/`-shm` in WAL mode) and `store.lock`. Override it with `--data-dir <path>` on `auqaflowd` and on every `auqaflow` command (or `ClientOptions.data_dir` when using the client library).
- Store-bound discovery: the named pipe name hashes `--endpoint` together with the underlying Windows directory object identity (`VolumeSerialNumber` + 128-bit `FileId` from `GetFileInformationByHandleEx(FileIdInfo)` on the directory handle, after canonicalizing the data directory on the blocking pool; exact path bytes are the fallback if handle identity is unavailable). No Unicode case folding is used, so two distinct directories whose names fold identically under lowercase still get distinct pipes, while case or path aliases of one directory share a pipe. A client or CLI request specifying directory B never connects to a daemon serving directory A on the same endpoint label. If B's daemon is not running, `--no-start` health fails cleanly within the timeout and normal commands auto-start an independent daemon for B; a mutating request only touches the store bound to its connection.
- Supervised starts, shutdown and retries: start admission, in-flight start count, active runner registry and shutdown flag share one mutex gate, and durable start plus runner registration run in a lifecycle-owned task so dropping the RPC waiter cannot orphan a committed run. Graceful shutdown closes admission under that lock, drains the exact synchronized in-flight count, persists `daemon_shutdown` cancellation and signals all active runners, then waits for the active registry to drain before stopping and joining the single-writer thread. A drain that exceeds its bound returns a failed shutdown (`shutdown_runs_checked` / `run_until` error) rather than being treated as clean, and `store.lock` is released only after the writer thread stops. Runners retry `Busy` (`SQLITE_BUSY`/`SQLITE_LOCKED`) writes (`begin`, `record_progress`, `complete`, `fail` and terminal `cancel`) with bounded backoff for up to 30 s without repeating provider calls, and only stop supervising once a terminal transition is durable (or confirmed already terminal); permanent finalization failure marks the service degraded and the daemon exits its supervision loop explicitly. Provider errors persist a single atomic `failed` terminal state and `run.failed` event with a sanitized reason (`provider_unavailable`, `provider_authentication_failed`, `provider_rate_limited` or `provider_invalid_request`); cancellation keeps precedence.
- Exclusive store ownership: `store.lock` is held with an exclusive Windows share-mode lock. A second daemon started on a different `--endpoint` but pointing at the same data directory refuses to open the store and exits with code `11`, without touching or recovering the live daemon's runs. Different endpoints using different `--data-dir` directories run independently.
- Workspace path mapping happens only inside the daemon. `workspace.open` canonicalizes and validates the directory path; RPC responses return `workspace_id`, `display_name` and `created_at_ms` without exposing the full path. Credentials are never stored in these tables.
- Crash recovery vs graceful shutdown:
  - On startup, after acquiring the exclusive store lock and before accepting clients, non-terminal runs (`queued`/`running`) from an interrupted daemon lifetime transition to terminal `interrupted` (`stop_reason = "interrupted_by_daemon_restart"`) with exactly one durable `run.interrupted` event. They are never executed again automatically.
  - On graceful daemon shutdown (Ctrl+C, controlled shutdown, or idle shutdown when no runs are active), remaining active runs are cancelled with reason `daemon_shutdown` before the storage writer is shut down.
  - Mock runs are offline and deterministic: the daemon executes `steps` progress steps (default 4, 1..=64, spaced by `step_delay_ms` default 40, max 2000) and calls the existing `MockProvider` through the domain `Provider` port to produce `"mock: <prompt>"` as the persisted assistant result. A running mock run survives client disconnects and prevents daemon idle shutdown until it reaches a terminal state.

### RPC methods, capabilities and event replay

Protocol version is now `1.1` (major `1` unchanged). `1.0` clients negotiate `1.0` and receive the existing `initialize`/`health` behavior only; `1.1` clients negotiate `1.1`. Server capabilities are `health`, `workspace`, `session`, `run`, `events`.

Methods added in 1.1: `workspace.open`, `session.create`, `session.list`, `session.get`, `run.start`, `run.get`, `run.cancel`, `run.subscribe`. They use typed JSON-RPC envelopes, preserve the 1 MiB frame cap, require `initialize` first and return structured errors (`-32602` invalid params/IDs, `-32004` not found, `-32005` request-key conflict, `-32006` invalid cursor).

Run semantics:

- `run.start` requires an explicit client-generated `request_key` (1..=128 bytes), unique per session. Repeating the same key with the same normalized `(prompt, steps, step_delay_ms)` returns the existing run with `created: false` — atomically across racing clients and across daemon restarts. Reusing the key with different parameters fails with `-32005` (`CONFLICT`) and never creates a second run.
- Lifecycle is monotonic: `queued -> running -> succeeded` (or terminal `cancelled` via `run.cancel`, and `interrupted` on crash recovery). Every committed state transition inserts its durable event in the same SQL transaction; `seq` starts at 1, advances without gaps and has `UNIQUE(run_id, seq)`. Terminal events occur exactly once; a late completion cannot overwrite a cancellation. `run.cancel` is idempotent on an already-terminal run.

`run.subscribe` uses bounded cursor long polling over the sequential RPC connection (use a dedicated connection for subscriptions, separate from the control connection):

- Params: `run_id`, `after_seq` (last observed sequence; `0` replays from the beginning), `limit` (default 50, must be 1..=100), `max_wait_ms` (default 1000, capped at 10000; `0` returns immediately).
- Result: `events` in strictly increasing `seq` order, `next_cursor`, `tail_seq` and `has_more`. When `after_seq` is at the tail it waits for a committed event or returns an empty page when `max_wait_ms` elapses. Wait registration is checked against commit notifications so a commit between read and wait is never lost.
- Cursors ahead of the current tail return `-32006` with `data: {cursor, tail}`. Event pages are bounded by count and byte budget (well below the 1 MiB frame limit). Clients can deduplicate by `(run_id, seq)` when retrying a cursor.
- Snapshot pagination: `session.get` accepts `runs_offset` and `messages_offset` and returns `has_more_runs` / `has_more_messages` and `runs_next_offset` / `messages_next_offset`; `run.get` accepts `messages_offset` and returns `has_more_messages` and `messages_next_offset`. Pages are budgeted by the actual serialized JSON DTO byte sizes (accounting for JSON escaping and multibyte text), with at least one item included when non-empty so pagination never stalls. Older persisted history remains retrievable by following the offsets. The CLI exposes `--runs-offset` / `--messages-offset` on `session get` and `--messages-offset` on `run get`. If any response ever exceeds the frame cap, the daemon returns a structured error response for the same request ID instead of dropping the connection. Protocol 1.0 clients only receive the `health` capability, even when requesting 1.1 capabilities explicitly.

### CLI commands for durable state

Common connection options on all commands: `--endpoint <name>`, `--daemon-path <path>`, `--data-dir <path>`, `--startup-timeout-ms <ms>`, `--idle-grace-ms <ms>`. All durable commands print pretty JSON. New daemon exit code: `11` when `--data-dir` is already owned by another live daemon. CLI exit code `3` covers structured RPC errors (including `-32005` conflict, `-32004` not found and `-32006` invalid cursor).

```powershell
cargo build --workspace --locked
$bin = ".\target\debug\auqaflow.exe"
& $bin health --data-dir "$env:TEMP\auqaflow-local-demo"
& $bin workspace open --path "C:\path\to\workspace" --data-dir "$env:TEMP\auqaflow-local-demo"
& $bin session create --workspace-id <ws_id> --title "demo" --data-dir "$env:TEMP\auqaflow-local-demo"
& $bin session list --workspace-id <ws_id> --data-dir "$env:TEMP\auqaflow-local-demo"
& $bin session get --session-id <session_id> --data-dir "$env:TEMP\auqaflow-local-demo"
& $bin run start --session-id <session_id> --request-key "user-key-1" --prompt "Explain this project" --steps 4 --step-delay-ms 20 --data-dir "$env:TEMP\auqaflow-local-demo"
& $bin run get --run-id <run_id> --data-dir "$env:TEMP\auqaflow-local-demo"
& $bin run cancel --run-id <run_id> --data-dir "$env:TEMP\auqaflow-local-demo"
& $bin run subscribe --run-id <run_id> --after-seq 0 --limit 20 --max-wait-ms 500 --data-dir "$env:TEMP\auqaflow-local-demo"
```

### Reproducing the two-client event replay scenario

Automated (runs real executables over Windows named pipes and finishes in seconds):

```powershell
# Client A starts and disconnects, client B reads and resumes while active run blocks idle exit
cargo test -p auqaflow-cli --locked --test runs_e2e two_clients_share_run_and_disconnect_keeps_work_alive_and_blocks_idle_exit

# Concurrent real CLI processes sharing one idempotent run and rejecting key conflicts
cargo test -p auqaflow-cli --locked --test runs_e2e concurrent_real_cli_processes_idempotent_conflict_and_validation

# Intermediate cursor resume across reconnect and daemon restart, idempotency across restart
cargo test -p auqaflow-cli --locked --test runs_e2e reconnect_restart_cursor_resume_and_idempotent_start_across_restart

# Abrupt daemon kill -> interrupted recovery + second endpoint blocked from same store
cargo test -p auqaflow-cli --locked --test runs_e2e abrupt_crash_recovers_incomplete_runs_once_and_store_lock_protects_live_daemon
```

Manual PowerShell walk-through (client 1 starts, client 2 subscribes from an intermediate cursor, with an idempotent retry):

```powershell
cargo build --workspace --locked
$bin = ".\target\debug\auqaflow.exe"
$demoData = Join-Path $env:TEMP "auqaflow-replay-data-$PID"
$demoWs = Join-Path $env:TEMP "auqaflow-replay-ws-$PID"
New-Item -ItemType Directory -Force -Path $demoWs | Out-Null
$common = @("--endpoint", "replay-demo-$PID", "--data-dir", $demoData, "--idle-grace-ms", "4000")

$ws = & $bin workspace open --path $demoWs @common | ConvertFrom-Json
$ses = & $bin session create --workspace-id $ws.workspace_id --title "replay" @common | ConvertFrom-Json
$start = & $bin run start --session-id $ses.session_id --request-key "req-001" --prompt "hello replay" --steps 4 --step-delay-ms 10 @common | ConvertFrom-Json
$runId = $start.run.run_id

# Idempotent retry returns the same run_id with created = false
& $bin run start --session-id $ses.session_id --request-key "req-001" --prompt "hello replay" --steps 4 --step-delay-ms 10 @common

# Client 2: read events from start and from intermediate cursor (dedicated sequential connections)
& $bin run subscribe --run-id $runId --after-seq 0 --limit 50 --max-wait-ms 200 @common
& $bin run subscribe --run-id $runId --after-seq 2 --limit 50 --max-wait-ms 200 @common

# After 4s idle with no clients and terminal run, daemon exits cleanly; remove demo data directory.
Start-Sleep -Seconds 5
$prevEap = $ErrorActionPreference
$ErrorActionPreference = "Continue"
& $bin health --endpoint replay-demo-$PID --no-start --data-dir $demoData --startup-timeout-ms 300
Write-Output "health --no-start exit code: $LASTEXITCODE (expected 1 after idle)"
$ErrorActionPreference = $prevEap
Remove-Item -Recurse -Force $demoData, $demoWs -ErrorAction SilentlyContinue
```

## Workspace layout

- `crates/core` (`auqaflow-core`): domain message/response types and `Provider` / `CredentialStore` ports, with no HTTP, database, UI or Windows dependencies.
- `crates/application` (`auqaflow-application`): use-case orchestration, workspace context loading, and synthetic test fixtures (`fixtures` module).
- `crates/providers` (`auqaflow-providers`): provider adapters; currently the deterministic offline `MockProvider`.
- `crates/storage` (`auqaflow-storage`): SQLite adapter (bundled rusqlite, WAL, foreign keys, migrations) with supervised bounded single-writer thread and exclusive store lock.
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

`auqaflowd` 是按 Windows 登录会话隔离的本地守护进程，监听命名管道 `\\.\pipe\auqaflow-<logon-luid>-<endpoint-and-store-hash>`，不开放任何 TCP 端口。管道 DACL 只授予当前登录 SID 访问权限，并通过 `PIPE_REJECT_REMOTE_CLIENTS` 在内核层拒绝远程管道客户端。双向都会校验对端身份：daemon 检查客户端进程令牌的登录 LUID；客户端检查 daemon 进程令牌的登录 LUID 以及其可执行文件规范路径。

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

### 持久会话、mock 运行与事件重放（协议 1.1）

daemon 使用 SQLite（`rusqlite`，内置 bundled SQLite）持久化工作区、会话、运行、消息与持久事件，启用 WAL、外键以及 `schema_migrations` 显式版本迁移。所有数据库读写都在单个受监督的写线程上执行（前接有界队列），不占用 Tokio 执行器线程。`auqaflow-core` 定义领域类型与 `RunStore` 端口，`auqaflow-application` 负责状态迁移、策略与 mock 运行监督，`auqaflow-storage` 实现存储端口。CLI 与 `auqaflow-client` 只通过 RPC 访问数据，不链接 SQLite。

#### 本地数据目录与存储独占

- 默认数据目录为 `%LOCALAPPDATA%\auqaflow`，包含 `state.db`（WAL 模式下另有 `-wal`/`-shm`）与 `store.lock`。可用 `auqaflowd` 或任意 `auqaflow` 命令的 `--data-dir <path>` 覆盖（客户端库为 `ClientOptions.data_dir`）。
- 绑定 store 的服务发现：命名管道名同时哈希 `--endpoint` 与底层 Windows 目录对象身份（在阻塞线程池规范化数据目录后，通过 `GetFileInformationByHandleEx(FileIdInfo)` 读取目录句柄的 `VolumeSerialNumber` 与 128 位 `FileId`；无法获取句柄身份时回退到精确路径字节）。全程不做 Unicode 小写折叠，因此小写后字符串相同的两个不同目录仍对应不同管道，而同一目录的大小写或路径别名对应同一管道。指定目录 B 的客户端或 CLI 请求绝不会连到同一端点名下使用目录 A 的 daemon。若 B 的 daemon 尚未运行，`--no-start` 的 health 在超时内干净失败，普通命令会自动为 B 启动独立的 daemon；写操作只作用于当前连接绑定的 store。
- 受监督的启动、关闭与重试：启动准入、在途启动计数、活跃 runner 注册表与关闭标志共用同一把互斥锁，持久启动与 runner 注册在生命周期级独立任务中执行，丢弃 RPC 等待 future 不会留下无人监督的已提交运行。优雅关闭在锁内关闭准入，按真实同步计数排空在途启动，持久写入 `daemon_shutdown` 取消并通知所有活跃 runner，再等待活跃注册表排空后才停止并 join 单写线程；超出有界排空上限会返回关闭失败（`shutdown_runs_checked` / `run_until` 报错），绝不会当作正常关闭，且只有写线程退出后才释放 `store.lock`。runner 对 `Busy`（`SQLITE_BUSY`/`SQLITE_LOCKED`）写入（`begin`、`record_progress`、`complete`、`fail` 与终态 `cancel`）执行最长 30 秒的有界退避重试且不重复调用模型，只有在终态落库（或确认已终态）后才结束监督；彻底无法落库终态时标记服务降级并让 daemon 显式退出监督循环。模型提供方错误会原子写入单个 `failed` 终态和 `run.failed` 事件，附带脱敏原因（`provider_unavailable`、`provider_authentication_failed`、`provider_rate_limited` 或 `provider_invalid_request`）；取消优先于失败完成。
- 存储独占：通过 Windows 独占共享模式文件锁持有 `store.lock`。第二个以不同 `--endpoint` 但相同数据目录启动的 daemon 会拒绝打开 store 并以退出码 `11` 退出，不会修改或恢复正在运行的 daemon 的运行。使用不同 `--data-dir` 的多个端点互不干扰。
- 工作区路径映射仅在 daemon 内部完成：`workspace.open` 在后台规范化并校验目录，RPC 仅返回 `workspace_id`、`display_name` 与 `created_at_ms`，不泄露完整路径。这些表中绝不写入凭证。
- 崩溃恢复与优雅关闭的区别：
  - 启动时，daemon 在获得独占 store 锁之后、接收客户端之前，把上一轮未完成的 `queued`/`running` 运行迁移到终态 `interrupted`（`stop_reason = "interrupted_by_daemon_restart"`）并写入唯一一条持久 `run.interrupted` 事件；这些运行绝不会被自动重新执行。
  - 优雅关闭（Ctrl+C、受控关闭，或无活跃运行时触发的空闲退出）会先给剩余活跃运行写入 `cancelled`（原因 `daemon_shutdown`），再关闭存储写线程。
  - mock 运行完全离线且确定性：执行 `steps` 个进度步骤（默认 4，范围 1..=64；`step_delay_ms` 默认 40，最大 2000），然后通过领域 `Provider` 端口调用现有 `MockProvider` 生成 `"mock: <prompt>"` 作为持久化助手结果。客户端断开不会取消运行；运行未进入终态前会阻止 daemon 空闲退出。

#### RPC 方法、能力与事件重放

协议版本升级为 `1.1`（主版本仍为 `1`）。`1.0` 客户端协商到 `1.0`，行为与原先 `initialize`/`health` 完全一致；`1.1` 客户端协商到 `1.1`。服务端能力为 `health`、`workspace`、`session`、`run`、`events`。

1.1 新增方法：`workspace.open`、`session.create`、`session.list`、`session.get`、`run.start`、`run.get`、`run.cancel`、`run.subscribe`。均使用带类型的 JSON-RPC 信封、保持 1 MiB 帧上限、要求先 `initialize`，并返回结构化错误（`-32602` 参数或 ID 非法、`-32004` 不存在、`-32005` 请求键冲突、`-32006` 游标非法）。

运行语义：

- `run.start` 要求显式的客户端请求键 `request_key`（1..=128 字节），在会话内唯一。相同 `request_key` 加相同的规范化 `(prompt, steps, step_delay_ms)` 会原子地返回已有运行且 `created` 为 `false`——无论客户端并发竞争还是跨 daemon 重启。同一键搭配不同参数返回 `-32005`（`CONFLICT`），不会创建第二个运行。
- 生命周期单调：`queued -> running -> succeeded`（或经 `run.cancel` 进入终态 `cancelled`、崩溃恢复进入 `interrupted`）。每次状态迁移与其事件在同一 SQL 事务提交，`seq` 从 1 开始无空洞递增并有 `UNIQUE(run_id, seq)` 约束。终态事件恰好一次，晚到的完成不能覆盖取消；对已终态运行重复 `run.cancel` 幂等返回当前状态。

`run.subscribe` 在顺序 RPC 连接上使用有界游标长轮询（建议使用独立于控制连接的专用订阅连接）：

- 参数：`run_id`、`after_seq`（上次观测到的序号，`0` 表示从头重放）、`limit`（默认 50，须为 1..=100）、`max_wait_ms`（默认 1000，上限 10000；`0` 表示立即返回）。
- 结果：严格按 `seq` 递增的 `events`、`next_cursor`、`tail_seq` 与 `has_more`。当游标位于尾部时，会等待新提交事件或在 `max_wait_ms` 到期后返回有界空页。等待注册前会与提交通知比对，不会丢失在“读取后、等待前”提交的事件。
- 超出当前尾部 `tail_seq` 的游标返回 `-32006`，附带 `data: {cursor, tail}`。事件页同时受条数与字节预算约束（远低于 1 MiB 帧上限）。客户端重试游标时可按 `(run_id, seq)` 去重。
- 快照分页：`session.get` 支持 `runs_offset` 与 `messages_offset`，返回 `has_more_runs` / `has_more_messages` 和 `runs_next_offset` / `messages_next_offset`；`run.get` 支持 `messages_offset`，返回 `has_more_messages` 和 `messages_next_offset`。页预算按 DTO 实际 JSON 序列化后的字节数计算（计入 JSON 转义与多字节字符开销），非空页至少包含 1 条以免分页停滞。跟随偏移量即可读取更早的历史记录。CLI 对应 `session get` 的 `--runs-offset` / `--messages-offset` 与 `run get` 的 `--messages-offset`。任何响应万一超过帧上限，daemon 会针对同一请求 ID 返回结构化错误响应而不断开连接。协议 1.0 客户端只会获得 `health` 能力，即使显式请求 1.1 能力也不会被宣告。

#### 持久状态 CLI 命令

所有命令通用连接参数：`--endpoint <name>`、`--daemon-path <path>`、`--data-dir <path>`、`--startup-timeout-ms <ms>`、`--idle-grace-ms <ms>`。持久化命令默认输出格式化 JSON。新增 daemon 退出码 `11`：`--data-dir` 已被另一存活 daemon 持有。CLI 退出码 `3` 表示结构化 RPC 错误（含 `-32005` 冲突、`-32004` 不存在、`-32006` 游标非法）。

```powershell
cargo build --workspace --locked
$bin = ".\target\debug\auqaflow.exe"
& $bin health --data-dir "$env:TEMP\auqaflow-local-demo"
& $bin workspace open --path "C:\path\to\workspace" --data-dir "$env:TEMP\auqaflow-local-demo"
& $bin session create --workspace-id <ws_id> --title "demo" --data-dir "$env:TEMP\auqaflow-local-demo"
& $bin session list --workspace-id <ws_id> --data-dir "$env:TEMP\auqaflow-local-demo"
& $bin session get --session-id <session_id> --data-dir "$env:TEMP\auqaflow-local-demo"
& $bin run start --session-id <session_id> --request-key "user-key-1" --prompt "Explain this project" --steps 4 --step-delay-ms 20 --data-dir "$env:TEMP\auqaflow-local-demo"
& $bin run get --run-id <run_id> --data-dir "$env:TEMP\auqaflow-local-demo"
& $bin run cancel --run-id <run_id> --data-dir "$env:TEMP\auqaflow-local-demo"
& $bin run subscribe --run-id <run_id> --after-seq 0 --limit 20 --max-wait-ms 500 --data-dir "$env:TEMP\auqaflow-local-demo"
```

#### 复现双客户端事件重放

自动化测试（通过真实 Windows 命名管道启动真实可执行文件，数秒内完成）：

```powershell
cargo test -p auqaflow-cli --locked --test runs_e2e two_clients_share_run_and_disconnect_keeps_work_alive_and_blocks_idle_exit
cargo test -p auqaflow-cli --locked --test runs_e2e concurrent_real_cli_processes_idempotent_conflict_and_validation
cargo test -p auqaflow-cli --locked --test runs_e2e reconnect_restart_cursor_resume_and_idempotent_start_across_restart
cargo test -p auqaflow-cli --locked --test runs_e2e abrupt_crash_recovers_incomplete_runs_once_and_store_lock_protects_live_daemon
```

手动 PowerShell 流程（客户端 1 启动运行，客户端 2 从中间游标订阅并做幂等重放）：

```powershell
cargo build --workspace --locked
$bin = ".\target\debug\auqaflow.exe"
$demoData = Join-Path $env:TEMP "auqaflow-replay-data-$PID"
$demoWs = Join-Path $env:TEMP "auqaflow-replay-ws-$PID"
New-Item -ItemType Directory -Force -Path $demoWs | Out-Null
$common = @("--endpoint", "replay-demo-$PID", "--data-dir", $demoData, "--idle-grace-ms", "4000")

$ws = & $bin workspace open --path $demoWs @common | ConvertFrom-Json
$ses = & $bin session create --workspace-id $ws.workspace_id --title "replay" @common | ConvertFrom-Json
$start = & $bin run start --session-id $ses.session_id --request-key "req-001" --prompt "hello replay" --steps 4 --step-delay-ms 10 @common | ConvertFrom-Json
$runId = $start.run.run_id

& $bin run start --session-id $ses.session_id --request-key "req-001" --prompt "hello replay" --steps 4 --step-delay-ms 10 @common
& $bin run subscribe --run-id $runId --after-seq 0 --limit 50 --max-wait-ms 200 @common
& $bin run subscribe --run-id $runId --after-seq 2 --limit 50 --max-wait-ms 200 @common

Start-Sleep -Seconds 5
$prevEap = $ErrorActionPreference
$ErrorActionPreference = "Continue"
& $bin health --endpoint replay-demo-$PID --no-start --data-dir $demoData --startup-timeout-ms 300
Write-Output "health --no-start exit code: $LASTEXITCODE (expected 1 after idle)"
$ErrorActionPreference = $prevEap
Remove-Item -Recurse -Force $demoData, $demoWs -ErrorAction SilentlyContinue
```

### 目录结构

- `crates/core`（`auqaflow-core`）：领域消息与响应类型、`Provider` 和 `CredentialStore` 接口，不依赖 HTTP、数据库、UI 或 Windows API。
- `crates/application`（`auqaflow-application`）：用例编排、工作区上下文加载与合成测试 fixture（`fixtures` 模块）。
- `crates/providers`（`auqaflow-providers`）：模型供应商适配层，当前包含确定性的离线 `MockProvider`。
- `crates/storage`（`auqaflow-storage`）：SQLite 存储适配器（bundled rusqlite、WAL、外键、版本迁移），含受监督的有界单写线程与 store 独占锁。
- `crates/protocol`（`auqaflow-protocol`）：跨平台的 JSON-RPC 2.0 信封、1 MiB 小端分帧、版本/能力协商与 Schema/TypeScript 导出（不含 Windows API）。
- `crates/platform`（`auqaflow-platform`）：带 logon SID DACL 与远端拒绝的 Windows 命名管道创建、登录会话查询与进程对端身份校验。
- `crates/client`（`auqaflow-client`）：带请求 ID 关联、对端校验和按需启动编排的 RPC 客户端。
- `apps/daemon`（`auqaflowd`）：本地 RPC daemon 进程与生命周期循环。
- `apps/cli`（`auqaflow`）：带 `health` 命令的命令行客户端。
- `packages/client-ts`：生成的协议 JSON Schema 与 TypeScript 线类型。
