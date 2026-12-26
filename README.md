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

## Durable sessions, mock runs and event replay (protocol 1.1, extended in 1.2 and 1.3)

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

Protocol minor is now `1.4` (major `1` unchanged). `1.0` clients negotiate `1.0` and receive `initialize`/`health` only; `1.1` clients negotiate `1.1` with capabilities `health`, `workspace`, `session`, `run`, `events`. Protocol 1.2 adds capabilities `profile` and `credential` plus `store_identity` in `InitializeResult`. Protocol 1.3 adds capability `run_stream` and methods `run.stream_start` and `run.output` (see the AQ-006 section below). Protocol 1.4 adds capability `chat` and methods `chat.context_preview`, `chat.turn_start` and `chat.history` (see the AQ-007 section below). `1.3` clients receive exactly the eight 1.3 capabilities (never `chat`), and clients negotiating 1.3 without `run_stream` or 1.4 without `chat` (or below those versions) get `METHOD_NOT_FOUND` on the corresponding methods; 1.0–1.3 behavior and wire shapes are unchanged.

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

## Provider profiles and Windows credential vault (protocol 1.2 / AQ-004)

Profiles configure a model-service protocol family, a validated canonical base URL, a manually chosen model, a timeout and optional capability overrides. They are managed only inside the daemon over RPC (`profile.import`, `profile.list`, `profile.update`, `profile.delete`) and never trigger network or model-discovery requests. Secrets are accepted write-only through `credential.set` and removed with `credential.clear` into Windows Credential Manager (`CredentialStore` port). No real API key or billable request is used by any test in this task.

Protocol families and adapter status in this milestone:

| `protocol` | Adapter status | Notes |
| --- | --- | --- |
| `openai-responses` | `implemented` | Fixture-tested text streaming; one live text-streaming smoke test passed with DeepSeek `deepseek-flash` on 2026-12-26 via Responses API. |
| `openai-chat` | `not_implemented` | Pending OpenAI Chat Completions-compatible adapter (e.g. DeepSeek). |
| `anthropic-messages` | `not_implemented` | Pending Anthropic Messages family adapter. |
| `gemini-generate-content` | `not_implemented` | Pending Google Gemini GenerateContent family adapter. |
| `mock` | `implemented` | Deterministic offline mock provider (sync `complete` and async `stream`). |

`ProfileInfo` returns sanitized data only: `id`, `protocol`, canonical `base_url`, `model`, `timeout_ms`, resolved `capabilities` (`streaming`, `tool_use`, `parallel_tool_calls`, `model_discovery`, `usage`), `credential_configured`, `credential_cleanup_pending` (whether retired vault entries still await deletion after a vault clear failure), `revision` (opaque profile generation token, regenerated on every insert/update/import-replace/set/clear/delete-recreate), `adapter_status` (`implemented` or `not_implemented`), and timestamps. For `openai-responses`, `implemented` means fixture-tested adapter code, not live verification. `ProfileInfo.capabilities` are profile-resolved model-family capabilities, whereas `Provider::capabilities()` / `ProviderRegistry::adapter_capabilities` report what the compiled adapter supports; see the AQ-005 section below. It never returns the secret or internal vault reference.

### Versioned JSON import format and endpoint rules

Only format `auqaflow.profile/1` is accepted. Unknown fields (including any embedded key or `credential_ref`/script fields), wrong field types, unsupported `format` versions, invalid IDs, invalid models and out-of-range timeouts are rejected with `-32602` (`INVALID_PARAMS`) without echoing input content. A profile ID is 1..=64 ASCII characters, starting with an alphanumeric and containing only alphanumerics, `.`, `_` or `-`. `model` is trimmed, non-empty and at most 128 bytes. `timeout_ms` is 1..=600000 (1 ms to 10 minutes).

Synthetic import example (tracked in `examples/profiles/openai-chat-synthetic.json`):

```json
{
  "format": "auqaflow.profile/1",
  "id": "synthetic-openai-chat",
  "protocol": "openai-chat",
  "base_url": "https://api.deepseek.com",
  "model": "synthetic-chat-model",
  "timeout_ms": 60000,
  "capabilities": {
    "streaming": true,
    "tool_use": false,
    "model_discovery": false
  }
}
```

Endpoint normalization and validation (`url` parser):

- Only `https` and `http` are accepted. Plain `http` is restricted to loopback hosts: `localhost`, `127.0.0.0/8` (normalized by the parser, including forms like `127.1`) and `[::1]`.
- Embedded userinfo (`user:pass@`, empty `@`), any query string (`?...`, preventing query credentials), fragments (`#...`), backslashes, control characters, leading/trailing spaces and port `0` or out-of-range ports are rejected. Error messages never echo the URL.
- Canonical `base_url` lowercases scheme and host, removes default ports (`:443` for HTTPS, `:80` for HTTP), resolves `.`/`..` path segments via the URL parser and strips trailing path slashes: `HTTPS://API.DeepSeek.COM:443/` and `https://api.deepseek.com` both normalize to `https://api.deepseek.com`.
- The 2,048-byte limit is enforced on the **canonical percent-encoded output** as well as the input, so any Unicode URL whose percent-encoded form would exceed 2,048 bytes is rejected on first normalization and every accepted canonical URL is bounded and re-normalizes to itself (`normalize_base_url(canonical) == canonical`).

Duplicate, update and delete semantics:

- `profile.import` without `--replace` (or `--on-duplicate reject`) fails on an existing ID with `-32005` (`CONFLICT`) and leaves the stored profile untouched. `--replace` (or `--on-duplicate replace`) updates it explicitly and returns `created: false, replaced: true`.
- Updating a profile with an unchanged canonical `base_url` (including equivalent URL spellings) preserves its credential binding. Changing canonical `base_url` clears `credential_ref` and `credential_base_url` in the **same SQLite transaction** as the URL update, so the old credential can never be resolved for the new endpoint; old vault cleanup runs after commit.
- `profile.delete` removes the row first in a SQL transaction and then best-effort deletes the vault entry. Recreating the same profile ID starts with no credential binding and can never resolve an old vault entry, even if vault cleanup failed before deletion.

### Credential vault scoping, store identity verification and ordering

- Vault entries are Windows Credential Manager generic credentials (`CRED_TYPE_GENERIC`, `CRED_PERSIST_LOCAL_MACHINE`) stored only by the daemon. Target names are namespaced as `auqaflow/v2/store=<store_key>/profile=<profile_id>/ref=<fresh_random_ref>` where `store_key` is the underlying directory identity (`winfs-<16hex volume serial>-<32hex file id>` from `GetFileInformationByHandleEx(FileIdInfo)`). Two data directories with the same profile ID and base URL never share a vault entry. Vault mutations (`set`/`clear`) serialize through a session-wide named kernel mutex (`Local\auqaflow-credential-vault-write-v1`) across all daemon/client processes in the session, because concurrent `CredWriteW` calls on Windows can drop newly written generic entries; reads (`CredReadW`) are not serialized.
- Store identity verification on **every profile and credential operation**: `initialize` responses carry `store_identity`. `DaemonClient` compares it against the locally computed identity of the requested `--data-dir` (in addition to the OS executable peer check and pipe name). All six typed methods (`profile.import/list/update/delete` and `credential.set/clear`) fail closed locally with `ClientError::StoreIdentityMismatch` (CLI exit code `5`) before sending any RPC when the handshake store identity mismatches or is unverified, and also require the negotiated `profile`/`credential` capability respectively. On the daemon, **all six RPCs require the non-optional parameter `expected_store_identity`** and verify it equals the daemon's actual store identity before calling any service method: absent fields fail `-32602` and mismatches return `-32007` (`STORE_IDENTITY_MISMATCH`). Protocol 1.2 clients that filtered out the relevant capability cannot use its methods; protocol 1.0/1.1 and health-only clients are unaffected.
- Snapshot/credential pairing and revision preconditions:
  - `ProviderProfile` carries an opaque `revision` token (`lower(hex(randomblob(16)))` in SQL) regenerated on **every** mutation and profile insertion. A→B→A endpoint edits, model updates, credential set/clear and delete/recreate all produce a new token.
  - `credential.set` wire params include required `expected_base_url` and `expected_revision` preconditions in addition to `expected_store_identity`. `ProfileService` checks both under its serialization lock **before any vault write**, and the SQL bind transaction re-checks both (`WHERE`/row check CAS) while assigning a fresh `revision`. Stale or changed preconditions fail with `-32005` (`CONFLICT`) before touching the vault. The CLI fetches the target profile by **exact ID lookup** (`profile.list` with optional `id` param, exposed on CLI as `profile list --id <id>`) so profiles beyond the first 100 remain addressable, prints the approved endpoint on stderr (`approving credential for profile '<id>' at endpoint <base_url>`), and only then reads secret input (masked console, `--from-env` or stdin) and submits those exact `base_url` and `revision` values.
  - Pair acquisition uses `ProfileService::acquire_bound_profile(id)` (atomic pair under one lock) or `resolve_snapshot_credential(&snapshot)` (rejects stale snapshots with `Conflict` instead of returning the current endpoint's credential). They return `BoundProfileCredential`, pairing a `ValidatedProfileSnapshot` and its `Option<Credential>`, and `ProviderAdapterFactory::build(&BoundProfileCredential)` / `ProviderRegistry::build_for_binding` carry that pair directly into adapter construction.
- Durable vault reference journal and consistent write order (SQLite migration v3 `vault_ref_journal` table, serialized by `ProfileService`'s async mutex with all DB changes on the single-writer queue):
  - Journal states per reference suffix: `pending_write` (recorded in SQLite **before** `vault.set` is called), `active` (referenced by a profile row) and `cleanup_pending` (retired and awaiting vault deletion). Migration v3 backfills existing v2 `credential_ref` bindings as `active` and assigns non-empty `revision` tokens, preserving live bindings across upgrades.
  - `credential.set`: inserts `pending_write` journal row, writes the secret to the OS vault under a fresh random ref, then commits the DB `credential_ref` pointer (CAS on `base_url` + `revision`) and promotes the journal row to `active` and retires the previous active ref to `cleanup_pending` **in the same SQL transaction**. On commit, a cleanup pass deletes `cleanup_pending` vault entries and removes their journal rows. Vault set failure leaves the old valid binding and its vault entry untouched and cleans/marks the uncommitted ref for cleanup. Ambiguous DB bind errors re-read the row first so a committed pointer is kept, never deleted underneath a live binding.
  - `credential.clear` and endpoint updates / deletes clear or retire the profile binding and mark old references `cleanup_pending` **atomically in one SQL transaction** first. Vault delete failures therefore leave only durable `cleanup_pending` rows that can never be resolved by any profile (`credential_configured: false` and `credential_cleanup_pending: true`).
  - Cleanup retries run after every mutation, before `profile.list` results, at daemon startup before serving clients (`retry_vault_cleanup`) and via public `ProfileService::retry_vault_cleanup()`. Reconciliation also promotes any `pending_write` ref that actually reached the DB pointer to `active` and converts unreferenced `pending_write` orphans from crashes to `cleanup_pending`. Repeated `credential.clear` calls after vault recovery remove previously failed-to-delete vault entries and journal rows; remaining `cleanup_pending` rows are reported accurately in `credential_cleanup_pending`. Setting or updating a non-existent profile returns `-32004` (`NOT_FOUND`); repeated clears on an existing profile are idempotent. `profile.delete` results (`ProfileDeleteResult` and CLI output) include `credential_cleanup_pending` and `pending_cleanup_count` in addition to `id` and `deleted`: deletion attempts pending vault cleanup even when the row no longer exists. Calling `profile.delete` again on an already-deleted ID returns `deleted: false` (distinguishing row deletion from vault cleanup) and still retries cleanup, returning `credential_cleanup_pending: false` once vault recovery removes the entries.
  - Child environment isolation for auto-started daemons: `ClientOptions.excluded_env_vars` (populated by CLI `credential set --from-env <VAR>`) is excluded (case-insensitively on Windows) from an explicit UTF-16 environment block built from a snapshot of parent variables and passed to `CreateProcessW` with `CREATE_UNICODE_ENVIRONMENT`. The selected secret variable never enters the spawned daemon process environment, platform variables such as `SystemRoot`/`TEMP`/`PATH` are retained, and the parent's own environment is never mutated. Masked interactive input aborts with an error **without reading any input** if echo cannot be disabled, and restores the original console mode on both successful and failed reads.
  - Supervised credential set lifecycle and cancellation safety: `credential.set` runs the vault write, binding and reconciliation inside a lifecycle-owned detached Tokio task while the caller future only awaits its `oneshot` reply (holding a `Drop` guard that sets a shared cancel flag). Dropping or aborting the caller future, closing the client pipe, or starting daemon shutdown therefore **does not drop `op_lock` or abandon an in-flight `spawn_blocking(vault.set)` operation**. In-flight reference suffixes are tracked in a small mutex-protected set (`in_flight_refs`); every cleanup pass excludes them from SQL journal demotion and never calls `vault.clear` on them or deletes their journal rows. `retry_vault_cleanup` never blocks indefinitely behind a gated vault write (brief bounded `op_lock` wait, then a non-blocking pass excluding in-flight refs). After the blocking vault write finishes, a cancelled/shutdown set skips DB binding (preserving the old binding), marks its own journal ref `cleanup_pending`, removes it from `in_flight_refs` and cleans the just-written secret from the vault. On shutdown `ProfileService::shutdown_vault_ops` stops new admissions, cancels pending commits and drains all supervised inner tasks **without any give-up timeout**: the SQLite writer thread and exclusive `store.lock` stay held (and the store stays available to inner workers) until `active_tasks == 0` and the final journal pass finishes. Only then does `run_until` stop and join the writer thread and release `store.lock`, so a slow or gated vault write past 30 s can never cause store ownership to be handed to a new supervisor while a write can still execute.
  - All vault OS calls run on Tokio's `spawn_blocking` pool. `Credential` and `CredentialSetParams`/`ProfileImportParams` redact secrets in `Debug`; RPC errors map vault failures to a static `-32603` message and never echo secret or import input strings. An in-memory `InMemoryCredentialVault` with failure injection is used by offline and named-pipe fault tests.

### CLI commands for profiles and credentials

All commands accept `--endpoint`, `--daemon-path`, `--data-dir`, `--startup-timeout-ms`, `--idle-grace-ms` and print sanitized JSON on stdout. Exit codes: `0` success, `3` structured RPC error (e.g. `-32602`, `-32004`, `-32005`, `-32603`), `5` store identity mismatch, `1` local input/startup failure, `2` clap argument syntax error. **There is intentionally no `--key` or `--secret` flag.**

```powershell
cargo build --workspace --locked
$bin = ".\target\debug\auqaflow.exe"
$demoDir = Join-Path $env:TEMP "auqaflow-profile-demo-$PID"
$common = @("--endpoint", "profile-demo-$PID", "--data-dir", $demoDir)

# Import from the tracked synthetic example (offline, no network requests)
& $bin profile import --file ".\examples\profiles\openai-chat-synthetic.json" @common

# Explicit duplicate resolution or update
& $bin profile import --file ".\examples\profiles\openai-chat-synthetic.json" --replace @common
& $bin profile import --file - --on-duplicate replace @common   # reads JSON from stdin

# List, inspect and update (no network connections)
& $bin profile list @common
& $bin profile list --limit 10 @common
& $bin profile update --id synthetic-openai-chat --model "manual-model-x" --timeout-ms 45000 @common
& $bin profile update --id synthetic-openai-chat --tool-use true @common

# Credential input options (keys never appear on the command line):
# 1) Masked interactive console input (echo disabled on the Windows console):
& $bin credential set --profile-id synthetic-openai-chat @common

# 2) Explicit environment variable for automation (pass variable NAME only):
$env:AQ_SYNTHETIC_DEMO_KEY = "sk-synthetic-not-a-real-key"
& $bin credential set --profile-id synthetic-openai-chat --from-env AQ_SYNTHETIC_DEMO_KEY @common
Remove-Item Env:AQ_SYNTHETIC_DEMO_KEY

# 3) Piped stdin for non-interactive local scripts:
"sk-synthetic-piped-key" | & $bin credential set --profile-id synthetic-openai-chat @common

# Clear (idempotent on an existing profile) and delete
& $bin credential clear --profile-id synthetic-openai-chat @common
& $bin profile delete --id synthetic-openai-chat @common
```

Capability override updates can use the five boolean flags `--streaming`, `--tool-use`, `--parallel-tool-calls`, `--model-discovery` and `--usage` (`true`/`false`, mutually exclusive with `--capabilities-json`), which work identically under Windows PowerShell 5.1 and PowerShell 7+. When any of them or `--capabilities-json` is passed, the profile's capability override object is replaced as a whole (fields omitted inside it fall back to protocol defaults); `--capabilities-json '{}'` resets all overrides. Avoid raw JSON with double quotes directly on a PowerShell 5.1 command line because PS 5.1 strips inner quotes before invoking native executables; `profile import --file` avoids quoting issues entirely.

Credential data locations: SQLite stores sanitized profiles plus the opaque `credential_ref`, its bound `credential_base_url`, `revision` and non-secret `vault_ref_journal` cleanup metadata inside `<data_dir>\state.db` (default `%LOCALAPPDATA%\auqaflow`). Secret blobs live only in Windows Credential Manager under targets `auqaflow/v2/store=.../profile=.../ref=...` and can be inspected per Windows user via `cmdkey /list`. Migrations are additive v1 → v2 → v3 and preserve existing M1/v2 data.

Reproducing AQ-004 tests locally (all offline, synthetic keys, real named pipes and real CLI executables; the Windows vault test uses isolated targets and deletes every entry it creates):

```powershell
# Import validation, duplicates, URL rules, migrations, CAS binding, vault/DB failure ordering
cargo test -p auqaflow-application --locked --test profile_service
cargo test -p auqaflow-storage --locked --test profiles_store

# Real Windows Credential Manager round trip in isolated test namespace with cleanup
cargo test -p auqaflow-platform --locked --lib windows_credential

# Provider registry boundary (duplicate rejection, mock build, no fallback for unimplemented adapters)
cargo test -p auqaflow-providers --locked

# Real CLI + daemon + Windows Credential Manager + M1 database migration + cross-store isolation + canary scan
cargo test -p auqaflow-cli --locked --test profiles_e2e

# Child process scoped environment probe and platform child env / console fail-closed tests
cargo test -p auqaflow-cli --locked --test credential_env_probe
cargo test -p auqaflow-platform --locked --test env_scope
cargo test -p auqaflow-platform --locked --lib masked_session

# Vault failure injection, direct RPC preconditions and mismatched-handshake fail-closed over real named pipes
cargo test -p auqaflow-daemon --locked --test profiles_faults
```

## Streaming provider contract and OpenAI Responses adapter (AQ-005, fixture-tested)

The `openai-responses` adapter has synthetic loopback coverage for streaming, cancellation and terminal reconciliation. On 2026-12-26, AQ-008 passed one authorized DeepSeek `deepseek-flash` text-streaming smoke test at `https://api.deepseek.com/responses` through `auqaflow chat`: the visible response was `OK`, the durable result was complete and usage reported 38 input and 12 output tokens. Live OpenAI verification and broader live provider scenarios remain pending. Profile-backed `run.stream_start` and `run stream` wire streaming into run supervision (see AQ-006); `run start` uses the offline mock path.

Contract and ownership (in `crates/core`, extended on the existing `Provider` port and `ProviderRegistry`):

- `Provider::stream(&self, request: ModelRequest) -> ProviderStream` is object-safe and returns immediately after spawning a Tokio producer task; call it inside a Tokio runtime. Synchronous `Provider::complete` is unchanged for M1 mock runs (the Responses adapter returns `UnsupportedCapability("synchronous complete; use stream")` for it).
- `ProviderStream::next()` yields `Ok(StreamEvent::TextDelta(String))` items and then **exactly one** terminal item: `Ok(StreamEvent::Finished(StreamCompletion { finish_reason, usage }))` or `Err(ProviderError)` (including a single `Unavailable` terminal if a producer task panics). After that terminal item, `next()` always returns `None`. `next()` is cancellation-safe: `terminal_delivered` is set only after the terminal result has been obtained and returned, so a `timeout` or `select!` branch dropping an in-flight `next()` never loses the terminal result. `FinishReason` values are `Stop`, `MaxTokens`, `Incomplete` and `Cancelled`; `usage` is `Option<TokenUsage>` and stays `None` when usage is not supplied or is disabled.
- Producers receive a `StreamDeltaSender` accepting only `StreamDelta` (`TextDelta` today) over a bounded `tokio::sync::mpsc` channel (capacity 16 by default in adapters), never `StreamEvent`, so producers cannot send `Finished` or inject a second terminal item. The terminal result goes over a separate `oneshot` so a full channel or slow consumer never blocks terminal delivery. Buffered deltas are drained before the terminal item.
- `ProviderStream::cancel(&self)` is non-blocking and stops connect, header wait, body read or blocked channel send immediately, then delivers one `Finished` with `FinishReason::Cancelled` and `usage: None` (never a late `Stop`). Dropping `ProviderStream` cancels the token and aborts the task, closing the socket. No stream method retries or redispatches a failed model request.

Bound profile, capabilities and transport:

- Build with `ProviderRegistry::builtin().build_for_binding(&BoundProfileCredential)` where the pair comes from `ProfileService::acquire_bound_profile` or `resolve_snapshot_credential` (which rejects stale snapshots returning `ServiceError::Conflict`). `ProviderRegistryError` distinguishes implemented adapters (`Mock`, `OpenAiResponses`), pending protocols (`AdapterNotImplemented` for the other three families) and missing features (`require_capabilities` / `adapter_capabilities` returning `UnsupportedCapability`). Intrinsic vs effective capabilities: `factory.capabilities()` / `registry.adapter_capabilities()` report intrinsic adapter support (`Mock` and `OpenAiResponses` both intrinsically support `streaming: true, usage: true`, and false for `tool_use`, `parallel_tool_calls`, `model_discovery`). A built provider's `provider.capabilities()` returns effective capabilities for its binding (profile resolved capabilities intersected with intrinsic adapter support). Mock profile defaults now have `streaming: true` and `usage: true`. For **both** adapters, profile override `streaming: false` makes `stream` fail locally with `UnsupportedCapability("streaming")` before any I/O, and `usage: false` omits terminal usage (`usage: None`) and reports `capabilities().usage == false`. Legacy synchronous mock `complete` is unchanged.
- The wire URL is `<snapshot.base_url()>/responses`, preserving any path prefix. The request sends `snapshot.model()` (the bound profile model, not `request.model`), `input` from `request.messages` (`{role, content}`), `stream: true`, `store: false` and optional positive `max_output_tokens`. No tools or vendor continuation state are sent.
- `build_for_binding` rejects missing credentials (`MissingCredential`), whitespace-only secrets and values that cannot form a safe HTTP header (`InvalidCredential`) before any request. The secret is placed only in `Authorization: Bearer ...` as a sensitive `HeaderValue`. Reqwest clients are owned internally by the adapter/factory: no public constructor accepts a caller-supplied `reqwest::Client`, so callers cannot override TLS, proxy or redirect policy. Every path uses explicit `use_rustls_tls()` with webpki roots, `.no_proxy()` (so environment proxy variables cannot change the destination), `redirect(Policy::none())` and `https_only(false)` (plain HTTP is still limited to loopback by profile validation). Factories share one internal client (`OnceLock`) for connection pooling. 3xx responses fail with `InvalidResponse` and are never followed (verified for same-origin path redirects and cross-origin loopback redirects); HTTP error bodies and non-SSE bodies are never read. `Authorization` is never placed in URLs, and `OpenAiResponsesProvider`/`Credential` `Debug` output never prints it.

SSE decoding, supported events and limits (HTTP transport stays in `crates/providers`):

- Incremental byte decoding handles split multi-byte UTF-8 across TCP chunks, LF or CRLF line endings, multiple records in one chunk, comment lines (`:` keepalives), `event:` fields (ignored in favor of JSON `type`) and multiline `data:` values joined by `\n`. `data: [DONE]` ends cleanly after a terminal event without waiting for socket EOF; without `[DONE]`, EOF after a complete blank-line-terminated terminal event also succeeds.
- Emitted deltas come from `response.output_text.delta` (requires string `delta` and identity fields `item_id`, `output_index`, `content_index`). Terminal mapping:
  - `response.completed` -> reconciles `response.output` with streamed text, then `FinishReason::Stop` plus optional `response.usage` (`input_tokens`, `output_tokens` fitting `u32`).
  - `response.incomplete` -> reconciles `response.output` (partial output allowed), then `FinishReason::MaxTokens` for `incomplete_details.reason = "max_output_tokens"`, `Cancelled` for `cancelled`, otherwise `FinishReason::Incomplete` (explicitly not success).
  - `response.failed` and top-level `error` events -> one terminal `ProviderError` mapped from `code` only (`Authentication`, `PermissionDenied`, `RateLimited`, `InvalidRequest` or `Unavailable`); remote `message` text is never copied into errors.
- Text reconciliation, freezing and flat-order contract (explicit failure on mismatch; we never silently drop or rewrite already-streamed text): each part is keyed by `(output_index, content_index, item_id)`. Deltas append to that part's streamed text and are emitted immediately. `response.output_text.done` (at most once per part) and `output_text` parts in `response.content_part.done` (at most once per part) must each equal the part's streamed text and **freeze** that part's text against later deltas: the normal vendor sequence `output_text.done` then `content_part.done` succeeds, but a delta after either done fails. `response.output_item.done` (at most once per `output_index` and per non-empty item `id`) freezes the whole output item — later deltas on any of its content parts and `output_text.done`/`content_part.done` arriving after `output_item.done` fail. Any delta/done/item mutation event after a terminal event also fails. For append-only `TextDelta` fidelity, distinct delta-bearing part keys must appear in strictly increasing `(output_index, content_index)` order (interleaved items such as `A` on 0, `X` on 1, `B` on 0 are rejected). A bounded per-index item lifecycle table (`items`, keyed by `output_index`) records `{ item_id, kind (message|reasoning), done }` across `output_item.added`, `output_item.done` and all text part events: an item `id` cannot be reused at another `output_index`, and `item_id`/`kind` at one `output_index` cannot change across events (for example, streamed text for `msg_a` at index 0 followed by `output_item.done` for reasoning `rs_other` at index 0 fails immediately). `response.output` (required array on completed/incomplete) is matched by array position (`output_index` = array index, `content_index` = `content` array index): each entry's `kind` and tracked non-null `id` must match the `items` record at that index (a reasoning item whose intermediate events had no `id` may supply its `id` in terminal output), item IDs must be unique across terminal `output` and not borrowed from another index, and **every** index present in `items` — including empty messages with zero text parts or items seen only in `added`/`output_item.done` — must exist in `response.output` (so a finalized empty item cannot silently disappear). Every `output_text` part must equal that part's streamed text (verified per item with matched-part counts), and non-empty final text can never appear without matching streamed deltas. Together these guarantee that the concatenated terminal `output_text` in final output/content order equals the concatenated emitted deltas. Violations fail with `InvalidResponse` before `Finished` is emitted; earlier `TextDelta`s remain provisional partial output. Realistic final payloads (message items with `id`, `type: "message"`, `content` array of `output_text` parts) are expected.
- Reasoning text content lifecycle (`reasoning_text`, as emitted by DeepSeek Responses thinking mode): reasoning items may carry `content` entries of `{"type": "reasoning_text", "text": ...}` alongside `summary` (and opaque vendor metadata such as `encrypted_content`, which is ignored). `response.content_part.added` / `response.content_part.done` accept `reasoning_text` parts only on `reasoning` items and `output_text` parts only on `message` items; both validate `item_id`, `output_index`, `content_index` and register the part kind and item kind together. `response.reasoning_text.delta` accumulates into the reasoning part's private buffer (never into `StreamDelta::TextDelta`, and without touching visible-text flat-order tracking); `response.reasoning_text.done` (at most once per part) and `reasoning_text` `content_part.done` each verify equality with accumulated reasoning text and freeze that part. Post-`output_item.done`, post-terminal, duplicate-done and post-finalization deltas fail with `InvalidResponse`. Terminal `reasoning.content` (absent or `null` means no parts; otherwise an array of <= 64 `reasoning_text` parts) is reconciled by array position against tracked reasoning parts with the same coverage and text equality rules as `output_text`; reasoning `summary` arrays and `response.reasoning_summary_*` events remain ignored metadata. Reasoning text has its own cumulative `MAX_STREAM_OUTPUT_BYTES` (4 MiB) budget, independent of the visible `text_bytes` budget, and shares the part-count, ID-length and part-metadata memory bounds. This lets thinking-enabled DeepSeek Responses turns complete with visible assistant text only, including `response.incomplete` (`MaxTokens`) turns whose output budget was consumed entirely by reasoning. No vendor-specific `reasoning` request field is added by the adapter; multi-turn input continues to send durable user/assistant text pairs only.
- Refusal, tool/audio event families and explicit output-item classification: output item `type` is classified in `response.output_item.added`, `response.output_item.done` and terminal `response.output`. Only `message` and `reasoning` items are accepted (`reasoning` never emits visible text deltas and supports the `reasoning_text` content lifecycle above; its `id`, when present, is length-validated). Recognized tool streaming event families are rejected **immediately on arrival** with `UnsupportedCapability("tool calls")` via `is_tool_stream_event` — independent of whether terminal `output` includes the item or a terminal event ever arrives. These families are: `response.mcp_*` (MCP call/list/approval and `mcp_call_arguments.*`), and `web_search_call.`, `file_search_call.`, `code_interpreter_call.`, `code_interpreter_call_code.`, `image_generation_call.`, `function_call_arguments.`, `custom_tool_call_input.`, `shell_call_command.`, `shell_call_output_content.`, `local_shell_call.`, `computer_call.`, `apply_patch_call.`, `tool_search_call.`, `tool_search.` (all under `response.`). Audio streaming events (`response.audio.delta`/`done`, `response.audio.transcript.delta`/`done`) likewise fail immediately with `UnsupportedCapability("audio output")` instead of being dropped into empty `Stop`. Known tool/MCP output item types (`*_call`, `mcp_*` including `mcp_list_tools`, `function_call_output` etc.) fail `item_kind` with `UnsupportedCapability("tool calls")`; any other non-`message`/non-`reasoning` output item type fails with `UnsupportedCapability("unsupported output item")`. Refusal content is not mapped into text deltas: `response.refusal.delta`/`done` and `refusal` parts validate string `delta`/`refusal` (malformed -> `InvalidResponse`) and return `UnsupportedCapability("refusal output")`. `content_part.added` and `content_part.done` accept `output_text` and `reasoning_text` part types (matched to `message` and `reasoning` items respectively, with part identity checked on both `added` and `done`): refusal parts fail with `UnsupportedCapability("refusal output")`, other part types with `UnsupportedCapability("unsupported message content part")`, and missing part `type` with `InvalidResponse` (message terminal `content` enforces `output_text`/`refusal`, reasoning terminal `content` enforces `reasoning_text`). A genuine empty response (`response.output: []` with no prior tracked items, or an empty `output_text` part with no streamed text that also appears in terminal `output`) remains a valid `Stop` with empty text.
- Why terminal `Finished` waits for EOF or `[DONE]`: holding the single recorded vendor terminal event until the SSE record boundary closes (EOF or `[DONE]`) lets the decoder reject duplicate `response.completed`/`failed`/`error`, conflicting terminal events and post-terminal output events as `ProviderError::InvalidResponse` before emitting any `Finished`. The absolute deadline still bounds that wait. Earlier `TextDelta` items already delivered are partial output and must be treated as incomplete whenever the terminal item is `Err` or `Cancelled`/`Incomplete`. An empty HTTP body fails as missing terminal.
- Benign vs required events: lifecycle (`created`, `in_progress`, `queued`), `response.reasoning_summary_*` events, `output_text.annotation.added` and unrecognized well-formed event types with a string `type` (outside the rejected tool/audio families above) are ignored; `output_text` and `reasoning_text` `content_part.added` are validated and tracked as described above. Required-output rules fail explicitly with `InvalidResponse(&'static str)`: malformed JSON, non-object JSON, missing/non-string `type`, malformed `output_text.delta`/`done` or `reasoning_text.delta`/`done` or missing identity fields, missing/wrong-type `text` in `output_text`/`reasoning_text` parts, invalid UTF-8 `data`, EOF with an unterminated line or unterminated `data` record, missing terminal at EOF, `[DONE]` before terminal, duplicate/conflicting terminals, duplicate `done` for the same part or `output_item.done` for the same item, delta after part/item finalization, interleaved/out-of-order visible parts, text or reasoning disagreement/missing parts, contradictory `response.status`, or missing/malformed `response`/`output`/`content` shapes. Content-type on 200 must be `text/event-stream` (case-insensitive, parameters allowed), otherwise `InvalidResponse`.
- Status mapping (bodies unread): 401 -> `Authentication`, 403 -> `PermissionDenied`, 429 -> `RateLimited`, other 4xx -> `InvalidRequest` (status number only), 5xx -> `Unavailable`, 3xx -> `InvalidResponse`. Transport connect/read failures -> `Unavailable("provider transport failure")` (`Timeout` if `is_timeout()`); profile deadline -> `Timeout`. Static messages and status/code categories prevent reflected secret canaries in HTTP bodies, JSON `error.message` or bad JSON from appearing in `Display`/`Debug`.
- Documented bounds: profile `timeout_ms` is one absolute deadline covering connect, response headers, body stream and any backpressure wait (`ProviderError::Timeout`); per-profile range is 1..=600,000 ms. SSE record limit `MAX_SSE_RECORD_BYTES` = 256 KiB (262,144 bytes, including unfinished tail lines); cumulative emitted text limit `MAX_STREAM_OUTPUT_BYTES` = 4 MiB (4,194,304 bytes, also the per-field refusal string ceiling, the independent cumulative `reasoning_text` buffer budget and the upper bound on each text class's summed per-part streamed buffers); encoded request JSON limit `MAX_REQUEST_BODY_BYTES` = 4 MiB; SSE block/event count limit `MAX_STREAM_EVENTS` = 65,536 (counted at every blank-line block boundary, including comment-only and ignored events); event buffer capacity = 16; profile `base_url` <= 2,048 bytes. Reconciliation metadata budgets are checked before inserting into `parts`: `MAX_ITEM_ID_BYTES` = 256 bytes per non-empty `item_id`/item `id` (enforced on delta, done, item and terminal records), `MAX_CONTENT_PARTS_PER_ITEM` = 64 (`content_index` < 64 and max tracked parts per output item), `MAX_TRACKED_PARTS` = 1,024 total part entries, `MAX_OUTPUT_ITEMS` = 256 entries in the `items` lifecycle table (also bounding distinct output indices in `parts`/`output_part_counts`) and terminal `output` items, and `MAX_PART_METADATA_BYTES` = 128 KiB (131,072 bytes) cumulative `item_id` bytes across `parts` keys. `items` holds at most 256 validated short IDs (<= 64 KiB) and terminal checks count matches without cloning `PartKey` hash sets. Truncated HTTP connections without a complete terminal record fail rather than reporting `Stop`.

Exact offline commands (PowerShell, repo root; all HTTP traffic is loopback-only with synthetic keys):

```powershell
cargo test -p auqaflow-providers --locked --offline
cargo test -p auqaflow-providers --locked --offline --test streaming_contract --test openai_responses_http
cargo test -p auqaflow-application --locked --offline --test streaming_profile
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo test --workspace --locked --offline
cargo build --workspace --locked --release
cargo run --locked --offline -p auqaflow-protocol --bin export-protocol-types -- --check
```

## Supervised profile-backed streaming runs (protocol 1.3 / AQ-006, fixture-tested)

Profile-backed streaming runs execute inside the daemon's persistent run supervisor using an explicitly selected profile and its bound credential. Daemon runs never auto-read account environment keys, never silently switch providers and never redispatch model requests after restart or ambiguous persistence failures. This task uses one normalized user message (`Message::user(prompt)`); multi-turn history and the interactive conversation loop belong to the next M2 task. The existing synchronous mock `run start` path remains unchanged.

- Negotiated contract: `initialize` with `protocol_version` `{major: 1, minor: 3}` returns capability `run_stream` (1.0/1.1/1.2 clients never receive it; 1.3 clients that omit `run_stream` in requested `capabilities` do not get the two new methods). Both methods also require store identity verification (`DaemonClient` checks `store_identity_verified()` and negotiated `run_stream` locally before sending; daemon checks `expected_store_identity` == actual store identity and returns `-32007` on mismatch).
  - `run.stream_start` params (`deny_unknown_fields`): `session_id`, `request_key` (1..=128 bytes), `prompt` (non-empty, <=16 KiB), `profile_id`, `expected_base_url` (canonical), `expected_profile_revision`, `expected_store_identity`, optional `max_output_tokens` (>0). Result: `RunStreamStartResult { run: RunInfo, created, expected_profile_revision }` — the returned `expected_profile_revision` is the revision bound into the idempotency payload (also on replay) so it can be saved for exact retries.
  - `run.output` params: `run_id`, `after_byte` (default 0, must be a UTF-8 char boundary else `-32602`; `after_byte > total_bytes` -> `-32006`), `max_bytes` (1..=32768, default 32768). Result: `RunOutputResult` with `text`, `byte_offset`, `next_byte` (always char boundary), `total_bytes`, `has_more`, `state`, `message_status` (`in_progress`/`complete`/`partial`), `finish_reason`, `stop_reason`, `usage` (`null` when absent/disabled), `selection`, and consistent snapshot `last_event_seq` from the same read transaction.
  - `RunInfo` optional additions (`selection: {profile_id, protocol, model, base_url}`, `finish_reason`, `usage: {input_tokens, output_tokens}`, `output_bytes`, `message_status` — `in_progress`/`complete`/`partial` on stream runs) and `EventInfo.byte_offset` are omitted from serialized JSON when `None`, so legacy mock runs/events have the exact pre-1.3 wire shape.
- Binding, idempotency and immutable selection: admission runs inside a lifecycle-owned task in `RunService`'s lifecycle gate. Idempotency compares the canonical length-delimited payload of `(profile_id, expected_base_url, expected_profile_revision, max_output_tokens, prompt)` under `UNIQUE(session_id, request_key)`. Replays return the existing run (`created: false`) **before** profile/vault lookup, so an identical retry succeeds after profile edit, deletion, disconnect or daemon restart (and never launches another stream). Changed payloads return `-32005` (`CONFLICT`). For a new `request_key`, stale `expected_base_url` or `expected_profile_revision` returns `-32005` (`CONFLICT`), disabled `streaming` capability, unimplemented protocol adapter or missing/invalid credential fail before any network request with `-32602`. Only the durable creator launches the runner (racing starts produce one run and at most one model request). The bound model and endpoint (`snapshot.model()`, canonical `snapshot.base_url()` -> `<base>/responses` for Responses) are persisted as sanitized `selection` metadata and never change when the profile is later edited.
- Storage and batching (migration V4): additive `ALTER TABLE` columns on `runs` and `events` plus `run_streams` (`message_id`, `message_status`, `total_bytes`, `finish_reason`) and `run_stream_segments` (`PK(run_id, byte_offset)` contiguous UTF-8 byte offsets). Each committed batch is appended to segments and `run.progress` event (`message_content` = segment text, `byte_offset` = start offset, `seq` = monotonic event sequence) in ONE `IMMEDIATE` transaction. Batches flush at 8 KiB of UTF-8 text (char-boundary split) or every 50 ms (whichever is first), bounded and promptly visible before the server sends its terminal record. `MAX_STREAM_SEGMENT_BYTES = 8 KiB` is also enforced at the SQL boundary for `append_stream_batch` and terminal `tail_text` (`InvalidStreamSegment`, rejected atomically); the capped-output path and pre-terminal pending text drain in these same bounded batches before finalizing, so every committed event fits a `limit=1` replay frame (verified over named pipes for one >4 MiB delta with escape-heavy multibyte text). Duplicate/ambiguous batch writes are idempotent by `(run_id, byte_offset)` and reconciled by reading back committed bytes before any re-append; retries are bounded (30 s budget, 50–500 ms backoff). Never persisted: API keys, vault refs, `Authorization` headers or vendor HTTP/SSE bodies.
- Partial-output and inline snapshot bounds: terminal transitions commit bounded optional tail text, usage, `finish_reason` and state CAS in ONE transaction; terminal CAS means cancel-vs-complete has exactly one winner and at most one terminal event. `message_status` is `complete` only when the run ends `succeeded` with `finish_reason = "stop"`; all other terminal outcomes are `partial`. Full text is stored in append-only segments (replayable from events or `run.output` pages for any terminal outcome). `runs.result_text` is written only for complete inline outputs `<= 32 KiB`; partial outputs keep `result_text: null` (the assistant `messages` row still carries inline partial text `<= 32 KiB` while larger inline copies are omitted). Event pages estimate budget with worst-case JSON escaping (6x) so escape-heavy UTF-8 never overflows the 1 MiB frame budget — verified for >1.4 MiB text over real named pipes for both 1.3 and older 1.2 clients calling `session.get`/`run.get`/`run.subscribe`. Absent or `usage: false` usage stays `NULL`/`None` (never zero-filled).
- Lifecycle, errors and recovery: profile `timeout_ms` is the adapter's absolute deadline (`provider_timeout` on expiry). `cancel_run` first registers `in_flight_cancels` atomically under the lifecycle gate only when `shutting_down` is false (after shutdown closes the gate it returns `ShuttingDown` immediately with no task, signal or storage write), then immediately signals the active runner under its per-run `dispatch_lock` (stopping producer connect/headers/body reads via `ProviderStream::cancel()` without waiting on external SQLite locks), and performs durable `cancelled` persistence and ambiguous-result read-back reconciliation in a lifecycle-owned task, so dropping/aborting the cancel caller never loses the producer signal or the durable write. Runner dispatch and cancellation are linearized on that same `dispatch_lock` after `begin_run`: a cancellation signalled before dispatch is seen under the lock and never calls `provider.stream`; a dispatch that wins the lock first is immediately cancelled by the runner's cancel branch. Each worker is supervised by an outer task holding the active guard until the inner worker `JoinHandle` finishes; a panic at `Provider::stream` entry or elsewhere in the worker is reconciled to a terminal `failed` (`stop_reason: "provider_worker_failed"`, `message_status: "partial"`, static label with no panic payload, at most one terminal event via CAS), or marks the service `degraded` if terminal persistence cannot complete. Producer-task panics surface through `ProviderStream` as `provider_unavailable`. Active admissions, in-flight client cancels and runs block daemon idle shutdown. Daemon shutdown closes admission under the same lifecycle gate and drains all in-flight starts and registered client cancels (including vault resolution, blocking-pool adapter `build` and storage admission, with shutdown rechecks after credential resolution/build and under the gate lock), then active workers and final recovery, before joining the single-writer thread and releasing `store.lock`. There is no give-up deadline that releases ownership early: the `shutdown_grace` interval (default 30 s) only re-signals cancellation, so a slow or failing drain never hands the store to a competing supervisor while work can still run. Terminal mappings:
  - `stop` -> `succeeded`, `finish_reason: "stop"`, `message_status: "complete"`, `stop_reason: "completed"`.
  - `max_tokens` -> run execution `succeeded`, `finish_reason: "max_tokens"`, `message_status: "partial"`, `result_text: null`, `stop_reason: "max_tokens"`, text and usage retained (token-capped output is a partial assistant message, also in `RunInfo.message_status` and CLI).
  - `incomplete` -> `failed`, `finish_reason: "incomplete"`, `message_status: "partial"`, `stop_reason: "provider_incomplete"`.
  - client/shutdown/provider cancel -> `cancelled`, `finish_reason: "cancelled"`, `message_status: "partial"`, `stop_reason` `cancelled_by_client`/`daemon_shutdown`/`cancelled_by_signal`/`provider_cancelled`.
  - run output limit (default 4 MiB, `max_output_bytes`) -> explicit stop `failed`, `finish_reason: "output_limit"`, `stop_reason: "run_output_limit"`, `message_status: "partial"`, prefix up to limit preserved.
  - provider/transport errors -> `failed`, `finish_reason: null`, `message_status: "partial"`, static sanitized `stop_reason`: `provider_timeout`, `provider_authentication_failed`, `provider_permission_denied`, `provider_rate_limited` (throttling), `provider_unavailable` (transport), `provider_invalid_request`, `provider_invalid_response`, `provider_unsupported_capability`. Earlier committed partial text remains accessible via `run.output`, events and (if <=32 KiB) assistant `messages.content`.
  - restart recovery -> non-terminal runs on daemon startup become `interrupted` (`finish_reason: "interrupted"`, `stop_reason: "interrupted_by_daemon_restart"`, partial text retained, `run.interrupted` emitted exactly once via state CAS; zero model requests redispatched, and replaying an accepted `request_key` returns that same `interrupted` run).
- Reconnect and dedup: `run.subscribe` long-poll pages (`after_seq`, `limit` 1..=100, `max_wait_ms` <=10000) are read on a dedicated sequential connection separate from the control connection. Dropping an in-flight RPC call future externally (as on Ctrl-C `select!`) marks `RpcConnection` unusable via a drop guard; callers must reconnect rather than reuse that socket. Reconstructing text from events: take events sorted by `seq` (dedup by `seq`, so overlapping pages/repeats never duplicate bytes), and for events with `byte_offset != null` append `message_content` (empty tail on terminal has `byte_offset == final_total`). Alternatively read `run.output` pages (consistent snapshot `last_event_seq`) and resume `run.subscribe(after_seq = last_event_seq)`. `CLI run stream`/`watch` dedup by `seq` automatically.
- CLI commands (PowerShell; synthetic loopback mock path — no external network or keys):
  - Build: `cargo build --workspace --locked` (puts `auqaflow.exe` and `auqaflowd.exe` in `target/debug/`).
  - `run stream` requires `--profile-id`. By default it fetches the current profile `base_url`/`revision` on the control connection; when both `--expected-base-url` and `--expected-revision` are passed explicitly, it skips `profile_list` and calls `run.stream_start` directly, so an exact retry works after profile edit, deletion or daemon restart while fresh missing/stale selections still fail in the backend. Stderr always prints the bound run `selection` model/endpoint and original `expected_profile_revision` from the response. Watch runs on a separate subscription connection. Ctrl-C or Ctrl-Break (or `auqaflow run cancel` from a second process) sends `run.cancel` on the control connection, reconnects a fresh subscription connection and resumes from the last processed cursor to terminal without reusing a cancelled connection or duplicating text. Exit codes: `0` for `succeeded` with `complete` message status, `6` for partial (`max_tokens` included) and other non-success terminal states (`failed`/`cancelled`/`interrupted`), `3` for RPC rejection, `5` for store identity mismatch.
  - Reproducible PowerShell session using a synthetic `mock` profile (streams `mock: <prompt>` through the real supervisor/SQLite/event path):

    ```powershell
    cargo build --workspace --locked
    $bin = ".\target\debug\auqaflow.exe"
    $data = Join-Path $env:TEMP "auqaflow-aq006-demo"
    $common = @("--data-dir", $data, "--idle-grace-ms", "60000")
    $wsId = (& $bin workspace open --path (Get-Location).Path @common | ConvertFrom-Json).workspace_id
    $ses = (& $bin session create --workspace-id $wsId --title "stream-demo" @common | ConvertFrom-Json).session_id
    $profFile = Join-Path $env:TEMP "aq006-mock-profile.json"
    '{"format":"auqaflow.profile/1","id":"local-mock-stream","protocol":"mock","base_url":"http://127.0.0.1:19080","model":"mock-stream-model","timeout_ms":30000,"capabilities":{"streaming":true,"usage":true}}' | Set-Content -Path $profFile -Encoding UTF8
    & $bin profile import --file $profFile @common
    # Watch full streaming run to completion (or add --no-wait to print run JSON immediately):
    & $bin run stream --session-id $ses --request-key "req-local-1" --prompt "hello streaming" --profile-id "local-mock-stream" @common
    # Exact idempotent replay using original preconditions (survives profile edit/delete/restart):
    $p = & $bin profile list --id "local-mock-stream" @common | ConvertFrom-Json
    $rev = $p.profiles[0].revision
    $base = $p.profiles[0].base_url
    & $bin run stream --session-id $ses --request-key "req-local-1" --prompt "hello streaming" --profile-id "local-mock-stream" --expected-base-url $base --expected-revision $rev --no-wait --json @common
    # Resume from a known event cursor in another terminal (deduplicates by seq):
    & $bin run watch --run-id "<run_id>" --after-seq 0 @common
    # Fetch bounded text pages / cancel from another client:
    & $bin run output --run-id "<run_id>" --after-byte 0 --max-bytes 1024 @common
    & $bin run cancel --run-id "<run_id>" @common
    # NDJSON lines (started / delta / terminal) for programmatic consumption:
    & $bin run stream --session-id $ses --request-key "req-local-2" --prompt "second turn" --profile-id "local-mock-stream" --json @common
    ```

  - For `openai-responses` streaming runs, point the profile's `base_url` to a local loopback HTTP SSE fixture (plain HTTP is permitted only for loopback by profile validation), store a synthetic key via `credential set` (masked, piped or `--from-env` variable name), and run the same `run stream` command — the daemon verifies `expected_base_url` and `expected_profile_revision` and sends credentials only as sensitive `Authorization` to that approved endpoint. The automated offline tests covering the full matrix are `cargo test --locked -p auqaflow-application --test profile_stream_runs`, `cargo test --locked -p auqaflow-daemon --test streaming_rpc_e2e` and `cargo test --locked -p auqaflow-cli --test stream_cli_e2e`.

## Multi-turn conversations and CLI chat (protocol 1.4 / AQ-007, fixture-tested)

`auqaflow chat` continues a persistent session through the daemon supervisor using an explicit profile and `protocol 1.4` (`CAP_CHAT = "chat"`). The daemon assembles bounded context from durable segments and sends it with the new prompt to the selected profile's model and approved endpoint. It never sends workspace files, never falls back to another provider and never reads account environment keys. AQ-006 `run.stream_start` (1.3 single-turn) and 1.0–1.2 methods are unchanged.

- Methods (negotiated 1.4 + `chat` capability + verified `expected_store_identity` required; older/missing-capability connections get `METHOD_NOT_FOUND`):
  - `chat.context_preview` (params: `session_id`, `prompt`, `profile_id`, `expected_base_url`, `expected_profile_revision`, `expected_store_identity`, optional budget fields): read-only deterministic context preview returning `context`, `model`, `protocol`, `base_url`, `profile_id`, `profile_revision`, `destination_changed`, `requires_consent` and `prior_destinations` (<=16). Reads no vault secret, persists nothing and sends no model request.
  - `chat.turn_start` (same fields plus `request_key`, optional `max_output_tokens`, optional `expected_context_hash` / `expected_history_watermark` and `history_consent: { confirm_share, context_hash, history_watermark, session_id, target_profile_id, target_profile_revision, target_protocol, target_base_url, target_model, store_identity }`): admits one durable turn and returns `{ run, created, context, expected_profile_revision }`. `context` on replay is the **original persisted context**, not recomputed.
  - `chat.turn_lookup` (`session_id`, `request_key`, `expected_store_identity`): read-only exact lookup of an already-admitted turn returning `{ turn: { run, context, profile_id, expected_base_url, expected_profile_revision, max_output_tokens, max_context_bytes, max_context_turns, max_estimated_tokens } | null }` recovered from its verified persisted payload and `turn_contexts` row. Reads no vault secret and dispatches nothing.
  - `chat.history` (`session_id`, `expected_store_identity`, optional `offset` from newest and `limit` 1..=10): bounded page of `turns` in chronological order within the page, each with `state`, `message_status` (`in_progress`/`complete`/`partial`), `finish_reason`, `stop_reason`, `usage`, `selection`, `output_bytes`, `last_event_seq`, `prompt_preview` (<=256 bytes) and optional `context`. Full text is read with bounded `run.output` pages.
  - Typed Rust client: `DaemonClient::chat_context_preview`, `chat_turn_start`, `chat_turn_lookup`, `chat_history` (handshake requests 1.4 and checks store identity and `chat` capability locally). JSON Schema and TypeScript artifacts are generated from Rust types.
- Context policy (`policy_version: "chat-context-v1"`):
  - Ordering is durable insertion order (`runs.rowid`), never timestamp ties. Only profile-backed stream turns (`selection` + `run_streams` row) that finished `state=succeeded`, `message_status=complete` and `finish_reason="stop"` qualify as complete pairs. Partial, failed, cancelled, interrupted, in-progress and `max_tokens` turns stay visible and replayable with status/usage but are excluded from model context by default; their reasons are `max_tokens`, `incomplete`, `cancelled`, `interrupted`, `failed`, `partial`, `in_progress`. Legacy synchronous `run.start` mock runs and pre-V4 rows without stream metadata are excluded as `legacy_mock` (local mock outputs never silently become remote context).
  - Each included pair is the exact original user prompt followed by its **full** assistant text read from `run_stream_segments` (works above the 32 KiB inline threshold; never from `result_text`), followed by the current prompt once, oldest pair first. Messages are never trimmed or summarized.
  - Budget defaults and hard limits: `max_context_bytes` default 131,072 (allowed 1,024..=524,288, hard max 512 KiB); `max_context_turns` default 32 (allowed 1..=128); `max_estimated_tokens` default 32,768 (allowed 256..=131,072) using explicit estimate `ceil(utf8_bytes / 4)` per message. Current prompt reserves budget first; a prompt that alone exceeds budget (or normal prompt rules) is rejected with `-32602` before any model work. Candidate scan window is bounded to `clamp(4 * max_turns, 64, 512)` latest runs and reads byte lengths/metadata only until selected pairs are fetched (selected text total <= `max_bytes`).
  - Selection keeps a contiguous newest chronological suffix of complete eligible pairs: walking newest-to-oldest, once an eligible pair does not fit remaining bytes, turn count or token estimate (`budget_bytes` / `budget_turns` / `budget_tokens` reason), all older eligible pairs are excluded too. Incomplete/cancelled/legacy pairs never break that suffix and keep their own omission labels. Chosen pairs are emitted oldest-to-newest. Persisted `context` exposes `included_run_ids`, ordered `included_message_ids` (user,assistant per pair), `history_watermark` (SHA-256 over session run count/max rowid/active count and scanned run state/bytes/seq), `context_hash` (SHA-256 over exact model input messages), `history_bytes`, `estimated_tokens`, `total_input_bytes`, `session_total_runs`, `scanned_runs`, `omitted_total` (`session_total_runs - included_count`), sorted `omitted_by_reason` (includes `scan_window` count for older runs outside the scan window) and `omitted_sample` (<=32 items). Sum of `omitted_by_reason` equals `omitted_total`.
- Consent and preconditions (enforced in backend for all RPC callers, before vault resolution or provider build):
  - Same `(profile_id, protocol, model, base_url)` as every included pair needs no destination consent (a revision-only edit such as timeout still requires current `expected_profile_revision` match; switching protocol `mock` -> `openai-responses` on the same profile/model/endpoint does require consent).
  - If any included pair's bound `(profile_id, protocol, model, base_url)` differs from the selected profile/protocol/model/endpoint, `requires_consent` is true and admission requires `history_consent` bound to the exact destination profile ID and revision, protocol, canonical `target_base_url`, `target_model`, verified `store_identity`, `session_id`, `history_watermark` and `context_hash` (plus `confirm_share: true`). Consent for one profile is rejected on another profile even when endpoint, model and history match. Missing or mismatched consent returns `-32008` (`HISTORY_CONSENT_REQUIRED`) with `data` carrying all of those target fields plus `prior_destinations`, and **no vault read, provider construction or model request** occurs. Supplied stale consent or mismatched `expected_context_hash`/`expected_history_watermark` returns `-32005` conflict (fail closed).
  - Ambiguous admission errors (e.g. commit succeeded before `Busy`) reconcile by `request_key`; when the committed row belongs to this candidate `run_id`, its immutable context from the same atomic transaction is used directly without an unprotected post-commit read. If commit reconciliation itself stays unconfirmed, the service atomically closes run admission under the lifecycle gate and enters degraded controlled recovery: it wakes both active-watch subscribers and the dedicated `lifecycle_recovery_watch` channel (which daemon `run_until` selects on alongside `active_runs_rx`), signals cancellation and drains admitted work, reconciles durable non-terminal rows via `recover_interrupted` while retaining the writer and store lock, and prevents late worker dispatch via `dispatch_lock` — without relying on open-client idle timeouts or model redispatch.
  - Idempotency payload covers caller intent `(profile_id, expected_base_url, expected_profile_revision, max_output_tokens, prompt, resolved budget)` — not consent tokens or computed context hashes. Identical retries return the original run and its persisted context before context/history or profile/vault lookup even after later turns, profile edit, profile deletion or daemon restart; changed intent on the same key returns conflict. Only the durably admitted creator dispatches one model request.
- Session serialization and legacy one-turn interaction:
  - Conversational admissions serialize per session via fixed 64 striped async mutexes (hashed by `session_id`) held by a lifecycle-owned task tracked by `in_flight_starts`. A dropped initiating client never releases the reservation early or abandons an admitted run; independent sessions progress concurrently; errors and daemon restarts release reservations cleanly (startup `recover_interrupted` turns non-terminal admitted runs to `interrupted` once with partial text kept and no redispatch).
  - Admission commits in ONE `IMMEDIATE` SQLite transaction (`start_turn_run`) that checks idempotency first, rejects when another non-terminal run is active in the session (`concurrent turn active in session`, `-32005`), re-verifies `history_watermark` (stale -> `-32005` and full rollback) and inserts run, user/assistant rows, `run_streams`, `run.queued` event and immutable `turn_contexts` metadata atomically.
  - Legacy 1.3 `run.stream_start` and 1.1 `run.start` admission rules are unchanged: an active legacy run blocks `chat.turn_start` with concurrent-turn conflict; a legacy run starting concurrently with chat admission is caught by the active-run/watermark checks. A legacy run started *after* a chat turn was admitted can run concurrently without altering that chat turn's immutable `ModelRequest` or context metadata; its partial/complete output is filtered by the normal eligibility rules for later turns.
  - Chat turns reuse AQ-006 supervision, cancellation (`run.cancel` or Ctrl-C/Ctrl-Break), partial/MaxTokens mapping, worker panic reconciliation, shutdown drain and store-lock ownership semantics unchanged.
- Migration V5: additive `turn_contexts` table only (FK to `runs` with `ON DELETE CASCADE`); existing V1–V4 tables/columns and rows are preserved.

### CLI `chat` usage and Windows commands

Flags: `--session-id <id>` OR `--workspace-id <id>` (opens a new session in that workspace; prints `session_id` first), required `--profile-id`, optional `--prompt <text>` (one-shot mode), `--request-key <key>` (requires `--prompt`), `--max-output-tokens`, `--max-context-bytes`, `--max-context-turns`, `--max-estimated-tokens`, `--expected-base-url` / `--expected-revision` (optional pair of original selection preconditions), `--yes-history`, `--no-restore`, `--json`, and standard connection flags.

- Startup prints the session ID then restores the latest history page (up to 10 turns via `chat.history`) with explicit status labels (`complete`, `partial: max_tokens`, `partial: cancelled`, etc.) and assistant text via bounded `run.output` pages (display cap 32 KiB per turn with a pointer to full `run output`).
- Interactive stdin is read on a dedicated OS thread into a bounded channel. Slash commands: `/exit` or `/quit` (clean exit `0`), `/profile <id>` (switch profile for subsequent turns with fresh revision lookup), `/help`. EOF or Ctrl-C/Ctrl-Break at an idle prompt exits cleanly (`0`) without hanging on stdin. During a turn, Ctrl-C/Ctrl-Break cancels only the current turn via the control connection, drains to terminal on a reconnected subscription connection without duplicating output, and returns to the next prompt; interactive orderly exit returns `0` even after partial/cancelled turns. In `--prompt` mode exit is `0` only for complete `succeeded` and `6` for partial/cancelled/other terminal states (`3` for RPC rejection, `5` for store mismatch).
- Fresh turns preview and display model/endpoint and bounded included/omitted context to stderr (or NDJSON `context` line in `--json`), then submit with `expected_context_hash` + `expected_history_watermark`. Cross-destination turns ask for `y`/`yes` confirmation naming the target profile ID, model and endpoint unless `--yes-history` was passed; declining sends nothing and creates no run (`consent_declined` NDJSON line in `--json`).
- Exact replay is lookup-first: before fetching the current profile or computing a new preview, the CLI calls `chat.turn_lookup` by `(session_id, request_key)`. If found, it submits `chat.turn_start` directly with the original `expected_base_url` / `expected_profile_revision` and persisted context (no current profile lookup, no new history, no consent prompt), renders the **original admitted `context`**, and verifies the full original intent on the backend (`prompt`, profile, budgets, `max_output_tokens`, original revision/base_url, session/store and key). Identical retries therefore succeed after subsequent turns, cross-destination history, profile edit, profile deletion and daemon restart; changed intent or fresh missing/stale selections fail with RPC conflict/not-found (`3`).
- On interrupted submission RPC the CLI does not blindly resubmit the model request: it reconnects on the configured store/endpoint routing and uses `chat.turn_lookup` plus verified idempotent lookup to resume watching. During transport recovery the request always carries the captured attempted `expected_base_url`/`expected_profile_revision` from the original submission (never replaced by a competing run's lookup values), so a key now bound to different preconditions returns `-32005` conflict instead of a false success; manual recovery instructions include the original attempted selection flags, prompt, budgets and non-default `--endpoint`/`--data-dir` routing. On watch interruption it recovers the terminal snapshot via `run.get` or prints exact `run watch` / `run output` commands with the `run_id`. Both `run_id` and `request_key` are printed per turn so a second process can run `run watch --run-id <id>`, `run output --run-id <id>` or `run cancel --run-id <id>`.

Reproducible local PowerShell demo with a synthetic `mock` profile (real supervisor, SQLite, event replay and context assembly; no HTTP server, no credential and no external network):

```powershell
cargo build --workspace --locked
$bin = ".\target\debug\auqaflow.exe"
$data = Join-Path $env:TEMP "auqaflow-aq007-chat-demo"
$common = @("--data-dir", $data, "--idle-grace-ms", "60000")
$ws = (& $bin workspace open --path (Get-Location).Path @common | ConvertFrom-Json).workspace_id
$profFile = Join-Path $env:TEMP "aq007-mock-chat-profile.json"
'{"format":"auqaflow.profile/1","id":"local-mock-chat","protocol":"mock","base_url":"http://127.0.0.1:19490","model":"mock-model","timeout_ms":30000,"capabilities":{"streaming":true,"usage":true}}' | Set-Content -Path $profFile -Encoding UTF8
& $bin profile import --file $profFile @common

# Option A: interactive typed loop (try two prompts, Ctrl-C during a turn, /exit; or reopen by --session-id):
& $bin chat --workspace-id $ws --profile-id "local-mock-chat" @common
# Note the printed session_id to resume in a new window:
& $bin chat --session-id "<session_id>" --profile-id "local-mock-chat" @common

# Option B: PowerShell 7 piped two-turn UTF-8 input with NDJSON output:
$utf8NoBom = [System.Text.UTF8Encoding]::new($false)
$inFile = Join-Path $env:TEMP "aq007-chat-input.txt"
$outFile = Join-Path $env:TEMP "aq007-chat-output.jsonl"
[System.IO.File]::WriteAllText($inFile, "第一轮 hello`n第二轮 world`n/exit`n", $utf8NoBom)
& {
    $OutputEncoding = $utf8NoBom
    Get-Content -LiteralPath $inFile -Encoding utf8 | & $bin chat --workspace-id $ws --profile-id "local-mock-chat" --json @common | Set-Content -LiteralPath $outFile -Encoding utf8NoBOM
}
# Inspect `context.included_run_ids` of the second turn (contains turn 1's run_id) and terminal usage/status.
```

For a real `openai-responses` profile, import the profile with `base_url` pointing to an approved endpoint (loopback HTTP only for local fixtures), store a synthetic key with `credential set` (masked console, `--from-env VAR` or stdin — never on command line), and run the same `chat` commands. On profile switch (`/profile <id>` or new CLI `--profile-id`), the CLI/backend require explicit consent before reusing included history on the new model/endpoint.

M2 exit demonstration (two turns, cancel third after visible delta, client exit + daemon restart, reopen and continue fourth, second client observation, Responses HTTP payload checks and canary scan) is automated in:

```powershell
# Real CLI + daemon processes over Windows named pipes, synthetic providers and loopback Responses HTTP fixtures:
cargo test --locked --offline -p auqaflow-cli --test chat_cli_e2e
cargo test --locked --offline -p auqaflow-daemon --test chat_rpc_e2e
# Context policy, budget, consent, concurrency, idempotency and fault recovery at application/storage/core layers:
cargo test --locked --offline -p auqaflow-application --test chat_conversation
cargo test --locked --offline -p auqaflow-storage --test chat_store
cargo test --locked --offline -p auqaflow-core context::
```

## Workspace layout

- `crates/core` (`auqaflow-core`): domain message/response and provider-profile types (`profile` module with URL/model/timeout validation and immutable `ValidatedProfileSnapshot`), `Provider` (sync `complete` and async `stream` with bounded `ProviderStream` over Tokio channels), `CredentialStore` (set/resolve/clear) and `RunStore` ports; no HTTP client, SQLite, UI or Windows dependencies.
- `crates/application` (`auqaflow-application`): run orchestration, profile use cases and vault/DB binding coordination (`profiles` module with `ProfileService` and failure-injectable `InMemoryCredentialVault`), and synthetic test fixtures (`fixtures` module).
- `crates/providers` (`auqaflow-providers`): deterministic offline `MockProvider` (sync + streaming), fixture-tested `OpenAiResponsesProvider` over reqwest/rustls with incremental SSE decoding, and `ProviderRegistry` / `ProviderAdapterFactory` registration and capability boundary (rejects duplicate protocol registrations and never falls back to mock for unimplemented adapters).
- `crates/storage` (`auqaflow-storage`): SQLite adapter (bundled rusqlite, WAL, foreign keys, migrations v1..=v5 covering sanitized `provider_profiles`, credential reference metadata, streaming run segments and admitted conversation context metadata) with supervised bounded single-writer thread and exclusive store lock.
- `crates/protocol` (`auqaflow-protocol`): portable JSON-RPC 2.0 envelopes, 1 MiB little-endian framing, version/capability negotiation (`1.0`, `1.1`, `1.2`, `1.3`, `1.4`, store identity field) and schema/TypeScript export (no Windows APIs).
- `crates/platform` (`auqaflow-platform`): Windows named pipes with logon-SID DACL and peer verification, volume/FileId `store_identity`, Windows Credential Manager vault adapter (`WindowsCredentialVault`), masked console input and detached process spawning.
- `crates/client` (`auqaflow-client`): RPC connection with request-id correlation, peer checks, store-identity handshake verification before credential calls and typed profile/credential methods.
- `apps/daemon` (`auqaflowd`): local RPC daemon process and lifecycle runner wiring `RunService` and `ProfileService` with the Windows vault (or injected test vault).
- `apps/cli` (`auqaflow`): command-line client with `health`, `workspace`, `session`, `run`, `profile` and `credential` commands.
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

### 持久会话、mock 运行与事件重放（协议 1.1，后续扩展至 1.2/1.3）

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

协议次版本现为 `1.4`（主版本仍为 `1`）。`1.0` 客户端协商到 `1.0`（仅 `health`）；`1.1` 客户端协商到 `1.1`（`health`、`workspace`、`session`、`run`、`events`）；1.2 增加 `profile`、`credential` 能力与 `store_identity` 字段；1.3 新增 `run_stream` 能力与 `run.stream_start`、`run.output` 两个方法（见下方 AQ-006 章节）；1.4 新增 `chat` 能力与 `chat.context_preview`、`chat.turn_start`、`chat.history` 三个方法（见下方 AQ-007 章节）。`1.3` 连接只获得原有 8 个能力（不含 `chat`）；版本不足或请求 `capabilities` 未包含对应能力的连接调用相应方法返回 `METHOD_NOT_FOUND`；1.0–1.3 既有行为与线上字段不变。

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

### 模型服务配置与 Windows 凭据库（协议 1.2 / AQ-004）

Profile（模型服务配置）指定协议族、校验后的规范化 `base_url`、手动选择的模型、超时与可选能力覆盖。全部操作通过 daemon 内 RPC（`profile.import`、`profile.list`、`profile.update`、`profile.delete`）完成，**配置与导入过程绝不发起任何网络或模型发现请求**。密钥只通过 `credential.set` 只写地进入 daemon 的 Windows 凭据管理器（`CredentialStore` 端口），通过 `credential.clear` 清除。本任务的测试不使用任何真实密钥或计费请求。

当前协议族与适配器状态：

| `protocol` | `adapter_status` | 说明 |
| --- | --- | --- |
| `openai-responses` | `implemented` | 已通过合成 fixture 验证文本流式，并于 2026-12-26 通过一次 DeepSeek `deepseek-flash` Responses API 文本流式实机测试。 |
| `openai-chat` | `not_implemented` | 待实现：OpenAI Chat Completions 兼容端点（如 DeepSeek 自定义地址）。 |
| `anthropic-messages` | `not_implemented` | 待实现：Anthropic Messages 协议族。 |
| `gemini-generate-content` | `not_implemented` | 待实现：Google Gemini GenerateContent 协议族。 |
| `mock` | `implemented` | 确定性离线 mock provider（支持同步 `complete` 与异步 `stream`）。 |

`ProfileInfo` 只返回脱敏字段：`id`、`protocol`、规范化 `base_url`、`model`、`timeout_ms`、解析后的 `capabilities`（`streaming`、`tool_use`、`parallel_tool_calls`、`model_discovery`、`usage`）、`credential_configured`、`credential_cleanup_pending`（是否有已退役 vault 条目因删除失败仍待清理）、`revision`（不透明配置代次令牌，每次插入/更新/覆盖导入/set/clear/删除重建都会生成新值）、`adapter_status` 与时间戳。`openai-responses` 的 `implemented` 表示适配器代码已通过 fixture 测试，不代表已做真实厂商验证。`ProfileInfo.capabilities` 是配置解析后的模型族能力，编译后的适配器实际能力以 `Provider::capabilities()` / `ProviderRegistry::adapter_capabilities` 为准（见下文 AQ-005 节）。接口绝不返回密钥或内部 vault 引用。

#### 版本化 JSON 导入格式与端点规则

只接受 `format = "auqaflow.profile/1"`。未知字段（包括内嵌密钥、`credential_ref`、脚本等字段）、字段类型错误、不支持的版本、非法 ID/模型/超时均以 `-32602`（`INVALID_PARAMS`）拒绝且不回显输入内容。Profile ID 为 1..=64 个 ASCII 字符，以字母或数字开头，可含字母数字与 `.`、`_`、`-`。`model` 去首尾空格后非空且不超过 128 字节。`timeout_ms` 范围为 1..=600000（1 毫秒到 10 分钟）。

示例文件位于已跟踪的 `examples/profiles/openai-chat-synthetic.json`（JSON 内容同上英文节示例）。

端点校验与规范化（使用 `url` 解析器）：

- 仅允许 `https` 与 `http`；明文 `http` 仅限本机回环主机 `localhost`、`127.0.0.0/8`（含 `127.1` 等会被解析器归一化的写法）和 `[::1]`。
- 拒绝内嵌 userinfo（含空用户名 `https://@...`）、任何查询串 `?...`（杜绝 query 凭证）、fragment `#...`、反斜杠、控制字符、首尾空格以及端口 `0` 或超出 `1..=65535` 的端口；错误信息绝不回显 URL。
- 规范化结果统一 scheme 与主机为小写、去掉默认端口（HTTPS 443、HTTP 80）、经解析器消解 `.`/`..` 路径段并去除路径末尾斜杠（如 `HTTPS://API.DeepSeek.COM:443/` 与 `https://api.deepseek.com` 都归一为 `https://api.deepseek.com`）。
- 2,048 字节上限同时作用于输入与**规范化后的百分号编码结果**：任何规范化后超过 2,048 字节的 Unicode URL 第一次就会被拒绝，所有被接受的规范化 URL 都有界且满足 `normalize_base_url(canonical) == canonical` 自洽回环。

重复、更新与删除语义：

- `profile.import` 默认（或 `--on-duplicate reject`）遇到已有 ID 返回 `-32005`（`CONFLICT`，CLI 退出码 3），不改动原配置。加 `--replace`（或 `--on-duplicate replace`）显式覆盖，返回 `created: false, replaced: true`。
- 更新时若规范化后的 `base_url` 未变（含等价 URL 写法）则保留凭据绑定；若 `base_url` 改变，则在**同一个 SQLite 事务**中更新 URL、生成新 `revision`、清空 `credential_ref` / `credential_base_url` 并把旧引用标记为日志 `cleanup_pending`，随后执行 vault 清理通道。删除先在一个事务中删行并在同一事务中退役其引用，再清理 vault；即使 vault 删除失败，删除后重建同 ID profile 也绝不绑定旧凭据。

#### 凭据库命名空间、存储身份核验、代次配对与清理日志

- vault 条目为 Windows 凭据管理器 Generic 凭据（`CRED_TYPE_GENERIC`、`CRED_PERSIST_LOCAL_MACHINE`），TargetName 形如 `auqaflow/v2/store=<store_key>/profile=<profile_id>/ref=<每次set新生成的随机ref>`。其中 `store_key` 为底层目录对象身份（`winfs-<16位hex卷序列号>-<32位hex文件ID>`，来自 `GetFileInformationByHandleEx(FileIdInfo)`）。不同数据目录下相同 profile ID 与 URL 的凭据完全隔离。vault 写操作（`set`/`clear`）在同一会话的所有 daemon/CLI 进程间通过命名内核互斥锁（`Local\auqaflow-credential-vault-write-v1`）串行化，避免 Windows 并发 `CredWriteW` 丢失新写入的凭据条目；读取（`CredReadW`）不加锁、保持并发。
- **所有 profile 与凭据方法**的 store identity 核验：`initialize` 返回 `store_identity`；`DaemonClient` 的全部 6 个 profile/credential 方法在握手身份与本地目录对象身份不一致或未验证时，在发送任何 RPC 前直接 fail-closed 返回 `StoreIdentityMismatch`（CLI 退出码 `5`），并检查对应的 `profile`/`credential` capability 已协商。daemon 端对全部 6 个 RPC 强制要求非可选参数 `expected_store_identity` 并与本进程真实 store identity 比对：缺字段返回 `-32602`，不匹配返回 `-32007`（`STORE_IDENTITY_MISMATCH`），均在调用服务前拦截。1.0/1.1 和纯 health 客户端不受影响。
- 快照/凭据配对与 `revision` 前置条件：
  - 每个 profile 带 `revision` 不透明令牌（SQL `lower(hex(randomblob(16)))`），每次配置或凭据变更及重建都会更新；A→B→A 端点改回也无法绕过。
  - `credential.set` 参数强制包含 `expected_base_url` 与 `expected_revision`。`ProfileService` 在序列化锁内、**任何 vault 写入之前**校验二者，SQL 绑定事务内再次 CAS 核对并同时写入新 `revision`；过期或不符一律返回 `-32005`（`CONFLICT`）。CLI 先从 daemon 读取 profile，向 stderr 打印 `approving credential for profile '<id>' at endpoint <base_url>` 展示批准的端点，然后才读取密钥（掩码终端、`--from-env` 或 stdin）并提交刚才展示的那组 `base_url` 和 `revision`。
  - 配对获取接口为 `acquire_bound_profile(id)`（一把锁内原子取得快照与对应凭据）与 `resolve_snapshot_credential(&snapshot)`（快照代次过期时返回 `Conflict` 拒绝，绝不返回新端点凭据），返回 `BoundProfileCredential`（`ValidatedProfileSnapshot` + `Option<Credential>`）。`ProviderAdapterFactory::build(&BoundProfileCredential)` / `build_for_binding` 把这对数据直接传入适配器构建接口。
- 持久化清理日志与一致的写入顺序（SQLite 迁移 v3 新增 `vault_ref_journal` 表，配合 `ProfileService` 异步互斥锁与单写线程）：
  - 日志按引用后缀记录 `pending_write`（在 `vault.set` **之前**先落库）、`active`（被 profile 引用）与 `cleanup_pending`（已退役待删）三种状态。迁移 v3 会把已有 v2 `credential_ref` 回填为 `active` 并生成非空 `revision`，升级不误伤已有有效绑定。
  - `credential.set`：先写 `pending_write` 日志 -> 写 OS vault 新随机 ref -> 在一个 SQL 事务内按 `base_url` + `revision` CAS 更新 DB 指针、提升新日志为 `active`、退役旧引用为 `cleanup_pending` -> 提交后执行清理通道删除 `cleanup_pending` 条目。vault 写失败保留原有效绑定与旧 vault 条目不动并清理/标记未提交 ref；数据库提交歧义时先回读确认是否已提交，绝不删掉可能已生效的新密钥。
  - `credential.clear`、改端点与删除在**同一 SQL 事务**内先清/改绑定并把旧引用标记 `cleanup_pending`；vault 删除失败只留下持久化 `cleanup_pending` 记录，profile 已无法再解析旧密钥，返回 `credential_configured: false` 且 `credential_cleanup_pending: true` 准确报告待清理状态。
  - 每次变更后、`profile.list` 返回前、daemon 启动接受客户端前（`retry_vault_cleanup`）以及手动调用 `ProfileService::retry_vault_cleanup()` 都会重试清理。对账会把实际已写入 DB 指针的 `pending_write` 恢复为 `active`，把崩溃遗留但未被引用的 `pending_write` 孤儿转为 `cleanup_pending` 后从 vault 删除。vault 恢复后重复 `credential.clear` 即可彻底清掉上次未删掉的 vault 条目和日志记录。对已存在 profile 重复 clear 幂等成功；对不存在 profile 的 set/update 返回 `-32004`（`NOT_FOUND`）。`profile.delete` 结果新增 `credential_cleanup_pending` 与 `pending_cleanup_count`：即使 profile 行已不在也会先尝试清理并报告剩余待删项；对已删除 ID 重复 delete 返回 `deleted: false`（区分行删除与清理），同时继续重试清理直到 vault 恢复后返回 `credential_cleanup_pending: false`。
  - 自动拉起 daemon 的子进程环境隔离：CLI `credential set --from-env <VAR>` 会把变量名放入 `ClientOptions.excluded_env_vars`，客户端从父环境快照构建显式 UTF-16 环境块（不修改父进程环境），排除该变量（Windows 大小写不敏感）后通过 `CreateProcessW` + `CREATE_UNICODE_ENVIRONMENT` 传给子进程，保留 `SystemRoot`、`TEMP`、`PATH` 等必要平台变量，密钥不会留在长期 daemon 的环境变量里。交互式掩码输入若关闭回显失败会立即中止且**不读取任何输入**；读取成功或失败都会恢复原控制台模式。
  - 受监管的凭据写入与取消安全：`credential.set` 的 vault 写入、绑定与对账在生命周期自持的独立 Tokio 任务中执行，外层调用 future 只等待 `oneshot` 结果并持有设置共享取消标志的 `Drop` 守卫。因此丢弃/abort 调用任务、客户端断开或启动 daemon 关闭都不会中途丢弃 `op_lock` 或丢下仍在执行的 `spawn_blocking(vault.set)`。在途引用后缀保存在互斥保护的集合中，所有清理通道在 SQL 对账与 vault 清理中都排除在途引用、绝不删除其日志记录。`retry_vault_cleanup` 对仍在阻塞的 vault 写不会无限等待（先做有界 `op_lock` 等待，超时后走排除在途引用的非阻塞清理）。阻塞写结束后，若已被取消或正在关闭则跳过绑定提交（保留原绑定），把自己的日志项标记 `cleanup_pending` 并移出在途集合后清理刚写入的密钥。daemon 关闭时 `shutdown_vault_ops` 先停止新准入并标记取消所有待提交写入，随后**不设放弃所有权 deadline 地**排空全部受监管任务：只要还有 vault 写可能执行（即使超过 30 秒），SQLite 写线程与独占 `store.lock` 都保持持有、store 队列对内层任务可用，直到 `active_tasks == 0` 且最终日志对账完成后才停止并 join 写线程、释放 `store.lock`。因此慢 vault 写绝不会导致 store 所有权在写入仍执行时交给新监督者。
  - CLI 为 `credential set` 通过 `profile.list` 的可选 `id` 参数（CLI 对应 `profile list --id <id>`）做精确 ID 查询，不再只拉前 100 条，因此第 101 个及以后的 profile 同样可以正常配置凭据。
  - 所有阻塞 vault 调用放在 Tokio `spawn_blocking` 线程池执行。`Credential` 及 `CredentialSetParams`、`ProfileImportParams` 的 `Debug` 均脱敏；vault 失败映射为固定文案的 `-32603` 错误。测试使用可注入 set/resolve/clear 故障的内存 `InMemoryCredentialVault` 与合成 canary 密钥。

#### CLI 命令与本地数据位置

所有命令支持 `--endpoint`、`--daemon-path`、`--data-dir`、`--startup-timeout-ms`、`--idle-grace-ms`，成功时向 stdout 输出脱敏 JSON。退出码：`0` 成功、`3` 结构化 RPC 错误、`5` 存储身份不匹配、`1` 本地输入或启动失败、`2` 参数语法错误。**刻意不提供 `--key` / `--secret` 参数。**

```powershell
cargo build --workspace --locked
$bin = ".\target\debug\auqaflow.exe"
$demoDir = Join-Path $env:TEMP "auqaflow-profile-demo-zh-$PID"
$common = @("--endpoint", "profile-demo-zh-$PID", "--data-dir", $demoDir)

# 从示例文件导入、显式覆盖与查询更新（全部离线，不访问模型 API）
& $bin profile import --file ".\examples\profiles\openai-chat-synthetic.json" @common
& $bin profile import --file ".\examples\profiles\openai-chat-synthetic.json" --replace @common
& $bin profile list @common
& $bin profile update --id synthetic-openai-chat --model "manual-model-x" --timeout-ms 45000 @common
& $bin profile update --id synthetic-openai-chat --tool-use true @common

# 凭据输入方式（密钥绝不进入命令行参数）：
# 1) 交互式终端掩码输入（Windows 控制台关闭回显）：
& $bin credential set --profile-id synthetic-openai-chat @common

# 2) 自动化环境变量方式（只传变量名）：
$env:AQ_SYNTHETIC_DEMO_KEY = "sk-synthetic-not-a-real-key"
& $bin credential set --profile-id synthetic-openai-chat --from-env AQ_SYNTHETIC_DEMO_KEY @common
Remove-Item Env:AQ_SYNTHETIC_DEMO_KEY

# 3) 非交互管道 stdin 输入：
"sk-synthetic-piped-key" | & $bin credential set --profile-id synthetic-openai-chat @common

# 清除（已存在 profile 上幂等）与删除
& $bin credential clear --profile-id synthetic-openai-chat @common
& $bin profile delete --id synthetic-openai-chat @common
```

能力覆盖更新可使用 5 个布尔开关 `--streaming`、`--tool-use`、`--parallel-tool-calls`、`--model-discovery`、`--usage`（取值 `true`/`false`，与 `--capabilities-json` 互斥），在 Windows PowerShell 5.1 和 PowerShell 7+ 下行为完全一致。传入任一开关或 `--capabilities-json` 时会整体替换该 profile 的能力覆盖对象（未指定的字段回退到协议族默认值）；`--capabilities-json '{}'` 可清空全部覆盖。在 PowerShell 5.1 命令行上不要直接写带双引号的内联 JSON（PS 5.1 传给 exe 前会吞掉内层双引号）；配置文件用 `profile import --file` 导入最稳妥。

本地数据位置：SQLite 在 `<data_dir>\state.db`（默认 `%LOCALAPPDATA%\auqaflow`）中只保存脱敏 profile 与 `credential_ref` / `credential_base_url` / `revision` 及不含密钥的 `vault_ref_journal` 清理元数据；密钥内容只存于 Windows 凭据管理器 `auqaflow/v2/store=.../profile=.../ref=...` 目标下，可用 `cmdkey /list` 查看目标名（不会显示密钥明文）。迁移按 v1 → v2 → v3 增量执行，保留全部 M1 与 v2 数据。

复现 AQ-004 测试（全部离线、合成密钥、真实管道与真实 CLI 可执行文件）：

```powershell
cargo test -p auqaflow-application --locked --test profile_service
cargo test -p auqaflow-storage --locked --test profiles_store
cargo test -p auqaflow-platform --locked --lib windows_credential
cargo test -p auqaflow-platform --locked --lib masked_session
cargo test -p auqaflow-platform --locked --test env_scope
cargo test -p auqaflow-providers --locked
cargo test -p auqaflow-cli --locked --test profiles_e2e
cargo test -p auqaflow-cli --locked --test credential_env_probe
cargo test -p auqaflow-daemon --locked --test profiles_faults
```

### 流式 Provider 契约与 OpenAI Responses 适配器（AQ-005，fixture-tested）

`openai-responses` 适配器已通过合成回环 HTTP fixture 验证流式输出、取消和终态对账。2026-12-26，AQ-008 通过 `auqaflow chat` 对 `https://api.deepseek.com/responses` 的 `deepseek-flash` 完成一次经授权的真实文本流式测试，可见回复为 `OK`，持久化结果为完整回复，用量为输入 38、输出 12 tokens。真实 OpenAI API 及更多厂商实机测试待开展。基于 profile 的 `run.stream_start` 与 `run stream` 已接入运行监督（见 AQ-006）；同步 `run start` 使用离线 mock。

端口与所有权（扩展既有 `Provider` 与 `ProviderRegistry`，位于 `crates/core`）：

- 新增对象安全接口 `Provider::stream(&self, request: ModelRequest) -> ProviderStream` 与 `Provider::capabilities(&self) -> ModelCapabilities`。`stream` 立即创建 Tokio 生产任务并同步返回句柄，需在 Tokio 运行时内调用。同步 `Provider::complete` 保持不变（Responses 适配器的同步 `complete` 返回 `UnsupportedCapability("synchronous complete; use stream")`）。
- `ProviderStream::next()` 先产出 `Ok(StreamEvent::TextDelta(String))`，随后**恰好一个**终态项：成功的 `Ok(StreamEvent::Finished(StreamCompletion { finish_reason, usage }))` 或失败的 `Err(ProviderError)`（若生产者任务 panic，则投递一次 `Unavailable` 错误终态）；终态之后 `next()` 永远返回 `None`。`next()` 具备取消安全性：`terminal_delivered` 只在已取得并返回终态结果后才置位，因此外层 `timeout` 或 `select!` 丢弃在途 `next()` 不会丢失终态。`FinishReason` 包含 `Stop`、`MaxTokens`、`Incomplete`、`Cancelled`；`usage` 为 `Option<TokenUsage>`，厂商未给 usage 或 profile 关闭 `usage` 时保持 `None`。
- 生产者拿到的是 `StreamDeltaSender`，只能发送 `StreamDelta`（当前只有 `TextDelta`），经由默认容量 16 的有界 `tokio::sync::mpsc` 通道形成背压；类型上无法发送 `Finished` 或注入第二个终态。终态单独走 `oneshot`，因此满缓冲或慢消费者不会卡住终态投递，且已缓冲的增量先于终态被读取。
- `ProviderStream::cancel(&self)` 非阻塞触发取消，立刻停止连接建立、响应头等待、响应体读取或通道写入等待，并投递一次 `Finished { finish_reason: Cancelled, usage: None }`（不会晚到补发 `Stop`）。直接丢弃 `ProviderStream` 会触发取消并 `abort` 生产任务、关闭套接字。失败请求绝不自动重发或重定向重投。

绑定配置、能力与传输边界：

- 使用 `ProviderRegistry::builtin().build_for_binding(&BoundProfileCredential)`，配对数据来自 `ProfileService::acquire_bound_profile` 或 `resolve_snapshot_credential`（快照过期返回 `ServiceError::Conflict`；除 revision、base_url、model、protocol 外，现同时核对 `timeout_ms` 与解析后的 capabilities）。`ProviderRegistryError` 区分已实现适配器（`Mock`、`OpenAiResponses`）、待实现协议（其余三家返回 `AdapterNotImplemented`）与适配器不支持的能力（`adapter_capabilities` / `require_capabilities` 返回 `UnsupportedCapability`）。区分内在能力与绑定有效能力：`factory.capabilities()` / `registry.adapter_capabilities()` 报告内在适配器能力（`Mock` 与 `OpenAiResponses` 内在均为 `streaming: true, usage: true`，且 `tool_use`、`parallel_tool_calls`、`model_discovery` 为 `false`）；构建出的 provider 的 `provider.capabilities()` 返回该绑定的有效能力（profile 解析能力与内在能力取交集）。Mock profile 默认能力已调整为 `streaming: true, usage: true`。**两个适配器**在 profile 显式覆盖 `streaming: false` 时，`stream` 都在任何 I/O 前本地返回 `UnsupportedCapability("streaming")`；显式覆盖 `usage: false` 时，终态 `usage` 为 `None` 且 `capabilities().usage` 为 `false`。旧同步 mock `complete` 行为不变。
- 请求 URL 为 `<snapshot.base_url()>/responses`（保留配置的路径前缀，如 `/tenant/v1` 变为 `/tenant/v1/responses`）。报文携带 `snapshot.model()`（以 profile 绑定模型为准，忽略 `request.model`）、由 `request.messages` 映射的 `{role, content}` 数组、`stream: true`、`store: false` 及可选的正数 `max_output_tokens`。不发送工具定义或厂商续接状态。
- 构造适配器时即拒绝缺失凭据（`MissingCredential`）、纯空白或含非法 HTTP 头字符的密钥（`InvalidCredential`），密钥仅放入标记为 sensitive 的 `Authorization: Bearer ...` 头。reqwest 客户端由适配器/工厂内部持有：**任何公开构造函数都不接受外部传入的 `reqwest::Client`**，调用方无法替换 TLS、代理或重定向策略。所有路径统一使用 rustls + webpki 根证书，`.no_proxy()` 禁用环境代理变量影响目标地址，`redirect(Policy::none())` 禁止自动跟随重定向；3xx 直接映射为 `InvalidResponse`，绝不跟随（同源未批准路径重定向与跨源回环重定向均已测试）。非 2xx 响应体与非 SSE 响应体不读取，外部 HTTPS 由 profile 校验强制（HTTP 仅限回环）。工厂内部通过 `OnceLock` 共享同一客户端以复用连接池。`OpenAiResponsesProvider` 与 `Credential` 的 `Debug` 均不输出密钥。

SSE 解码、支持的事件与上限（HTTP 与厂商映射都在 `crates/providers`）：

- 字节级增量解码支持跨 TCP 分片的多字节 UTF-8、LF/CRLF、单块多记录、`:` 注释心跳、`event:` 行（忽略，以 JSON `type` 为准）以及多行 `data:` 按 `\n` 拼接。收到 `data: [DONE]` 且此前已有终态事件时立即完成，无需等待对端关闭套接字；无 `[DONE]` 时，完整的空行结尾终态记录后正常 EOF 也可完成。
- 增量文本来自 `response.output_text.delta`（要求字符串 `delta` 以及身份字段 `item_id`、`output_index`、`content_index`）。终态映射：`response.completed` -> 先对齐 `response.output` 再报 `FinishReason::Stop` 与可选 `response.usage`（`input_tokens`/`output_tokens` 可转为 `u32`）；`response.incomplete` 对齐部分输出 `response.output` 后，在 `incomplete_details.reason == "max_output_tokens"` 时为 `MaxTokens`、`cancelled` 时为 `Cancelled`、其余原因为显式非成功的 `Incomplete`；`response.failed` 与顶层 `error` 事件映射为一次终态 `Err(ProviderError)`（仅根据 `code` 映射到 `Authentication`、`PermissionDenied`、`RateLimited`、`InvalidRequest` 或 `Unavailable`，绝不复制远端 `message` 原文）。
- 文本对齐、冻结与平铺顺序契约（不一致时显式失败，绝不静默丢弃或改写已流出的文本）：以 `(output_index, content_index, item_id)` 唯一标识一个文本 part，增量累加并立即发出。`response.output_text.done`（每个 part 至多一次）与 `response.content_part.done` 中的 `output_text` 部件（每个 part 至多一次）都必须等于该 part 已流式文本，并各自**冻结**该 part：正常顺序先 `output_text.done` 再 `content_part.done` 可以通过，但任一 done 之后再来的 `delta` 一律报错。`response.output_item.done`（每个 `output_index` 及每个非空 item `id` 至多一次）冻结整个输出项——此后该项任何 `content_index` 的 `delta`、以及晚于 `output_item.done` 的 part `done` 事件都会失败。终态事件之后的任何 delta/done/输出项变更事件同样失败。为保证 append-only `TextDelta` 可忠实表达，携带增量的不同 part 身份必须按严格递增的 `(output_index, content_index)` 顺序首次出现（例如 idx 0 发 `A`、idx 1 发 `X`、再回 idx 0 发 `B` 的交错序列会被拒绝）。有界的按 `output_index` 索引的输出项生命周期表 `items` 在 `output_item.added`、`output_item.done` 与所有文本 part 事件间记录 `{ item_id, kind (message|reasoning), done }`：同一 `item_id` 不允许在另一个 `output_index` 复用，同一 `output_index` 的 `kind` 与非空 `item_id` 一旦记录就不允许被后续事件改变（例如索引 0 已流出 `msg_a` 的文本，随后收到 `rs_other` 的 `output_item.done` 会立即报错）。终态 `response.output`（completed/incomplete 必填数组）按数组位置对账（`output_index` = 数组下标，`content_index` = `content` 下标）：终态各项的 `kind` 与已记录的非空 `id` 必须与该下标处的 `items` 记录一致（中间事件未带 `id` 的 `reasoning` 可在终态提供 `id`），终态 `id` 之间不能重复也不能借用其它下标已追踪的 `id`，并且 `items` 中出现的**每一个**下标——包括没有任何文本 part 的空消息、或只在 `added`/`output_item.done` 里出现过的项——都必须在 `response.output` 中存在（已 `done` 的空项不能在终态凭空消失）。每个 `output_text` 必须等于对应 part 的已流式文本（逐项对账匹配 part 数），非空终态文本必须有对应的已流式增量。这组不变量保证终态按 output/content 顺序拼接出的文本与已发出的增量拼接结果严格相等。违反任一规则都会在发出 `Finished` 之前以 `InvalidResponse` 失败，此前已发出的增量视为临时部分输出。期望真实的终态报文结构（消息项含 `id`、`type: "message"` 与 `output_text` 部件 `content` 数组）。
- 推理文本部件生命周期（`reasoning_text`，DeepSeek Responses 思考模式的实际输出形态）：`reasoning` 项的 `content` 可包含 `{"type": "reasoning_text", "text": ...}` 部件，同时携带 `summary`（`summary` 数组和 `encrypted_content` 等厂商字段均忽略）。`response.content_part.added`/`done` 接受 `reasoning_text` 与 `output_text` 部件类型，并分别要求条目类型为 `reasoning` 与 `message`；两者都校验 `item_id`/`output_index`/`content_index` 并同时登记部件与条目类型。`response.reasoning_text.delta` 只累加到该推理部件的内部缓冲（绝不发出可见 `TextDelta`，也不影响可见文本平铺顺序检查）；`response.reasoning_text.done`（每部件至多一次）与 `reasoning_text` 的 `content_part.done` 分别核对文本与增量一致并冻结该部件。`output_item.done` 之后、终态之后、重复 done 及冻结后的增量均返回 `InvalidResponse`。终态 `reasoning.content`（缺失或为 `null` 表示无部件，否则为不超过 64 个 `reasoning_text` 部件的数组）按数组位置与已追踪推理部件做文本一致与覆盖率对账。推理文本使用独立的 `MAX_STREAM_OUTPUT_BYTES`（4 MiB）累计预算，与可见文本预算互不占用，同时共用部件数、ID 长度和 part 元数据内存上限。由此 DeepSeek 开启默认思考时可在只输出正文文本的前提下正常完成（包括预算全被推理消耗而没有正文的 `response.incomplete`/`MaxTokens`）。适配器不会自行添加厂商专用 `reasoning` 请求参数，多轮输入仍只发送持久化的用户/助手正文对。
- refusal、工具/音频事件族与输出项显式分类：在 `response.output_item.added`、`response.output_item.done` 与终态 `response.output` 中通过 `item_kind` 对输出项 `type` 显式分类，仅接受 `message` 与 `reasoning`（`reasoning` 不产生可见文本增量，支持上述 `reasoning_text` 内容生命周期，其 `id` 若存在也会校验长度）。已知工具流式事件族在**到达时立即**返回 `UnsupportedCapability("tool calls")`（`is_tool_stream_event`），不依赖终态 `output` 是否包含该项、也不依赖之后是否还有终态记录。覆盖的事件族包括：`response.mcp_*`（MCP 调用/工具列表/审批及 `mcp_call_arguments.*`），以及 `response.` 下的 `web_search_call.`、`file_search_call.`、`code_interpreter_call.`、`code_interpreter_call_code.`、`image_generation_call.`、`function_call_arguments.`、`custom_tool_call_input.`、`shell_call_command.`、`shell_call_output_content.`、`local_shell_call.`、`computer_call.`、`apply_patch_call.`、`tool_search_call.`、`tool_search.`。音频流事件（`response.audio.delta`/`done`、`response.audio.transcript.delta`/`done`）同样立即返回 `UnsupportedCapability("audio output")` 而不是被丢弃成空 `Stop`。已知工具/MCP 输出项类型（`*_call`、`mcp_*`（含 `mcp_list_tools`）、`function_call_output` 等）在 `item_kind` 中返回 `UnsupportedCapability("tool calls")`；其余任何非 `message` 非 `reasoning` 的输出项类型返回 `UnsupportedCapability("unsupported output item")`。refusal 内容不并入文本增量：`response.refusal.delta`/`done` 与 refusal 部件校验字符串 `delta`/`refusal`（缺失或类型错误报 `InvalidResponse`）并返回 `UnsupportedCapability("refusal output")`。`content_part.added` 与 `content_part.done` 接受 `output_text` 与 `reasoning_text` 部件类型（分别对应 `message` 与 `reasoning` 条目，且 `added` 与 `done` 均校验部件身份）：refusal 部件返回 `UnsupportedCapability("refusal output")`，其余类型返回 `UnsupportedCapability("unsupported message content part")`，缺失 `type` 报 `InvalidResponse`（消息终态 `content` 只接受 `output_text`/`refusal`，推理终态 `content` 只接受 `reasoning_text`）。真正的空响应（`response.output: []` 且此前无追踪项，或无增量但出现在终态中的空 `output_text` 部件）仍是合法的空文本 `Stop`。
- 终态 `Finished` 为何等到 EOF 或 `[DONE]` 再投递：在收齐确认阶段保留单个已记录厂商终态，可在此前的增量之后、终态结果发出之前拦截重复 `completed`/`failed`/`error`、冲突终态以及终态后的输出事件（判为 `InvalidResponse`），整个过程仍受绝对超时约束。终态若为 `Err` 或完成原因为 `Cancelled`/`Incomplete`，此前收到的文本增量都是未完成的部分输出。空 HTTP 体因缺少终态而报错。
- 可忽略良性事件与必须显式失败的事件：生命周期事件（`created`/`in_progress`/`queued`）、`response.reasoning_summary_*` 摘要事件、`output_text.annotation.added`，以及不属于上述工具/音频拒绝族的带字符串 `type` 未知良性 JSON 事件类型均忽略；`output_text` 与 `reasoning_text` 的 `content_part.added` 按上述规则校验并登记。必须失败的情况（均返回 `InvalidResponse(&'static str)` 静态说明）：坏 JSON、非对象 JSON、缺失或非字符串 `type`、畸形 `output_text.delta`/`done` 或 `reasoning_text.delta`/`done` 或缺失身份字段、`output_text`/`reasoning_text` 部件缺失/非字符串 `text`、非法 UTF-8 `data`、EOF 时残留未换行行或未以空行结束的 `data` 记录、EOF 或 `[DONE]` 缺少终态、重复/冲突终态、同一 part 重复 `done` 或同一 item 重复 `output_item.done`、part/item 冻结后追加 delta、可见 part 交错或乱序、正文或推理文本不一致/终态遗漏 part、矛盾的 `response.status` 或缺失/畸形的 `response`/`output`/`content` 结构。200 响应的 Content-Type 媒体类型（忽略大小写与参数）必须是 `text/event-stream`。
- 状态码映射（不读响应体）：401 -> `Authentication`，403 -> `PermissionDenied`，429 -> `RateLimited`，其余 4xx -> `InvalidRequest`（仅含状态码数字），5xx -> `Unavailable`，3xx -> `InvalidResponse`。连接/读取传输失败 -> `Unavailable`（`is_timeout()` 时为 `Timeout`）；超过 profile 绝对期限 -> `Timeout`。全部错误文案为静态模板或状态码，反射了密钥的 HTTP 错误体、`error.message` 与坏 JSON 均不会进入 `Display`/`Debug`（金丝雀测试验证零匹配）。
- 明确上限：profile `timeout_ms` 是覆盖建连、响应头、响应流与背压等待的统一绝对超时（范围 1..=600,000 ms）；单条 SSE 记录上限 `MAX_SSE_RECORD_BYTES` = 256 KiB（262,144 字节，含尚未换行的残余字节）；累计输出文本上限 `MAX_STREAM_OUTPUT_BYTES` = 4 MiB（4,194,304 字节，同时作为单个 refusal 字符串字段上限、独立的 `reasoning_text` 累计缓冲预算上限以及两类文本各自 part 累计缓冲之和的上限）；编码后请求 JSON 上限 `MAX_REQUEST_BODY_BYTES` = 4 MiB；SSE 记录块/事件数上限 `MAX_STREAM_EVENTS` = 65,536（以空行结束的分隔块计，含纯注释块与被忽略事件，防止良性洪泛空转）；增量通道容量 = 16；profile `base_url` <= 2,048 字节。对账元数据预算在向 `parts` 插入前强制校验：非空 `item_id`/消息项 `id` 单条不超过 `MAX_ITEM_ID_BYTES` = 256 字节（delta、done、item 与终态记录全覆盖），`MAX_CONTENT_PARTS_PER_ITEM` = 64（`content_index` < 64 且单输出项追踪 part 数上限），`MAX_TRACKED_PARTS` = 1,024 个总 part 条目，`MAX_OUTPUT_ITEMS` = 256 条 `items` 生命周期表记录（同时约束 `parts`/`output_part_counts` 中不同输出项下标数与终态 `output` 项数），以及 `parts` 键中累计 `item_id` 字节不超过 `MAX_PART_METADATA_BYTES` = 128 KiB（131,072 字节）。`items` 最多保留 256 个已校验短 ID（<= 64 KiB），终态对账用计数匹配，不分配克隆 `PartKey` 的哈希集合。HTTP 流在中途断连且没有完整终态记录时一律失败，不报 `Stop`。

离线复现命令（PowerShell，仓库根目录执行；所有请求只访问本机回环，密钥全为合成值）：

```powershell
cargo test -p auqaflow-providers --locked --offline
cargo test -p auqaflow-providers --locked --offline --test streaming_contract --test openai_responses_http
cargo test -p auqaflow-application --locked --offline --test streaming_profile
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo test --workspace --locked --offline
cargo build --workspace --locked --release
cargo run --locked --offline -p auqaflow-protocol --bin export-protocol-types -- --check
```

### 基于模型配置的后台监督式流式运行（协议 1.3 / AQ-006，fixture-tested）

基于配置档案的流式运行在 daemon 持久运行监督器内执行，显式绑定所选 profile 及其凭据。daemon 绝不自动读取环境变量中的账号密钥、绝不静默切换 provider，重启或模糊落盘失败后也绝不自动重发模型请求。本任务只使用单条标准用户消息（`Message::user(prompt)`），多轮历史与交互对话循环属于下一个 M2 任务；既有同步 `run start` mock 路径保持不变。

- 协商契约：`initialize` 携带 `{major: 1, minor: 3}` 时返回 `run_stream` 能力（1.0/1.1/1.2 连接不会收到；1.3 若请求 `capabilities` 中未列 `run_stream` 也拿不到两个新方法）。`DaemonClient` 在本地先检查 `store_identity_verified()` 与已协商的 `run_stream` 能力，daemon 端核对 `expected_store_identity` 等于实际 store identity，不一致返回 `-32007`。
  - `run.stream_start` 参数（`deny_unknown_fields`）：`session_id`、`request_key`（1..=128 B）、`prompt`（非空且 <=16 KiB）、`profile_id`、`expected_base_url`（规范化）、`expected_profile_revision`、`expected_store_identity` 以及可选 `max_output_tokens`（>0）。返回 `RunStreamStartResult { run, created, expected_profile_revision }`；返回的 `expected_profile_revision` 是写入幂等负载的 revision（重放时同样返回），便于保存后发起精确重试。
  - `run.output` 参数：`run_id`、`after_byte`（默认 0，必须落在 UTF-8 字符边界上，否则 `-32602`；`after_byte > total_bytes` 返回 `-32006`）、`max_bytes`（1..=32768，默认 32768）。返回 `RunOutputResult`：`text`、`byte_offset`、`next_byte`（始终为字符边界）、`total_bytes`、`has_more`、`state`、`message_status`（`in_progress`/`complete`/`partial`）、`finish_reason`、`stop_reason`、`usage`（无则 `null`）、`selection` 以及同一读事务内的快照游标 `last_event_seq`。
  - `RunInfo` 新增可选字段（`selection`、`finish_reason`、`usage`、`output_bytes`、`message_status`——流式运行取 `in_progress`/`complete`/`partial`）和 `EventInfo.byte_offset` 在 `None` 时不序列化，因此旧 mock 运行/事件的线上 JSON 与 1.2 完全一致。
- 绑定、幂等与不可变选择：准入在 `RunService` 生命周期门的受监督任务中执行。幂等比较使用长度定界的规范负载 `(profile_id, expected_base_url, expected_profile_revision, max_output_tokens, prompt)` 加 `UNIQUE(session_id, request_key)`。重复请求在查 profile/vault **之前**先返回已有运行（`created: false`），因此相同重试在 profile 编辑、删除、断连或 daemon 重启后仍返回同一 run，且绝不会再次启动流。改动负载返回 `-32005`（`CONFLICT`）。新 `request_key` 下，`expected_base_url`/`expected_profile_revision` 过期返回 `-32005`（`CONFLICT`）；`streaming` 能力关闭、协议适配器未实现、凭据缺失或非法都在任何网络请求之前以 `-32602` 拒绝。只有持久化创建者启动 runner（并发竞争只产生一个 run、至多一次模型请求）。绑定的模型与端点（`snapshot.model()`、规范化 `snapshot.base_url()`，Responses 拼接为 `<base>/responses`）作为脱敏 `selection` 元数据持久化，之后编辑 profile 不会改变已受理运行的选择。
- 存储与批处理（迁移 V4）：`runs` 与 `events` 上增量加列，新建 `run_streams`（`message_id`、`message_status`、`total_bytes`、`finish_reason`）与 `run_stream_segments`（`PK(run_id, byte_offset)` 连续 UTF-8 字节偏移）。每个提交的批次在同一 `IMMEDIATE` 事务内追加段与 `run.progress` 事件（`message_content` 为该段文本、`byte_offset` 为起始偏移、`seq` 单调递增），达到 8 KiB 文本（按字符边界切分）或每 50 ms 即刷新，有界且能在服务端发终态前及时观察到增量。SQL 边界对 `append_stream_batch` 与终态 `tail_text` 同样强制 `MAX_STREAM_SEGMENT_BYTES = 8 KiB` 上限（超限以 `InvalidStreamSegment` 原子拒绝）；输出超限分支与终态前的残余缓冲都按同一有界批次排空后再终结，保证每条已提交事件都能放进 `limit=1` 的回放帧（已在命名管道上用单条 >4 MiB 且含转义多字节字符的 delta 验证）。重复或结果模糊的批量写入按 `(run_id, byte_offset)` 幂等，并在重发前先读回已提交字节核对；重试有界（30 s 预算、50–500 ms 退避）。绝不落盘 API 密钥、vault 引用、`Authorization` 头或厂商 HTTP/SSE 原文。
- 部分输出与内联快照上限：终态事务一次性原子提交有界尾部文本（若有）、usage、`finish_reason` 与状态 CAS，取消与完成并发竞争只有一个赢家、至多一个终态事件。只有以 `succeeded` 结束且 `finish_reason = "stop"` 时 `message_status` 才为 `complete`，其余终态一律为 `partial`。完整文本保存在只追加段表中（任意终态后均可通过 `run.output` 或事件回放读取）。`runs.result_text` 只在完整结果且 <= 32 KiB 时写入；部分结果的 `result_text` 保持 `null`（<=32 KiB 时 `messages` 助手行仍保存部分文本，更大则省略内联行）。事件分页按最坏 6 倍 JSON 转义估算预算，转义密集的多字节 UTF-8 也不会撑破 1 MiB 帧上限——已在真实命名管道上对 >1.4 MiB 文本验证 1.3 客户端与旧 1.2 客户端的 `session.get`/`run.get`/`run.subscribe` 均可正常读取。未提供或 `usage: false` 时 usage 保持 `NULL`/`None`，不伪造 0。
- 生命周期、错误与恢复映射：profile `timeout_ms` 为适配器绝对期限（超时 `stop_reason` 为 `provider_timeout`）。`cancel_run` 先在生命周期门内原子检查 `shutting_down` 并登记 `in_flight_cancels`（关闸后到达的取消直接返回 `ShuttingDown`，不发信号、不建任务、不写存储），随后立即在每个 run 的 `dispatch_lock` 下向活跃 runner 发出取消信号（不等待外部 SQLite 写锁，立刻通过 `ProviderStream::cancel()` 中断建连/响应头/响应体读取），再由生命周期自有任务持久化 `cancelled` 并对模糊存储错误做读回对账——调用方 future 被丢弃或中止也不会丢失 producer 信号或持久写入。runner 在 `begin_run` 返回后与取消信号在同一个 `dispatch_lock` 上线性化：先于派发获得锁的取消会被观察到且不调用 `provider.stream`；先获得锁的派发会被随后的取消分支立即取消。每个 worker 由持有活跃守卫的外层任务 await 其 `JoinHandle`：若 `Provider::stream` 入口或 worker 内部发生 panic，外层通过终态 CAS 持久化一次脱敏的 `failed`（静态 `stop_reason: "provider_worker_failed"`、`message_status: "partial"`，绝不携带 panic 原文），若终态持久化无法完成则标记 `degraded`。生产者任务 panic 由 `ProviderStream` 转为 `provider_unavailable` 终态。活跃准入、在途客户端取消和活跃运行都阻止 daemon 空闲退出。daemon 关停在同一把生命周期门上关闭准入，先排空全部在途启动与已登记的客户端取消任务（含 vault 解析、阻塞池中的适配器 `build` 与存储准入；在凭据解析后、构建后及持锁注册时都复查 `shutting_down`），再排空活跃 worker 并执行最终恢复后，才停止单写线程并释放 `store.lock`。不存在放弃所有权式超时：`shutdown_grace` 间隔（默认 30 s）只重发取消信号而持续等待，慢排空或排空失败绝不会在工作仍可能执行时把存储交给竞争的 supervisor。终态映射：
  - `stop` -> `succeeded`，`finish_reason: "stop"`，`message_status: "complete"`，`stop_reason: "completed"`。
  - `max_tokens` -> 运行执行状态 `succeeded`，`finish_reason: "max_tokens"`，`message_status: "partial"`，`result_text: null`，`stop_reason: "max_tokens"`，文本与 usage 保留（达到 token 上限表示助手消息未完整，`RunInfo.message_status`、`run.output` 与 CLI 均明确标为 `partial`）。
  - `incomplete` -> `failed`，`finish_reason: "incomplete"`，`message_status: "partial"`，`stop_reason: "provider_incomplete"`。
  - 客户端/关停/provider 取消 -> `cancelled`，`finish_reason: "cancelled"`，`message_status: "partial"`，`stop_reason` 为 `cancelled_by_client`/`daemon_shutdown`/`cancelled_by_signal`/`provider_cancelled`。
  - 输出字节上限（默认 4 MiB `max_output_bytes`）-> 显式停止为 `failed`，`finish_reason: "output_limit"`，`stop_reason: "run_output_limit"`，`message_status: "partial"`，保留截至上限的部分前缀。
  - provider/传输错误 -> `failed`，`finish_reason: null`，`message_status: "partial"`，静态脱敏 `stop_reason`：`provider_timeout`、`provider_authentication_failed`、`provider_permission_denied`、`provider_rate_limited`（限流）、`provider_unavailable`（传输）、`provider_invalid_request`、`provider_invalid_response`、`provider_unsupported_capability`。此前已落盘的部分文本仍可通过 `run.output`、事件及（<=32 KiB 时）`messages` 读取。
  - 重启恢复 -> 启动时非终态运行转为 `interrupted`（`finish_reason: "interrupted"`、`stop_reason: "interrupted_by_daemon_restart"`，保留部分文本，通过状态 CAS 恰好发出一次 `run.interrupted`；不重发模型请求，重放已受理 `request_key` 返回同一个 `interrupted` run）。
- 重连与去重：`run.subscribe` 游标长轮询（`after_seq`、`limit` 1..=100、`max_wait_ms` <=10000）在独立于控制连接的专用顺序连接上执行。外部丢弃在途 RPC future（如 Ctrl-C 的 `select!` 分支）会通过 Drop 守卫把该 `RpcConnection` 标记为不可用，后续必须重连而不能复用旧套接字。从事件重建文本：按 `seq` 排序并按 `seq` 去重（重叠拉取不会重复字节），对 `byte_offset` 非空的事件追加 `message_content`（无尾部文本的终态事件 `byte_offset` 等于总字节数）；也可先读 `run.output` 分页（同一只读事务快照 `last_event_seq`）再从 `after_seq = last_event_seq` 订阅。CLI `run stream`/`watch` 已按 `seq` 自动去重。
- CLI 命令（PowerShell；合成回环 mock 路径，无需外部网络或密钥）：
  - 先构建：`cargo build --workspace --locked`（生成 `target/debug/auqaflow.exe` 与 `auqaflowd.exe`）。
  - `run stream` 强制要求 `--profile-id`。默认在控制连接上实时查当前 profile 的 `base_url`/`revision`；若同时显式传入 `--expected-base-url` 与 `--expected-revision`，则跳过 `profile_list` 直接调用 `run.stream_start`，因此 profile 编辑、删除或 daemon 重启后仍可精确重放，而缺档案/过期前置条件的新请求仍在后端失败。stderr 始终打印响应中已绑定的 `selection` model/endpoint 与原始 `expected_profile_revision`。订阅在独立连接上进行。Ctrl-C 或 Ctrl-Break（或另一进程执行 `auqaflow run cancel`）在控制连接发送取消、重连新的订阅连接并从上次已处理游标继续读取到终态，不复用被取消的旧连接也不重复文本。退出码：`succeeded` 且 `message_status=complete` 为 `0`，部分结果（含 `max_tokens`）及其余非成功终态（`failed`/`cancelled`/`interrupted`）为 `6`，RPC 拒绝为 `3`，store identity 不匹配为 `5`。
  - 可直接运行的 PowerShell 示例（使用合成 `mock` profile，经真实监督器/SQLite/事件链路流出 `mock: <prompt>`）：

    ```powershell
    cargo build --workspace --locked
    $bin = ".\target\debug\auqaflow.exe"
    $data = Join-Path $env:TEMP "auqaflow-aq006-demo"
    $common = @("--data-dir", $data, "--idle-grace-ms", "60000")
    $wsId = (& $bin workspace open --path (Get-Location).Path @common | ConvertFrom-Json).workspace_id
    $ses = (& $bin session create --workspace-id $wsId --title "stream-demo" @common | ConvertFrom-Json).session_id
    $profFile = Join-Path $env:TEMP "aq006-mock-profile.json"
    '{"format":"auqaflow.profile/1","id":"local-mock-stream","protocol":"mock","base_url":"http://127.0.0.1:19080","model":"mock-stream-model","timeout_ms":30000,"capabilities":{"streaming":true,"usage":true}}' | Set-Content -Path $profFile -Encoding UTF8
    & $bin profile import --file $profFile @common
    # 启动并持续显示增量直到终态（加 --no-wait 则只打印启动 JSON 立即返回）：
    & $bin run stream --session-id $ses --request-key "req-local-1" --prompt "hello streaming" --profile-id "local-mock-stream" @common
    # 用原始前置条件做精确幂等重试（profile 编辑/删除/重启后同样有效）：
    $p = & $bin profile list --id "local-mock-stream" @common | ConvertFrom-Json
    $rev = $p.profiles[0].revision
    $base = $p.profiles[0].base_url
    & $bin run stream --session-id $ses --request-key "req-local-1" --prompt "hello streaming" --profile-id "local-mock-stream" --expected-base-url $base --expected-revision $rev --no-wait --json @common
    # 另一终端从已知事件游标恢复（按 seq 去重）：
    & $bin run watch --run-id "<run_id>" --after-seq 0 @common
    # 拉取有界文本分页 / 从另一客户端取消：
    & $bin run output --run-id "<run_id>" --after-byte 0 --max-bytes 1024 @common
    & $bin run cancel --run-id "<run_id>" @common
    # NDJSON 行输出（started / delta / terminal）供程序消费：
    & $bin run stream --session-id $ses --request-key "req-local-2" --prompt "second turn" --profile-id "local-mock-stream" --json @common
    ```

  - 对 `openai-responses` 流式运行，把 profile 的 `base_url` 指向本机回环 HTTP SSE fixture（profile 校验仅允许回环 HTTP），用 `credential set`（掩码、管道或 `--from-env` 变量名）写入合成密钥后执行相同 `run stream` 命令——daemon 会核对 `expected_base_url` 与 `expected_profile_revision`，并仅把凭据作为敏感 `Authorization` 头发往批准端点。覆盖完整矩阵的离线自动化测试命令：`cargo test --locked -p auqaflow-application --test profile_stream_runs`、`cargo test --locked -p auqaflow-daemon --test streaming_rpc_e2e`、`cargo test --locked -p auqaflow-cli --test stream_cli_e2e`。

### 多轮会话与 CLI `chat`（协议 1.4 / AQ-007，fixture-tested）

`auqaflow chat` 通过 daemon 监督器在持久会话中按显式选择的 profile 继续多轮对话，协商使用协议 `1.4` 的 `chat` 能力。daemon 从持久分段组装有界上下文并与新 prompt 一起发往所选 profile 绑定的模型与已批准端点；绝不发送工作区文件、绝不回退到其他 provider、绝不读取环境变量中的账号密钥。AQ-006 的 `run.stream_start`（1.3 单轮）和 1.0–1.2 方法保持不变。

- 方法（均需已协商 1.4 + `chat` 能力并核验 `expected_store_identity`；版本或能力不符返回 `METHOD_NOT_FOUND`）：
  - `chat.context_preview`：只读预览确定性上下文，返回 `context`、`model`、`protocol`、`base_url`、`profile_id`、`profile_revision`、`destination_changed`、`requires_consent` 和去重后的 `prior_destinations`（<=16），不读 vault 密钥、不落库、不发模型请求。
  - `chat.turn_start`：参数为预览字段加 `request_key`、可选 `max_output_tokens`、可选 `expected_context_hash` / `expected_history_watermark` 和 `history_consent { confirm_share, context_hash, history_watermark, session_id, target_profile_id, target_profile_revision, target_protocol, target_base_url, target_model, store_identity }`；返回 `{ run, created, context, expected_profile_revision }`，重放时 `context` 是**当初持久化的原始上下文**，不会按当前历史重算。
  - `chat.turn_lookup`：只读参数 `session_id`、`request_key`、`expected_store_identity`，从已核验持久负载和 `turn_contexts` 行返回已准入轮 `{ turn: { run, context, profile_id, expected_base_url, expected_profile_revision, max_output_tokens, max_context_bytes, max_context_turns, max_estimated_tokens } | null }`，不读 vault、不派发请求。
  - `chat.history`：参数 `session_id`、`expected_store_identity`、可选 `offset`（从最新往旧偏移）与 `limit`（1..=10，默认 10）；返回页内按时间升序排列的 `turns`（含 `state`、`message_status`、`finish_reason`、`stop_reason`、`usage`、`selection`、`output_bytes`、`last_event_seq`、`prompt_preview`（<=256 B）和可选 `context`），全文经 `run.output` 有界分页读取。
  - typed Rust client：`DaemonClient::chat_context_preview`、`chat_turn_start`、`chat_turn_lookup`、`chat_history`（握手请求 1.4 并在本地核验 store identity 与 `chat` 能力）。JSON Schema 与 TypeScript 由 Rust 类型生成。
- 上下文策略（`policy_version = "chat-context-v1"`）：
  - 顺序按持久插入序号 `runs.rowid`（不依赖 `created_at_ms` 时间戳并列）。只有带 `selection` 和 `run_streams` 行、且终态为 `state=succeeded`、`message_status=complete`、`finish_reason="stop"` 的 profile-backed 运行才作为完整轮入选。partial、failed、cancelled、interrupted、in-progress 与 `max_tokens` 轮保留原文、状态和 usage 供查看回放，但默认不进入模型上下文（原因分别为 `partial`、`failed`、`cancelled`、`interrupted`、`in_progress`、`max_tokens` 等）；无流式元数据的旧 `run.start` mock 或迁移前旧行归为 `legacy_mock` 排除（本地 mock 旧输出不会静默进入远程上下文）。绑定 profile 的完整 `mock` 协议运行可入选，但跨目的地分享仍受下方授权约束。
  - 每个入选对由原始 user prompt 和从 `run_stream_segments` 拼接出的**完整** assistant 文本组成（超过 32 KiB 内联上限同样完整读取，不用 `result_text`），多对按时间先后排列后末尾追加当前 user prompt **恰好一次**；绝不截断或摘要替换消息文本。
  - 预算默认值与硬上限：`max_context_bytes` 默认 131,072（允许 1,024..=524,288，硬上限 512 KiB）；`max_context_turns` 默认 32（1..=128）；`max_estimated_tokens` 默认 32,768（256..=131,072），估算公式为每条消息 `ceil(utf8字节数 / 4)`（明确的启发式估计，非 tokenizer）。当前 prompt 先占预算，单独超过预算或违反普通 prompt 规则即以 `-32602` 拒绝，在任何模型工作前失败。候选窗口只取最近 `clamp(4 * max_turns, 64, 512)` 条 run 的元数据/字节数，仅对入选对读取文本（总文本 <= `max_bytes`）。
  - 选择保留完整合格对的时间顺序连续后缀：从最新往最老遍历，一旦某个合格对放不下剩余字节/轮数/token 估计（标记 `budget_bytes`/`budget_turns`/`budget_tokens`），所有更老的合格对也一并排除；不完整/取消/legacy 对不打断该连续后缀且保留各自略过原因标签，最终入选对按时间升序输出。持久 `context` 含 `included_run_ids`、按序 `included_message_ids`（每对 user/assistant）、`history_watermark`（SHA-256，覆盖会话 run 总数/最大 rowid/活跃数与扫描窗口内 run 状态字节序号指纹）、`context_hash`（SHA-256，覆盖精确模型输入消息序列）、字节/token 统计、`session_total_runs`（新轮落库前的会话 run 数）、`scanned_runs`、`omitted_total`（`session_total_runs - 入选轮数`）、按原因计数的 `omitted_by_reason`（窗口外更老未扫描 run 计入 `scan_window`）及 `omitted_sample`（<=32 条）。`omitted_by_reason` 计数之和等于 `omitted_total`，`入选轮数 + omitted_total == session_total_runs`。
- 授权与前置条件（后端强制执行，对直接 RPC 调用同样生效，且在解析 vault 凭据和构建 provider **之前**）：
  - 所有入选对的 `(profile_id, protocol, model, base_url)` 与新目标完全一致时无需目的地切换授权（仅改 timeout 等 revision 变化时仍要求 `expected_profile_revision` 匹配当前 profile；同 profile/model/endpoint 下把协议从 `mock` 切到 `openai-responses` 也需要授权）。
  - 任一入选对的 `(profile_id, protocol, model, base_url)` 与新目标不同则 `requires_consent = true`，必须携带绑定精确目标 profile ID 与 revision、`target_protocol`、规范化 `target_base_url`、`target_model`、已核验 `store_identity`、`session_id`、`history_watermark` 和 `context_hash`（且 `confirm_share: true`）的 `history_consent`；即便 endpoint、model 和文本相同，B 的授权也不能用于 C。缺失或不符返回 `-32008`（`HISTORY_CONSENT_REQUIRED`），`data` 中带回全部上述目标字段和 `prior_destinations`，且**不读 vault、不构建 provider、不发任何模型请求**。过期或不符的 `history_consent`（即使非强制时提供）以及不匹配的 `expected_context_hash`/`expected_history_watermark` 返回 `-32005` 冲突（fail closed）。
  - 提交结果歧义（例如实际已提交后返回 `Busy`）按 `request_key` 对账；若已提交行属于本次候选 `run_id`，直接使用同一原子事务提交的不可变 context，不在 worker 注册前做无保护的 context 读取。若提交结果始终无法确认，则在生命周期门内原子关闭准入并进入 degraded 受控恢复：同时唤醒 active watch 订阅者与专用 `lifecycle_recovery_watch`（daemon `run_until` 同时 select 两者），发送取消并排空已准入活动，在持有 writer 与 store 锁的前提下用 `recover_interrupted` 对账持久非终态记录，并在 `dispatch_lock` 下阻断晚派发，不依赖打开连接上的空闲超时或模型重发。
  - 幂等负载只比较调用方意图（`profile_id`、规范化端点、期望 revision、`max_output_tokens`、prompt、解析后的预算），不含授权令牌或上下文 hash。相同重试在计算历史或查 profile/vault **之前**直接返回原 run 和当初持久化的 `context`——即使之后已有新轮、profile 被编辑/删除或 daemon 重启过；同 key 不同负载返回冲突。只有持久化创建者派发一次模型请求。
- 会话串行准入与并发旧单轮策略：
  - 会话准入在固定 64 条按 `session_id` 哈希分条的 async 互斥锁上串行，由计入 `in_flight_starts` 的生命周期自有任务持有（只覆盖准入，流式执行前释放）。发起方客户端断连不会提前释放锁或遗弃已受理 run；独立会话可并发推进；出错或 daemon 重启一致释放锁（启动时 `recover_interrupted` 把非终态已准入轮恰好一次恢复为 `interrupted`、保留部分输出且不重发请求）。
  - SQL `start_turn_run` 在**同一个 `IMMEDIATE` 事务**内依次做：幂等键优先匹配（同负载直接返回已有 run 与原始 context）、拒绝会话内存在非终态 run（`concurrent turn active in session` -> `-32005`）、重算并比对 `history_watermark`（变化 -> `-32005` 整体回滚）、原子插入 run、user/assistant 消息行、`run_streams`、`run.queued` 事件与不可变 `turn_contexts` 行后提交。
  - 既有 1.3 `run.stream_start` 与 1.1 `run.start` 准入规则不变：会话里已活跃的旧单轮 run 会让 `chat.turn_start` 返回并发冲突；上下文读取期间新插入/变化的旧 run 由 watermark/活跃检查拦截。在 chat 轮已持久准入之后新发起的旧单轮可按原语义并发执行，但改不了该 chat 轮已经固定的 `ModelRequest.messages` 和上下文元数据；它们的后续或部分输出只按上述资格规则供更后轮次参考。
  - 多轮轮次直接复用 AQ-006 的 `spawn_stream_worker` 监督执行、取消门禁与 `dispatch_lock`、分段落盘、partial/MaxTokens 映射、worker panic 对账与关停排空/存储锁保持语义。
- 迁移 V5：仅新增 `turn_contexts` 表（外键关联 `runs` 并 `ON DELETE CASCADE`），不修改 V1–V4 表结构和已有数据。

#### `chat` CLI 用法与 Windows 命令

参数：`--session-id <id>` 或 `--workspace-id <id>`（二选一；后者在该工作区新建会话并首先打印 `session_id`）、必填 `--profile-id`、可选 `--prompt`（单次模式）、`--request-key`（需配合 `--prompt`）、`--max-output-tokens`、三个预算参数、成对出现的 `--expected-base-url` / `--expected-revision`（原始选择前置条件）、`--yes-history`、`--no-restore`、`--json` 及通用连接参数。

- 启动先打印会话 ID，再用 `chat.history` 有界分页恢复最近一页历史（最多 10 轮），明确标出 `complete`、`partial: max_tokens`、`partial: cancelled` 等状态，并经 `run.output` 有界分页显示文本（每轮显示上限 32 KiB，超出提示用 `run output` 读全文）。`--no-restore` 跳过显示。
- 交互输入由独立 OS 线程读入有界通道。支持命令 `/exit`（或 `/quit`，退出码 0）、`/profile <id>`（切换后续轮使用的 profile 并重新读取 revision）、`/help`。空闲提示符处 EOF 或 Ctrl-C/Ctrl-Break 干净退出（0），不会因等待 stdin 线程而挂起。轮次进行中 Ctrl-C/Ctrl-Break 只取消当前轮（控制连接发取消，重连新订阅连接从游标继续，不重复字节），随后回到下一轮输入；交互模式遇部分/取消轮仍继续，干净退出码为 `0`。`--prompt` 单次模式仅完整 `succeeded` 返回 `0`，其余部分/终态返回 `6`（RPC 拒绝 `3`、store 不符 `5`）。
- 新轮先预览并在 stderr（`--json` 时为 `context` NDJSON 行）显示目标 model/endpoint 与有界入选/略过上下文，再带 `expected_context_hash` 与 `expected_history_watermark` 提交。跨目的地分享时交互提示会写明目标 profile ID、model 和 endpoint，并询问 `y`/`yes`（除非显式传了 `--yes-history`）；拒绝则不发送、不建 run（输出 `consent_declined` 行）。
- 精确重放采用查找优先：在查询当前 profile 或重算 preview 之前，CLI 先按 `(session_id, request_key)` 调用 `chat.turn_lookup`。命中时直接携带原始 `expected_base_url`/`expected_profile_revision` 调用 `chat.turn_start`，不查当前 profile、不重算历史、不弹授权提示，展示**原始准入 context**，并由后端核验完整原始意图（prompt、profile、预算、`max_output_tokens`、原 revision/端点、会话/store 与 key）。因此后续新轮、跨目的地历史、profile 编辑/删除和 daemon 重启后原命令均可精确重放；变更意图或全新失效选择返回 RPC 冲突/不存在（退出码 `3`）。
- 提交 RPC 中断时 CLI **不盲目重发模型请求**：按配置中的 store/endpoint 路由重连，通过 `chat.turn_lookup` 与已核验幂等提交确认已准入 run 并恢复观看。传输中断恢复始终携带本次提交捕获的原始 `expected_base_url`/`expected_profile_revision`（绝不用竞争 run 的查找结果替换已知原值），因此同 key 已被不同前置条件占用时返回 `-32005` 冲突而非误报成功；找不到匹配记录或核验失败时打印包含原始选择参数、prompt、预算及非默认 `--endpoint`/`--data-dir` 的手工恢复命令。观看中断时若 run 已终态则用 `run.get` 快照补齐终态摘要，否则打印精确的 `run watch --run-id ...` / `run output --run-id ...` 命令。

可直接运行的本地 PowerShell 演示（合成 `mock` profile，走真实监督器/SQLite/事件与上下文组装，无需 HTTP 服务和密钥）：

```powershell
cargo build --workspace --locked
$bin = ".\target\debug\auqaflow.exe"
$data = Join-Path $env:TEMP "auqaflow-aq007-chat-demo"
$common = @("--data-dir", $data, "--idle-grace-ms", "60000")
$ws = (& $bin workspace open --path (Get-Location).Path @common | ConvertFrom-Json).workspace_id
$profFile = Join-Path $env:TEMP "aq007-mock-chat-profile.json"
'{"format":"auqaflow.profile/1","id":"local-mock-chat","protocol":"mock","base_url":"http://127.0.0.1:19490","model":"mock-model","timeout_ms":30000,"capabilities":{"streaming":true,"usage":true}}' | Set-Content -Path $profFile -Encoding UTF8
& $bin profile import --file $profFile @common

# 交互式输入两轮后 /exit（也可先记下 session_id 后新开窗口用 --session-id 恢复）：
& $bin chat --workspace-id $ws --profile-id "local-mock-chat" @common

# PowerShell 7 非交互 UTF-8 输入文件与 NDJSON 输出：
$utf8NoBom = [System.Text.UTF8Encoding]::new($false)
$inFile = Join-Path $env:TEMP "aq007-chat-input.txt"
$outFile = Join-Path $env:TEMP "aq007-chat-output.jsonl"
[System.IO.File]::WriteAllText($inFile, "第一轮 hello`n第二轮 world`n/exit`n", $utf8NoBom)
& {
    $OutputEncoding = $utf8NoBom
    Get-Content -LiteralPath $inFile -Encoding utf8 | & $bin chat --workspace-id $ws --profile-id "local-mock-chat" --json @common | Set-Content -LiteralPath $outFile -Encoding utf8NoBOM
}
# 第二轮 `context.included_run_ids` 包含第一轮 run_id，mock 的 input_tokens 也会随上下文增长。
```

若使用真实 `openai-responses` profile，把 `base_url` 指向已批准端点（本地验证仅允许回环 HTTP fixture），用 `credential set`（掩码、`--from-env` 变量名或 stdin，绝不写进命令行）保存合成密钥后运行相同 `chat` 命令。切换 profile/model/endpoint 时 CLI 与后端都会先要求历史共享确认。

M2 退出场景（两轮对话、第三轮可见增量后取消、客户端退出并重启 daemon、重开恢复后继续第四轮、第二客户端独立观测、Responses HTTP 报文角色校验与 canary 扫描）已由以下离线测试自动化覆盖：

```powershell
cargo test --locked --offline -p auqaflow-cli --test chat_cli_e2e
cargo test --locked --offline -p auqaflow-daemon --test chat_rpc_e2e
cargo test --locked --offline -p auqaflow-application --test chat_conversation
cargo test --locked --offline -p auqaflow-storage --test chat_store
cargo test --locked --offline -p auqaflow-core context::
```

### 目录结构

- `crates/core`（`auqaflow-core`）：消息与响应领域类型、provider profile 模型（`profile` 模块含 URL/模型/超时校验与不可变 `ValidatedProfileSnapshot`），以及 `Provider`（同步 `complete` 与基于 Tokio 有界通道的异步 `ProviderStream`）、`CredentialStore`（set/resolve/clear）和 `RunStore` 端口；不含 HTTP 客户端、SQLite、UI 或 Windows API。
- `crates/application`（`auqaflow-application`）：运行编排与 profile 用例和 vault/DB 绑定协调（`profiles` 模块含 `ProfileService` 与可注入故障的 `InMemoryCredentialVault`），以及合成测试 fixture（`fixtures` 模块）。
- `crates/providers`（`auqaflow-providers`）：确定性离线 `MockProvider`（同步与流式）、基于 reqwest/rustls 且仅经 fixture 测试的 `OpenAiResponsesProvider` 与增量 SSE 解码，以及 `ProviderRegistry` / `ProviderAdapterFactory` 注册与能力分派边界（拒绝重复协议注册，未实现适配器绝不回退到 mock）。
- `crates/storage`（`auqaflow-storage`）：SQLite 适配器（bundled rusqlite、WAL、外键、迁移 v1..=v5：profile/凭据引用元数据、流式运行段表与多轮上下文准入元数据），含受监督的有界单写线程与 store 独占锁。
- `crates/protocol`（`auqaflow-protocol`）：跨平台 JSON-RPC 2.0 信封、1 MiB 小端分帧、版本与 capability 协商（1.0/1.1/1.2/1.3/1.4 与 store identity 字段）及 Schema/TypeScript 导出（不含 Windows API）。
- `crates/platform`（`auqaflow-platform`）：带 logon SID DACL 的 Windows 命名管道与进程对端校验、基于卷序列号/FileId 的 `store_identity`、Windows 凭据管理器适配器（`WindowsCredentialVault`）、控制台掩码输入与分离进程启动。
- `crates/client`（`auqaflow-client`）：带请求 ID 关联、对端校验、凭据调用前 store identity 握手核验及 profile/credential 类型化方法的 RPC 客户端。
- `apps/daemon`（`auqaflowd`）：本地 RPC daemon 进程与生命周期循环，将 `RunService` 与 `ProfileService` 接入 Windows vault（或测试注入 vault）。
- `apps/cli`（`auqaflow`）：包含 `health`、`workspace`、`session`、`run`、`profile` 与 `credential` 命令的命令行客户端。
- `packages/client-ts`：生成的协议 JSON Schema 与 TypeScript 线类型。
