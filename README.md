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

## Durable sessions, mock runs and event replay (protocol 1.1, extended in 1.2)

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

Protocol version is now `1.2` (major `1` unchanged). `1.0` clients negotiate `1.0` and receive `initialize`/`health` only; `1.1` clients negotiate `1.1` with capabilities `health`, `workspace`, `session`, `run`, `events`. Protocol 1.2 adds capabilities `profile` and `credential` plus `store_identity` in `InitializeResult`; 1.0 and 1.1 clients never see 1.2 capabilities advertised and 1.2 methods return `METHOD_NOT_FOUND` on their connections.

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
| `openai-responses` | `not_implemented` | Distinct protocol family; profile import and validation work offline. |
| `openai-chat` | `not_implemented` | OpenAI Chat Completions-compatible custom endpoints (e.g. DeepSeek). |
| `anthropic-messages` | `not_implemented` | Anthropic Messages family. |
| `gemini-generate-content` | `not_implemented` | Google Gemini GenerateContent family. |
| `mock` | `implemented` | Deterministic offline mock provider retained for runs. |

`ProfileInfo` returns sanitized data only: `id`, `protocol`, canonical `base_url`, `model`, `timeout_ms`, resolved `capabilities` (`streaming`, `tool_use`, `parallel_tool_calls`, `model_discovery`, `usage`), `credential_configured`, `credential_cleanup_pending` (whether retired vault entries still await deletion after a vault clear failure), `revision` (opaque profile generation token, regenerated on every insert/update/import-replace/set/clear/delete-recreate), `adapter_status` (`implemented` or `not_implemented`), and timestamps. It never returns the secret or internal vault reference.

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

- Vault entries are Windows Credential Manager generic credentials (`CRED_TYPE_GENERIC`, `CRED_PERSIST_LOCAL_MACHINE`) stored only by the daemon. Target names are namespaced as `auqaflow/v2/store=<store_key>/profile=<profile_id>/ref=<fresh_random_ref>` where `store_key` is the underlying directory identity (`winfs-<16hex volume serial>-<32hex file id>` from `GetFileInformationByHandleEx(FileIdInfo)`). Two data directories with the same profile ID and base URL never share a vault entry.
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

## Workspace layout

- `crates/core` (`auqaflow-core`): domain message/response and provider-profile types (`profile` module with URL/model/timeout validation and immutable `ValidatedProfileSnapshot`), `Provider` / `CredentialStore` (set/resolve/clear) / `RunStore` ports; no HTTP client, SQLite, UI or Windows dependencies (uses the `url` parser for URL validation).
- `crates/application` (`auqaflow-application`): run orchestration, profile use cases and vault/DB binding coordination (`profiles` module with `ProfileService` and failure-injectable `InMemoryCredentialVault`), and synthetic test fixtures (`fixtures` module).
- `crates/providers` (`auqaflow-providers`): deterministic offline `MockProvider` plus `ProviderRegistry` / `ProviderAdapterFactory` registration boundary (rejects duplicate protocol registrations and never falls back to mock for unimplemented adapters).
- `crates/storage` (`auqaflow-storage`): SQLite adapter (bundled rusqlite, WAL, foreign keys, migrations v1 and v2 for sanitized `provider_profiles` and credential reference metadata) with supervised bounded single-writer thread and exclusive store lock.
- `crates/protocol` (`auqaflow-protocol`): portable JSON-RPC 2.0 envelopes, 1 MiB little-endian framing, version/capability negotiation (`1.0`, `1.1`, `1.2`, store identity field) and schema/TypeScript export (no Windows APIs).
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

### 模型服务配置与 Windows 凭据库（协议 1.2 / AQ-004）

Profile（模型服务配置）指定协议族、校验后的规范化 `base_url`、手动选择的模型、超时与可选能力覆盖。全部操作通过 daemon 内 RPC（`profile.import`、`profile.list`、`profile.update`、`profile.delete`）完成，**配置与导入过程绝不发起任何网络或模型发现请求**。密钥只通过 `credential.set` 只写地进入 daemon 的 Windows 凭据管理器（`CredentialStore` 端口），通过 `credential.clear` 清除。本任务的测试不使用任何真实密钥或计费请求。

当前协议族与适配器状态：

| `protocol` | `adapter_status` | 说明 |
| --- | --- | --- |
| `openai-responses` | `not_implemented` | 独立的 OpenAI Responses 协议族；本任务可离线导入与管理配置。 |
| `openai-chat` | `not_implemented` | OpenAI Chat Completions 兼容端点（如 DeepSeek 自定义地址）。 |
| `anthropic-messages` | `not_implemented` | Anthropic Messages 协议族。 |
| `gemini-generate-content` | `not_implemented` | Google Gemini GenerateContent 协议族。 |
| `mock` | `implemented` | 保留的确定性离线 mock provider。 |

`ProfileInfo` 只返回脱敏字段：`id`、`protocol`、规范化 `base_url`、`model`、`timeout_ms`、解析后的 `capabilities`（`streaming`、`tool_use`、`parallel_tool_calls`、`model_discovery`、`usage`）、`credential_configured`、`credential_cleanup_pending`（是否有已退役 vault 条目因删除失败仍待清理）、`revision`（不透明配置代次令牌，每次插入/更新/覆盖导入/set/clear/删除重建都会生成新值）、`adapter_status` 与时间戳，绝不返回密钥或内部 vault 引用。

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

- vault 条目为 Windows 凭据管理器 Generic 凭据（`CRED_TYPE_GENERIC`、`CRED_PERSIST_LOCAL_MACHINE`），TargetName 形如 `auqaflow/v2/store=<store_key>/profile=<profile_id>/ref=<每次set新生成的随机ref>`。其中 `store_key` 为底层目录对象身份（`winfs-<16位hex卷序列号>-<32位hex文件ID>`，来自 `GetFileInformationByHandleEx(FileIdInfo)`）。不同数据目录下相同 profile ID 与 URL 的凭据完全隔离。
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

### 目录结构

- `crates/core`（`auqaflow-core`）：消息与响应领域类型、provider profile 模型（`profile` 模块含 URL/模型/超时校验与不可变 `ValidatedProfileSnapshot`），以及 `Provider`、`CredentialStore`（set/resolve/clear）和 `RunStore` 端口；不含 HTTP 客户端、SQLite、UI 或 Windows API（仅用 `url` 解析器做 URL 校验）。
- `crates/application`（`auqaflow-application`）：运行编排与 profile 用例和 vault/DB 绑定协调（`profiles` 模块含 `ProfileService` 与可注入故障的 `InMemoryCredentialVault`），以及合成测试 fixture（`fixtures` 模块）。
- `crates/providers`（`auqaflow-providers`）：确定性离线 `MockProvider` 与 `ProviderRegistry` / `ProviderAdapterFactory` 注册边界（拒绝重复协议注册，未实现适配器绝不回退到 mock）。
- `crates/storage`（`auqaflow-storage`）：SQLite 适配器（bundled rusqlite、WAL、外键、迁移 v1 与 profile 表迁移 v2），含受监督的有界单写线程与 store 独占锁。
- `crates/protocol`（`auqaflow-protocol`）：跨平台 JSON-RPC 2.0 信封、1 MiB 小端分帧、版本与 capability 协商（1.0/1.1/1.2 与 store identity 字段）及 Schema/TypeScript 导出（不含 Windows API）。
- `crates/platform`（`auqaflow-platform`）：带 logon SID DACL 的 Windows 命名管道与进程对端校验、基于卷序列号/FileId 的 `store_identity`、Windows 凭据管理器适配器（`WindowsCredentialVault`）、控制台掩码输入与分离进程启动。
- `crates/client`（`auqaflow-client`）：带请求 ID 关联、对端校验、凭据调用前 store identity 握手核验及 profile/credential 类型化方法的 RPC 客户端。
- `apps/daemon`（`auqaflowd`）：本地 RPC daemon 进程与生命周期循环，将 `RunService` 与 `ProfileService` 接入 Windows vault（或测试注入 vault）。
- `apps/cli`（`auqaflow`）：包含 `health`、`workspace`、`session`、`run`、`profile` 与 `credential` 命令的命令行客户端。
- `packages/client-ts`：生成的协议 JSON Schema 与 TypeScript 线类型。
