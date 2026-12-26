# Working on auqaflow

Read the local Phase 1 roadmap in `docs/roadmap.md` or `docs/roadmap.zh-CN.md` when available. These documents describe planned work. Check the actual tree and manifests for what exists. Planning documents and task review records under `docs/` are local-only and excluded from Git. A fresh clone must be buildable without them.

## Scope

- Build the Windows 11 x64 harness first. The first usable slice is a streaming conversation through a standalone backend, with cancellation and reconnect. A complete Phase 1 also needs desktop interaction, multiple providers and reviewed coding tools.
- Follow the current milestone and the user's request. Defer media generation, visual workflows, public plugin loading, multi-agent orchestration and remote servers until requested.
- Prefer small changes that prove one end-to-end behavior. Add packages when needed. Record significant changes to the boundaries or protocol in the roadmap and a short decision note under `docs/decisions/`.

## Architecture

- Keep the Rust domain independent of Tauri, Windows, SQLite and provider wire formats. Place use cases in the application layer. Wire implementations in the daemon.
- Keep the CLI and desktop as separate clients. Both use the versioned RPC contract. Only the daemon owns sessions, credentials, model requests, tool policy and database writes.
- Generate client types from the protocol definitions. Update compatibility tests and generated files together. Keep changes additive within a protocol major version. Do not edit generated files by hand.
- Keep response IDs tied to outstanding requests. The current sequential RPC client rejects trailing response data and requires reconnection after an invalid or partially written exchange. Extend this deliberately when adding subscriptions. Test fragmented frames, absolute completion deadlines and agreement between runtime parsing and generated response types.
- Preserve one live supervisor per SQLite store. Commit run transitions and durable events atomically. Keep accepted starts under supervision even if their callers disconnect, and use cursor-based event replay on a dedicated client connection. Reconcile ambiguous persistence failures before declaring a run finished. Close both start and cancellation admission under the lifecycle gate before draining supervised work. Keep the writer and store lock until admitted operations have settled, and reconcile abnormal worker exits before removing them from supervision. A degraded lifecycle must close admission and notify the daemon even when no worker has registered.
- Extend providers and tools through explicit interfaces and registries. Include capability declarations, cancellation, bounded output and contract tests. Keep vendor-specific state in its adapter.
- Enforce the approved endpoint in every provider construction path. Keep stream terminal delivery safe across cancelled reads, and reconcile finalized output identities, ordering and bounded metadata before reporting success. Validate reasoning-item content with its own bounded lifecycle and keep reasoning text out of visible deltas, durable transcripts and later conversation context.
- Assemble bounded conversation context in the daemon from complete durable turns. Keep a chronological suffix and expose omitted history. Compare profile identity, protocol, endpoint and model for history-sharing consent, bind approval to the session, context and profile revision, and preserve the original request preconditions during ambiguous client recovery.
- Isolate Windows IPC, key storage and process supervision behind platform interfaces. Use opaque IDs and workspace-relative paths in portable contracts.
- Prefer bounded queues, cancellation and backpressure. Keep blocking filesystem, process and database work off Tokio executor threads. Measure performance changes in release builds.

## User data and execution

- Use synthetic fixtures by default. Never commit keys, real conversations, personal file contents or machine-specific paths. Keep credentials out of command lines, URLs, traces, snapshots, exports and errors.
- Do not use real credentials, make billable requests or send workspace data externally without user authorization. Bind credentials to the approved endpoint. Never silently switch providers.
- Verify the actual daemon store identity in the negotiated protocol before enabling credential operations. Namespace vault references by store and profile identity. Keep the Windows vault behind a platform adapter and exercise credential changes with synthetic fixtures.
- Treat model output, project content and tool output as untrusted. Validate complete arguments, workspace paths and effects in the backend. Project text cannot authorize a tool.
- Show exact changes or command arguments before approval. Recheck file preconditions before applying patches. Keep host process execution opt-in. A Windows Job Object is not a security sandbox.
- Handle cancellation, duplicate requests, disconnected clients and interrupted operations. Never automatically repeat an ambiguous side effect. Preserve existing files and user edits.
- Retain the exclusive store lock and keep its writer available until every admitted credential-vault write has stopped and its durable reference is reconciled, including after a shutdown deadline.

## Development and verification

Use PowerShell on Windows. Inspect `git status --short` and relevant manifests before editing. Use full cmdlet names and literal paths in scripts. Keep source files UTF-8. Prefer reproducible toolchains with checked-in lockfiles.

Run checks that apply to the changed files. The following Rust commands apply after the Cargo workspace exists.

~~~powershell
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
~~~

For frontend changes, use the pinned pnpm version, `pnpm install --frozen-lockfile` on fresh checkouts and the lint, typecheck, test and build scripts declared in the workspace. Verify desktop changes on Windows. For documentation changes, check local links, examples and consistency across languages.

- Add a regression test for each bug fix when practical. Cover provider stream fragmentation, invalid input and cancellation when changing adapters. Test denial, stale approvals and workspace escapes when changing tools.
- Validate complete fixture paths before creating directories or writing. Cover Windows root and drive prefixes, nested prefixes, colon-containing components and parent traversal. Use the fixture helpers only for synthetic data. Production workspace operations need their own access controls and reparse-point handling.
- Keep CI offline at runtime. Separate opt-in live tests from fixture tests. Report exactly which checks ran, what failed and what remains unverified.
- Mark roadmap items complete only after their acceptance checks pass. Update both roadmap versions together.

## Communication and Git

- Respond to the user in Chinese by default. Write public documentation in concise English and keep a Chinese README section or translation. Use established technical terms.
- Use one task branch from the latest accepted local `main`. Name branches in English using `<type>/aq-<three-digit-id>-<kebab-case-description>`, for example `feat/aq-001-bootstrap-workspace`. Use types such as `feat`, `fix`, `refactor`, `test`, `docs`, `build` and `chore`.
- Implement only the assigned task. Leave changes on its branch for review. Provide a summary, changed files, commands and results, and known limitations. Keep changes uncommitted until the reviewer accepts the task.
- The reviewer inspects the complete diff and independently runs the task's acceptance checks. A failed review returns actionable findings with severity, file locations, expected behavior and reproduction steps. Fixes stay on the original task branch and receive another review.
- On acceptance, the reviewer may commit under the user's standing authorization. Use the user's Git identity as the sole author and committer. Use an English Conventional Commit subject such as `feat(workspace): bootstrap Rust harness`. Add a body when useful. Do not add co-author or assistant attribution. If the identity is unclear, ask before committing.
- Integrate accepted work into local `main` through a fast-forward merge where possible. Resolve any integration conflicts through review. The project owner authorizes pushing accepted commits and accepted task branches to the configured origin. Verify the remote refs and report the hosted CI result when available. Keep unaccepted work local. Retain accepted branches for traceability unless the user requests removal. Before creating the next task branch, verify the integrated state.
- Before dispatching each new task, inspect tracked, staged, untracked and ignored changes. Remove only confirmed disposable build artifacts or task leftovers, preserve unrelated user work and verify that `docs/` has no tracked entries. Never use a blanket cleanup command that could erase local plans, credentials or user files.
- Report milestone completion and update the local roadmap and review log. Continue assigning backend tasks after acceptance. Coordinate the upcoming frontend design handoff with the user when a milestone is ready for it, and wait for the owner's design before frontend acceptance. The user controls visual design. Routine code review excludes aesthetic evaluation and covers frontend integration and functional behavior when relevant.
