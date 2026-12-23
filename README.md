# auqaflow

auqaflow is a local-first AI harness in early development. Phase 1 targets Windows 11. A desktop app and a CLI will connect to the same Rust backend for streaming conversations, tool approvals and coding tasks across model providers. The initial Rust workspace includes an offline mock provider and application request path.

[Contributor instructions](AGENTS.md)

The development roadmap and review records are maintained locally in the `docs/` directory.

## Prerequisites

- Windows 11 x64 with Visual Studio Build Tools (MSVC C++ workload).
- `rustup` with stable Rust 1.97.0 and the `rustfmt` and `clippy` components. `rust-toolchain.toml` pins the exact version, and `rustup` installs it automatically on first Cargo invocation.
- No API key, GPU or network access is needed to run tests or the mock provider. Network access is only needed once to download Rust components or crates (this slice has zero third-party crate dependencies).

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

All of these instructions work without the local `docs/` directory. CI runs the same formatting, lint, test and release build checks on `windows-latest` (`.github/workflows/ci.yml`).

## Workspace layout

- `crates/core` (`auqaflow-core`): domain message/response types and `Provider` / `CredentialStore` ports, with no HTTP, database, UI or Windows dependencies.
- `crates/application` (`auqaflow-application`): use-case orchestration, workspace context loading, and synthetic test fixtures (`fixtures` module).
- `crates/providers` (`auqaflow-providers`): provider adapters; currently the deterministic offline `MockProvider`.

## 中文

auqaflow 是一个以本地运行为主的 AI 执行框架，目前处于早期开发阶段。第一阶段面向 Windows 11，桌面端和命令行将通过同一个 Rust 后端接入多家模型服务，支持流式对话、工具审批和编程任务。初始 Rust workspace 已实现离线模拟模型与应用请求路径。

[仓库协作说明](AGENTS.md)

开发路线图与审核记录保存在本地 `docs/` 目录中。

### 环境要求

- Windows 11 x64，并安装带 MSVC C++ 工作负载的 Visual Studio Build Tools。
- 已安装 `rustup`，稳定版 Rust 1.97.0 及 `rustfmt`、`clippy` 组件。`rust-toolchain.toml` 固定了工具链版本，首次执行 Cargo 命令时 `rustup` 会自动安装。
- 运行测试和 mock 不需要真实 API 密钥、独立显卡或运行时网络。网络仅在首次下载 Rust 组件或 crate 依赖时可能需要（当前切片没有任何第三方 crate 依赖）。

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

没有本地 `docs/` 目录时，以上命令同样可以正常执行。GitHub Actions 在 `windows-latest` 上运行相同的格式检查、Clippy、测试与 release 构建（见 `.github/workflows/ci.yml`）。

### 目录结构

- `crates/core`（`auqaflow-core`）：领域消息与响应类型、`Provider` 和 `CredentialStore` 接口，不依赖 HTTP、数据库、UI 或 Windows API。
- `crates/application`（`auqaflow-application`）：用例编排、工作区上下文加载与合成测试 fixture（`fixtures` 模块）。
- `crates/providers`（`auqaflow-providers`）：模型供应商适配层，当前包含确定性的离线 `MockProvider`。
