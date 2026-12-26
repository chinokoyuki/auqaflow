use std::io::{Read as _, Write as _};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use auqaflow_client::{ClientError, ClientOptions, DaemonClient, default_daemon_path};
use auqaflow_platform::{is_stdin_console, read_masked_line};
use auqaflow_protocol::{
    ChatContextInfo, ChatContextPreviewParams, ChatContextPreviewResult, ChatHistoryParams,
    ChatTurnLookupParams, ChatTurnStartParams, CredentialClearParams, CredentialSetParams,
    HISTORY_CONSENT_REQUIRED, HistoryConsentParams, ModelCapabilitiesPatch, ProfileDeleteParams,
    ProfileImportParams, ProfileInfo, ProfileListParams, ProfileUpdateParams, RunCancelParams,
    RunGetParams, RunInfo, RunOutputParams, RunStartParams, RunStateWire, RunStreamStartParams,
    RunSubscribeParams, RunSubscribeResult, SessionCreateParams, SessionGetParams,
    SessionListParams, WorkspaceOpenParams,
};
use clap::{Args, Parser, Subcommand};
use serde::Serialize;
use serde_json::json;

#[derive(Debug, Parser)]
#[command(name = "auqaflow", version, about = "auqaflow command line client")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Connect to (or start) the local daemon and print its health status.
    Health(HealthArgs),
    Workspace {
        #[command(subcommand)]
        action: WorkspaceAction,
    },
    Session {
        #[command(subcommand)]
        action: SessionAction,
    },
    Run {
        #[command(subcommand)]
        action: RunAction,
    },
    Profile {
        #[command(subcommand)]
        action: ProfileAction,
    },
    Credential {
        #[command(subcommand)]
        action: CredentialAction,
    },
    /// Interactive multi-turn conversation using an explicit session and profile (protocol 1.4).
    Chat(ChatArgs),
}

#[derive(Debug, Args, Clone)]
struct ConnArgs {
    #[arg(long, default_value = "default")]
    endpoint: String,

    #[arg(long)]
    daemon_path: Option<PathBuf>,

    #[arg(long)]
    data_dir: Option<PathBuf>,

    #[arg(long, default_value_t = 15_000)]
    startup_timeout_ms: u64,

    #[arg(long, default_value_t = 10_000)]
    idle_grace_ms: u64,
}

#[derive(Debug, Args)]
struct HealthArgs {
    #[command(flatten)]
    conn: ConnArgs,

    #[arg(long)]
    no_start: bool,

    #[arg(long)]
    json: bool,
}

#[derive(Debug, Subcommand)]
enum WorkspaceAction {
    Open(WorkspaceOpenArgs),
}

#[derive(Debug, Args)]
struct WorkspaceOpenArgs {
    #[arg(long)]
    path: String,
    #[command(flatten)]
    conn: ConnArgs,
}

#[derive(Debug, Subcommand)]
enum SessionAction {
    Create(SessionCreateArgs),
    List(SessionListArgs),
    Get(SessionGetArgs),
}

#[derive(Debug, Args)]
struct SessionCreateArgs {
    #[arg(long)]
    workspace_id: String,
    #[arg(long)]
    title: Option<String>,
    #[command(flatten)]
    conn: ConnArgs,
}

#[derive(Debug, Args)]
struct SessionListArgs {
    #[arg(long)]
    workspace_id: Option<String>,
    #[arg(long)]
    limit: Option<u32>,
    #[command(flatten)]
    conn: ConnArgs,
}

#[derive(Debug, Args)]
struct SessionGetArgs {
    #[arg(long)]
    session_id: String,
    #[arg(long)]
    runs_offset: Option<u32>,
    #[arg(long)]
    messages_offset: Option<u32>,
    #[command(flatten)]
    conn: ConnArgs,
}

#[derive(Debug, Subcommand)]
enum RunAction {
    Start(RunStartArgs),
    Stream(RunStreamArgs),
    Watch(RunWatchArgs),
    Output(RunOutputArgs),
    Get(RunGetArgs),
    Cancel(RunCancelArgs),
    Subscribe(RunSubscribeArgs),
}

#[derive(Debug, Args)]
struct RunStreamArgs {
    #[arg(long)]
    session_id: String,
    #[arg(long)]
    request_key: String,
    #[arg(long)]
    prompt: String,
    #[arg(long)]
    profile_id: String,
    #[arg(long)]
    max_output_tokens: Option<u32>,
    #[arg(long)]
    expected_base_url: Option<String>,
    #[arg(long)]
    expected_revision: Option<String>,
    #[arg(long)]
    after_seq: Option<u64>,
    #[arg(long)]
    no_wait: bool,
    #[arg(long)]
    json: bool,
    #[command(flatten)]
    conn: ConnArgs,
}

#[derive(Debug, Args)]
struct ChatArgs {
    /// Existing session ID to continue (mutually exclusive with --workspace-id).
    #[arg(long, conflicts_with = "workspace_id")]
    session_id: Option<String>,
    /// Open a new session in this workspace (mutually exclusive with --session-id).
    #[arg(long, conflicts_with = "session_id")]
    workspace_id: Option<String>,
    /// Explicit provider profile ID; never defaulted from environment.
    #[arg(long)]
    profile_id: String,
    /// Send one prompt and exit (otherwise read prompts line-by-line from stdin).
    #[arg(long)]
    prompt: Option<String>,
    /// Stable request key for idempotent one-shot --prompt retries.
    #[arg(long, requires = "prompt")]
    request_key: Option<String>,
    #[arg(long)]
    max_output_tokens: Option<u32>,
    #[arg(long)]
    max_context_bytes: Option<u64>,
    #[arg(long)]
    max_context_turns: Option<u32>,
    #[arg(long)]
    max_estimated_tokens: Option<u64>,
    /// Original canonical profile endpoint for exact idempotent replay (requires --expected-revision).
    #[arg(long, requires = "expected_revision")]
    expected_base_url: Option<String>,
    /// Original profile revision for exact idempotent replay (requires --expected-base-url).
    #[arg(
        long,
        alias = "expected-profile-revision",
        requires = "expected_base_url"
    )]
    expected_revision: Option<String>,
    /// Explicitly authorize sharing selected prior history when destination changed.
    #[arg(long)]
    yes_history: bool,
    /// Skip displaying restored history on startup (session still verified).
    #[arg(long)]
    no_restore: bool,
    #[arg(long)]
    json: bool,
    #[command(flatten)]
    conn: ConnArgs,
}

#[derive(Debug, Args)]
struct RunWatchArgs {
    #[arg(long)]
    run_id: String,
    #[arg(long, default_value_t = 0)]
    after_seq: u64,
    #[arg(long)]
    json: bool,
    #[command(flatten)]
    conn: ConnArgs,
}

#[derive(Debug, Args)]
struct RunOutputArgs {
    #[arg(long)]
    run_id: String,
    #[arg(long)]
    after_byte: Option<u64>,
    #[arg(long)]
    max_bytes: Option<u32>,
    #[command(flatten)]
    conn: ConnArgs,
}

#[derive(Debug, Args)]
struct RunStartArgs {
    #[arg(long)]
    session_id: String,
    #[arg(long)]
    request_key: String,
    #[arg(long)]
    prompt: String,
    #[arg(long)]
    steps: Option<u32>,
    #[arg(long)]
    step_delay_ms: Option<u64>,
    #[command(flatten)]
    conn: ConnArgs,
}

#[derive(Debug, Args)]
struct RunGetArgs {
    #[arg(long)]
    run_id: String,
    #[arg(long)]
    messages_offset: Option<u32>,
    #[command(flatten)]
    conn: ConnArgs,
}

#[derive(Debug, Args)]
struct RunCancelArgs {
    #[arg(long)]
    run_id: String,
    #[command(flatten)]
    conn: ConnArgs,
}

#[derive(Debug, Args)]
struct RunSubscribeArgs {
    #[arg(long)]
    run_id: String,
    #[arg(long, default_value_t = 0)]
    after_seq: u64,
    #[arg(long)]
    limit: Option<u32>,
    #[arg(long)]
    max_wait_ms: Option<u64>,
    #[command(flatten)]
    conn: ConnArgs,
}

#[derive(Debug, Subcommand)]
enum ProfileAction {
    /// Import a versioned auqaflow.profile/1 JSON document from a file or inline text.
    Import(ProfileImportArgs),
    /// List sanitized profiles with credential and adapter status.
    List(ProfileListArgs),
    /// Update selected profile fields; endpoint changes clear the credential binding.
    Update(ProfileUpdateArgs),
    /// Delete a profile and invalidate its stored credential reference.
    Delete(ProfileDeleteArgs),
}

#[derive(Debug, Args)]
struct ProfileImportArgs {
    /// Path to the profile JSON file (use "-" to read stdin). Mutually exclusive with --json.
    #[arg(
        long,
        value_name = "PATH",
        conflicts_with = "json",
        required_unless_present = "json"
    )]
    file: Option<String>,
    /// Inline profile JSON text (never include API keys in JSON).
    #[arg(long, value_name = "JSON")]
    json: Option<String>,
    /// Replace an existing profile with the same id (preserves credential only if base_url is unchanged).
    #[arg(long)]
    replace: bool,
    /// Explicit duplicate policy: reject (default) or replace.
    #[arg(long, value_parser = ["reject", "replace"])]
    on_duplicate: Option<String>,
    #[command(flatten)]
    conn: ConnArgs,
}

#[derive(Debug, Args)]
struct ProfileListArgs {
    #[arg(long)]
    limit: Option<u32>,
    #[arg(long, value_name = "ID")]
    id: Option<String>,
    #[command(flatten)]
    conn: ConnArgs,
}

#[derive(Debug, Args)]
struct ProfileUpdateArgs {
    #[arg(long = "id", alias = "profile-id", value_name = "ID")]
    id_flag: Option<String>,
    #[arg(value_name = "ID")]
    id_pos: Option<String>,
    #[arg(long)]
    protocol: Option<String>,
    #[arg(long)]
    base_url: Option<String>,
    #[arg(long)]
    model: Option<String>,
    #[arg(long)]
    timeout_ms: Option<u64>,
    /// JSON object of capability overrides (e.g. '{"tool_use":false}'; '{}' resets overrides).
    #[arg(long, value_name = "JSON")]
    capabilities_json: Option<String>,
    #[arg(long, value_name = "BOOL", conflicts_with = "capabilities_json")]
    streaming: Option<bool>,
    #[arg(
        long = "tool-use",
        value_name = "BOOL",
        conflicts_with = "capabilities_json"
    )]
    tool_use: Option<bool>,
    #[arg(
        long = "parallel-tool-calls",
        value_name = "BOOL",
        conflicts_with = "capabilities_json"
    )]
    parallel_tool_calls: Option<bool>,
    #[arg(
        long = "model-discovery",
        value_name = "BOOL",
        conflicts_with = "capabilities_json"
    )]
    model_discovery: Option<bool>,
    #[arg(
        long = "usage",
        value_name = "BOOL",
        conflicts_with = "capabilities_json"
    )]
    usage: Option<bool>,
    #[command(flatten)]
    conn: ConnArgs,
}

#[derive(Debug, Args)]
struct ProfileDeleteArgs {
    #[arg(long = "id", alias = "profile-id", value_name = "ID")]
    id_flag: Option<String>,
    #[arg(value_name = "ID")]
    id_pos: Option<String>,
    #[command(flatten)]
    conn: ConnArgs,
}

#[derive(Debug, Subcommand)]
enum CredentialAction {
    /// Store a credential in the daemon vault via masked input, --from-env or piped stdin.
    Set(CredentialSetArgs),
    /// Clear the credential bound to a profile (idempotent for existing profiles).
    Clear(CredentialClearArgs),
}

#[derive(Debug, Args)]
struct CredentialSetArgs {
    #[arg(long = "profile-id", alias = "profile", value_name = "ID")]
    profile_id_flag: Option<String>,
    #[arg(value_name = "PROFILE_ID")]
    profile_id_pos: Option<String>,
    /// Name of an environment variable holding the key (only the variable name, never the key).
    #[arg(long = "from-env", alias = "env", value_name = "VAR_NAME")]
    from_env: Option<String>,
    #[command(flatten)]
    conn: ConnArgs,
}

#[derive(Debug, Args)]
struct CredentialClearArgs {
    #[arg(long = "profile-id", alias = "profile", value_name = "ID")]
    profile_id_flag: Option<String>,
    #[arg(value_name = "PROFILE_ID")]
    profile_id_pos: Option<String>,
    #[command(flatten)]
    conn: ConnArgs,
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    match cli.command {
        Command::Health(args) => run_health(args).await,
        Command::Chat(args) => run_chat_command(args).await,
        Command::Workspace { action } => match action {
            WorkspaceAction::Open(args) => {
                let conn = args.conn.clone();
                call_service(&conn, |mut client| async move {
                    let result = client
                        .workspace_open(WorkspaceOpenParams { path: args.path })
                        .await?;
                    print_json(&result)
                })
                .await
            }
        },
        Command::Session { action } => match action {
            SessionAction::Create(args) => {
                let conn = args.conn.clone();
                call_service(&conn, |mut client| async move {
                    let result = client
                        .session_create(SessionCreateParams {
                            workspace_id: args.workspace_id,
                            title: args.title,
                        })
                        .await?;
                    print_json(&result)
                })
                .await
            }
            SessionAction::List(args) => {
                let conn = args.conn.clone();
                call_service(&conn, |mut client| async move {
                    let result = client
                        .session_list(SessionListParams {
                            workspace_id: args.workspace_id,
                            limit: args.limit,
                        })
                        .await?;
                    print_json(&result)
                })
                .await
            }
            SessionAction::Get(args) => {
                let conn = args.conn.clone();
                call_service(&conn, |mut client| async move {
                    let result = client
                        .session_get(SessionGetParams {
                            session_id: args.session_id,
                            runs_offset: args.runs_offset,
                            messages_offset: args.messages_offset,
                        })
                        .await?;
                    print_json(&result)
                })
                .await
            }
        },
        Command::Run { action } => match action {
            RunAction::Start(args) => {
                let conn = args.conn.clone();
                call_service(&conn, |mut client| async move {
                    let result = client
                        .run_start(RunStartParams {
                            session_id: args.session_id,
                            request_key: args.request_key,
                            prompt: args.prompt,
                            steps: args.steps,
                            step_delay_ms: args.step_delay_ms,
                        })
                        .await?;
                    print_json(&result)
                })
                .await
            }
            RunAction::Stream(args) => run_stream_command(args).await,
            RunAction::Watch(args) => run_watch_command(args).await,
            RunAction::Output(args) => {
                let conn = args.conn.clone();
                call_service(&conn, |mut client| async move {
                    let result = client
                        .run_output(RunOutputParams {
                            run_id: args.run_id,
                            after_byte: args.after_byte,
                            max_bytes: args.max_bytes,
                        })
                        .await?;
                    print_json(&result)
                })
                .await
            }
            RunAction::Get(args) => {
                let conn = args.conn.clone();
                call_service(&conn, |mut client| async move {
                    let result = client
                        .run_get(RunGetParams {
                            run_id: args.run_id,
                            messages_offset: args.messages_offset,
                        })
                        .await?;
                    print_json(&result)
                })
                .await
            }
            RunAction::Cancel(args) => {
                let conn = args.conn.clone();
                call_service(&conn, |mut client| async move {
                    let result = client
                        .run_cancel(RunCancelParams {
                            run_id: args.run_id,
                        })
                        .await?;
                    print_json(&result)
                })
                .await
            }
            RunAction::Subscribe(args) => {
                let conn = args.conn.clone();
                call_service(&conn, |mut client| async move {
                    let result = client
                        .run_subscribe(RunSubscribeParams {
                            run_id: args.run_id,
                            after_seq: args.after_seq,
                            limit: args.limit,
                            max_wait_ms: args.max_wait_ms,
                        })
                        .await?;
                    print_json(&result)
                })
                .await
            }
        },
        Command::Profile { action } => match action {
            ProfileAction::Import(args) => {
                let raw = match read_import_json(args.file.as_deref(), args.json.as_deref()) {
                    Ok(text) => text,
                    Err(message) => {
                        eprintln!("auqaflow: {message}");
                        return ExitCode::from(1);
                    }
                };
                let on_duplicate = if args.replace {
                    Some("replace".to_owned())
                } else {
                    args.on_duplicate.clone()
                };
                let conn = args.conn.clone();
                call_service(&conn, |mut client| async move {
                    let expected_store_identity = client.expected_store_identity().to_owned();
                    let result = client
                        .profile_import(ProfileImportParams {
                            json: raw,
                            on_duplicate,
                            expected_store_identity,
                        })
                        .await?;
                    print_json(&result)
                })
                .await
            }
            ProfileAction::List(args) => {
                let conn = args.conn.clone();
                call_service(&conn, |mut client| async move {
                    let expected_store_identity = client.expected_store_identity().to_owned();
                    let result = client
                        .profile_list(ProfileListParams {
                            limit: args.limit,
                            id: args.id,
                            expected_store_identity,
                        })
                        .await?;
                    print_json(&result)
                })
                .await
            }
            ProfileAction::Update(args) => {
                let Some(id) = resolve_id(args.id_flag, args.id_pos) else {
                    eprintln!("auqaflow: profile id is required (--id <id>)");
                    return ExitCode::from(1);
                };
                let flag_patch = ModelCapabilitiesPatch {
                    streaming: args.streaming,
                    tool_use: args.tool_use,
                    parallel_tool_calls: args.parallel_tool_calls,
                    model_discovery: args.model_discovery,
                    usage: args.usage,
                };
                let has_flag_patch = args.streaming.is_some()
                    || args.tool_use.is_some()
                    || args.parallel_tool_calls.is_some()
                    || args.model_discovery.is_some()
                    || args.usage.is_some();
                let capabilities = if has_flag_patch {
                    Some(flag_patch)
                } else {
                    match args.capabilities_json.as_deref() {
                        Some(raw) => match serde_json::from_str::<ModelCapabilitiesPatch>(raw) {
                            Ok(patch) => Some(patch),
                            Err(_) => {
                                eprintln!(
                                    "auqaflow: --capabilities-json is not a valid capability overrides object"
                                );
                                return ExitCode::from(1);
                            }
                        },
                        None => None,
                    }
                };
                let conn = args.conn.clone();
                call_service(&conn, |mut client| async move {
                    let expected_store_identity = client.expected_store_identity().to_owned();
                    let result = client
                        .profile_update(ProfileUpdateParams {
                            id,
                            protocol: args.protocol,
                            base_url: args.base_url,
                            model: args.model,
                            timeout_ms: args.timeout_ms,
                            capabilities,
                            expected_store_identity,
                        })
                        .await?;
                    print_json(&result)
                })
                .await
            }
            ProfileAction::Delete(args) => {
                let Some(id) = resolve_id(args.id_flag, args.id_pos) else {
                    eprintln!("auqaflow: profile id is required (--id <id>)");
                    return ExitCode::from(1);
                };
                let conn = args.conn.clone();
                call_service(&conn, |mut client| async move {
                    let expected_store_identity = client.expected_store_identity().to_owned();
                    let result = client
                        .profile_delete(ProfileDeleteParams {
                            id,
                            expected_store_identity,
                        })
                        .await?;
                    print_json(&result)
                })
                .await
            }
        },
        Command::Credential { action } => match action {
            CredentialAction::Set(args) => {
                let Some(profile_id) = resolve_id(args.profile_id_flag, args.profile_id_pos) else {
                    eprintln!("auqaflow: profile id is required (--profile-id <id>)");
                    return ExitCode::from(1);
                };
                let mut options = options_for(&args.conn);
                if let Some(var_name) = &args.from_env {
                    options.excluded_env_vars.push(var_name.clone());
                }
                let from_env = args.from_env.clone();
                call_service_options(options, |mut client| async move {
                    let expected_store_identity = client.expected_store_identity().to_owned();
                    let list = client
                        .profile_list(ProfileListParams {
                            limit: Some(1),
                            id: Some(profile_id.clone()),
                            expected_store_identity: expected_store_identity.clone(),
                        })
                        .await?;
                    let Some(target_profile) = list.profiles.into_iter().next() else {
                        return Err(ClientError::Rpc(auqaflow_protocol::RpcErrorObject::new(
                            auqaflow_protocol::NOT_FOUND,
                            "profile was not found for credential set",
                            None,
                        )));
                    };

                    eprintln!(
                        "auqaflow: approving credential for profile '{}' at endpoint {}",
                        target_profile.id, target_profile.base_url
                    );

                    let secret_result = tokio::task::spawn_blocking(move || {
                        read_credential_secret(from_env.as_deref())
                    })
                    .await;
                    let secret = match secret_result {
                        Ok(Ok(value)) => value,
                        Ok(Err(message)) => {
                            eprintln!("auqaflow: {message}");
                            return Ok(ExitCode::from(1));
                        }
                        Err(_) => {
                            eprintln!("auqaflow: failed to read credential input");
                            return Ok(ExitCode::from(1));
                        }
                    };

                    let result = client
                        .credential_set(CredentialSetParams {
                            profile_id: target_profile.id,
                            secret,
                            expected_store_identity,
                            expected_base_url: target_profile.base_url,
                            expected_revision: target_profile.revision,
                        })
                        .await?;
                    print_json(&result)
                })
                .await
            }
            CredentialAction::Clear(args) => {
                let Some(profile_id) = resolve_id(args.profile_id_flag, args.profile_id_pos) else {
                    eprintln!("auqaflow: profile id is required (--profile-id <id>)");
                    return ExitCode::from(1);
                };
                let conn = args.conn.clone();
                call_service(&conn, |mut client| async move {
                    let expected_store_identity = client.expected_store_identity().to_owned();
                    let result = client
                        .credential_clear(CredentialClearParams {
                            profile_id,
                            expected_store_identity,
                        })
                        .await?;
                    print_json(&result)
                })
                .await
            }
        },
    }
}

fn options_for(conn: &ConnArgs) -> ClientOptions {
    ClientOptions {
        endpoint: conn.endpoint.clone(),
        daemon_path: conn.daemon_path.clone().unwrap_or_else(default_daemon_path),
        startup_timeout: Duration::from_millis(conn.startup_timeout_ms.max(1)),
        idle_grace: Duration::from_millis(conn.idle_grace_ms.max(1)),
        data_dir: conn.data_dir.clone(),
        ..ClientOptions::default()
    }
}

async fn call_service<F, Fut>(conn: &ConnArgs, action: F) -> ExitCode
where
    F: FnOnce(DaemonClient) -> Fut,
    Fut: std::future::Future<Output = Result<ExitCode, ClientError>>,
{
    call_service_options(options_for(conn), action).await
}

async fn call_service_options<F, Fut>(options: ClientOptions, action: F) -> ExitCode
where
    F: FnOnce(DaemonClient) -> Fut,
    Fut: std::future::Future<Output = Result<ExitCode, ClientError>>,
{
    let client = match DaemonClient::connect_or_start(&options).await {
        Ok(client) => client,
        Err(error) => {
            eprintln!("auqaflow: {error}");
            return ExitCode::from(exit_code_for(&error));
        }
    };

    match action(client).await {
        Ok(code) => code,
        Err(error) => {
            eprintln!("auqaflow: {error}");
            ExitCode::from(exit_code_for(&error))
        }
    }
}

fn print_json<T: Serialize>(value: &T) -> Result<ExitCode, ClientError> {
    match serde_json::to_string_pretty(value) {
        Ok(text) => {
            println!("{text}");
            Ok(ExitCode::SUCCESS)
        }
        Err(error) => {
            eprintln!("auqaflow: failed to format JSON output: {error}");
            Ok(ExitCode::from(1))
        }
    }
}

async fn run_health(args: HealthArgs) -> ExitCode {
    let options = options_for(&args.conn);

    let connected = if args.no_start {
        DaemonClient::connect_existing(&options).await
    } else {
        DaemonClient::connect_or_start(&options).await
    };

    match connected {
        Ok(mut client) => match client.health().await {
            Ok(health) => {
                client.close().await;
                if args.json {
                    return print_json(&health).unwrap_or(ExitCode::from(1));
                }
                println!("status: ok");
                println!("instance_id: {}", health.instance_id);
                println!("process_id: {}", health.process_id);
                println!(
                    "protocol_version: {}.{}",
                    health.protocol_version.major, health.protocol_version.minor
                );
                println!("active_connections: {}", health.active_connections);
                println!("uptime_ms: {}", health.uptime_ms);
                ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("auqaflow health: {error}");
                ExitCode::from(exit_code_for(&error))
            }
        },
        Err(error) => {
            eprintln!("auqaflow health: {error}");
            ExitCode::from(exit_code_for(&error))
        }
    }
}

fn exit_code_for(error: &ClientError) -> u8 {
    match error {
        ClientError::Rpc(_) => 3,
        ClientError::PeerRejected(_) => 4,
        ClientError::StoreIdentityMismatch { .. } => 5,
        _ => 1,
    }
}

fn resolve_id(flag: Option<String>, positional: Option<String>) -> Option<String> {
    match (flag, positional) {
        (Some(a), Some(b)) if a == b => Some(a),
        (Some(_), Some(_)) => None,
        (Some(a), None) | (None, Some(a)) => Some(a),
        (None, None) => None,
    }
}

fn valid_env_name(name: &str) -> bool {
    if name.is_empty() || name.len() > 128 || !name.is_ascii() {
        return false;
    }
    let mut chars = name.chars();
    let first_ok = chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_');
    first_ok && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn read_credential_secret(from_env: Option<&str>) -> Result<String, &'static str> {
    let secret = if let Some(var_name) = from_env {
        if !valid_env_name(var_name) {
            return Err(
                "invalid --from-env variable name; pass a variable name, never a key value",
            );
        }
        std::env::var(var_name)
            .map_err(|_| "environment variable is not set or is not valid UTF-8")?
    } else if is_stdin_console() {
        read_masked_line("API key (input hidden): ")
            .map_err(|_| "failed to read masked credential input")?
    } else {
        let mut buf = String::new();
        std::io::stdin()
            .lock()
            .take(64 * 1024)
            .read_to_string(&mut buf)
            .map_err(|_| "failed to read credential from standard input")?;
        while buf.ends_with('\n') || buf.ends_with('\r') {
            buf.pop();
        }
        buf
    };

    if secret.is_empty() {
        return Err("credential secret must not be empty");
    }
    Ok(secret)
}

fn read_import_json(file: Option<&str>, json: Option<&str>) -> Result<String, &'static str> {
    match (file, json) {
        (Some(path), None) => {
            if path == "-" {
                let mut buf = String::new();
                std::io::stdin()
                    .lock()
                    .take(64 * 1024 + 1)
                    .read_to_string(&mut buf)
                    .map_err(|_| "failed to read profile JSON from standard input")?;
                Ok(buf)
            } else {
                std::fs::read_to_string(path).map_err(|_| "cannot read profile import file")
            }
        }
        (None, Some(text)) => Ok(text.to_owned()),
        _ => Err("provide exactly one of --file or --json for profile import"),
    }
}

const EXIT_RUN_NOT_SUCCEEDED: u8 = 6;

async fn run_stream_command(args: RunStreamArgs) -> ExitCode {
    let options = options_for(&args.conn);
    let mut control = match DaemonClient::connect_or_start(&options).await {
        Ok(client) => client,
        Err(error) => {
            eprintln!("auqaflow: {error}");
            return ExitCode::from(exit_code_for(&error));
        }
    };

    if !control.store_identity_verified() {
        let error = ClientError::StoreIdentityMismatch {
            expected: control.expected_store_identity().to_owned(),
            actual: control.initialize.store_identity.clone(),
        };
        eprintln!("auqaflow: {error}");
        return ExitCode::from(exit_code_for(&error));
    }

    let expected_store_identity = control.expected_store_identity().to_owned();
    let explicit_preconditions = match (&args.expected_base_url, &args.expected_revision) {
        (Some(base_url), Some(revision)) => Some((base_url.clone(), revision.clone())),
        _ => None,
    };

    // With both explicit preconditions supplied, submit directly so an exact retry can
    // replay an accepted run even after its profile was edited or deleted. Fresh stale
    // or missing selections are still validated and rejected by the daemon.
    let (profile_id, base_url, revision, fallback_model, fallback_protocol) =
        if let Some((base_url, revision)) = explicit_preconditions {
            (args.profile_id.clone(), base_url, revision, None, None)
        } else {
            let profile_list = match control
                .profile_list(ProfileListParams {
                    limit: Some(1),
                    id: Some(args.profile_id.clone()),
                    expected_store_identity: expected_store_identity.clone(),
                })
                .await
            {
                Ok(result) => result,
                Err(error) => {
                    eprintln!("auqaflow: {error}");
                    return ExitCode::from(exit_code_for(&error));
                }
            };
            let Some(profile) = profile_list.profiles.into_iter().next() else {
                eprintln!("auqaflow: profile '{}' was not found", args.profile_id);
                return ExitCode::from(3);
            };
            let base_url = args
                .expected_base_url
                .unwrap_or_else(|| profile.base_url.clone());
            let revision = args
                .expected_revision
                .unwrap_or_else(|| profile.revision.clone());
            (
                profile.id,
                base_url,
                revision,
                Some(profile.model),
                Some(profile.protocol),
            )
        };

    let started = match control
        .run_stream_start(RunStreamStartParams {
            session_id: args.session_id,
            request_key: args.request_key,
            prompt: args.prompt,
            profile_id: profile_id.clone(),
            expected_base_url: base_url.clone(),
            expected_profile_revision: revision,
            expected_store_identity,
            max_output_tokens: args.max_output_tokens,
        })
        .await
    {
        Ok(result) => result,
        Err(error) => {
            eprintln!("auqaflow: {error}");
            return ExitCode::from(exit_code_for(&error));
        }
    };

    let model = started
        .run
        .selection
        .as_ref()
        .map(|s| s.model.as_str())
        .or(fallback_model.as_deref())
        .unwrap_or("unknown");
    let protocol = started
        .run
        .selection
        .as_ref()
        .map(|s| s.protocol.as_str())
        .or(fallback_protocol.as_deref())
        .unwrap_or("unknown");
    let bound_endpoint = started
        .run
        .selection
        .as_ref()
        .map(|s| s.base_url.as_str())
        .unwrap_or(base_url.as_str());
    eprintln!(
        "auqaflow: streaming selection profile={} protocol={} model={} endpoint={} revision={}",
        started
            .run
            .selection
            .as_ref()
            .map_or(profile_id.as_str(), |s| s.profile_id.as_str()),
        protocol,
        model,
        bound_endpoint,
        started.expected_profile_revision
    );

    if args.no_wait {
        return print_json(&started).unwrap_or(ExitCode::from(1));
    }

    if args.json {
        let line = json!({
            "kind": "started",
            "run_id": started.run.run_id,
            "created": started.created,
            "state": started.run.state,
            "model": model,
            "base_url": bound_endpoint,
            "expected_profile_revision": started.expected_profile_revision,
        });
        println!("{line}");
        let _ = std::io::stdout().flush();
    } else {
        eprintln!(
            "auqaflow: run_id={} created={} state={}",
            started.run.run_id,
            started.created,
            started.run.state.as_str()
        );
    }

    match watch_stream_events(
        &mut control,
        &options,
        started.run.run_id,
        args.after_seq.unwrap_or(0),
        args.json,
    )
    .await
    {
        Ok(code) => code,
        Err(error) => {
            eprintln!("auqaflow: {error}");
            ExitCode::from(exit_code_for(&error))
        }
    }
}

async fn run_watch_command(args: RunWatchArgs) -> ExitCode {
    let options = options_for(&args.conn);
    let mut control = match DaemonClient::connect_or_start(&options).await {
        Ok(client) => client,
        Err(error) => {
            eprintln!("auqaflow: {error}");
            return ExitCode::from(exit_code_for(&error));
        }
    };
    match watch_stream_events(
        &mut control,
        &options,
        args.run_id,
        args.after_seq,
        args.json,
    )
    .await
    {
        Ok(code) => code,
        Err(error) => {
            eprintln!("auqaflow: {error}");
            ExitCode::from(exit_code_for(&error))
        }
    }
}

fn state_is_terminal(state: RunStateWire) -> bool {
    matches!(
        state,
        RunStateWire::Succeeded
            | RunStateWire::Failed
            | RunStateWire::Cancelled
            | RunStateWire::Interrupted
    )
}

async fn watch_stream_events(
    control: &mut DaemonClient,
    sub_options: &ClientOptions,
    run_id: String,
    after_seq: u64,
    json_lines: bool,
) -> Result<ExitCode, ClientError> {
    let mut subscription = DaemonClient::connect_or_start(sub_options).await?;
    let mut cursor = after_seq;
    let mut last_emitted_seq = after_seq;
    let interrupt = interrupt_signal();
    tokio::pin!(interrupt);
    let mut cancel_requested = false;

    loop {
        let polled: Result<Option<RunSubscribeResult>, ClientError> = {
            let subscribe_call = subscription.run_subscribe(RunSubscribeParams {
                run_id: run_id.clone(),
                after_seq: cursor,
                limit: Some(50),
                max_wait_ms: Some(1_000),
            });
            tokio::pin!(subscribe_call);
            if cancel_requested {
                subscribe_call.await.map(Some)
            } else {
                tokio::select! {
                    _ = &mut interrupt => Ok(None),
                    result = &mut subscribe_call => result.map(Some),
                }
            }
        };

        let page = match polled {
            Ok(Some(page)) => page,
            Ok(None) => {
                // `subscribe_call` was dropped above, which marks the old subscription
                // connection unusable. Send control cancel on `control` and resume on a
                // fresh subscription connection from the last processed cursor.
                let cancel_result = control
                    .run_cancel(RunCancelParams {
                        run_id: run_id.clone(),
                    })
                    .await;
                subscription = DaemonClient::connect_or_start(sub_options).await?;
                cancel_result?;
                cancel_requested = true;
                continue;
            }
            Err(error) => return Err(error),
        };

        let mut saw_terminal_event = false;
        for event in &page.events {
            if event.seq <= last_emitted_seq {
                continue;
            }
            last_emitted_seq = event.seq;
            if event.byte_offset.is_some()
                && let Some(text) = event.message_content.as_deref().filter(|s| !s.is_empty())
            {
                if json_lines {
                    println!(
                        "{}",
                        json!({
                            "kind": "delta",
                            "seq": event.seq,
                            "byte_offset": event.byte_offset,
                            "text": text,
                        })
                    );
                } else {
                    print!("{text}");
                }
                let _ = std::io::stdout().flush();
            }
            if state_is_terminal(event.state)
                && matches!(
                    event.event_type.as_str(),
                    "run.succeeded" | "run.failed" | "run.cancelled" | "run.interrupted"
                )
            {
                saw_terminal_event = true;
            }
        }
        cursor = page.next_cursor.max(cursor);

        if saw_terminal_event {
            let detail = control
                .run_get(RunGetParams {
                    run_id: run_id.clone(),
                    messages_offset: None,
                })
                .await?;
            if state_is_terminal(detail.run.state) {
                return emit_terminal_summary(&detail.run, json_lines);
            }
        } else if page.tail_seq <= cursor {
            let detail = control
                .run_get(RunGetParams {
                    run_id: run_id.clone(),
                    messages_offset: None,
                })
                .await?;
            if state_is_terminal(detail.run.state) && detail.run.last_event_seq <= cursor {
                return emit_terminal_summary(&detail.run, json_lines);
            }
        }
    }
}

async fn interrupt_signal() {
    #[cfg(windows)]
    {
        match (
            tokio::signal::windows::ctrl_c(),
            tokio::signal::windows::ctrl_break(),
        ) {
            (Ok(mut ctrl_c), Ok(mut ctrl_break)) => {
                tokio::select! {
                    _ = ctrl_c.recv() => {}
                    _ = ctrl_break.recv() => {}
                }
            }
            _ => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(windows))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn emit_terminal_summary(run: &RunInfo, json_lines: bool) -> Result<ExitCode, ClientError> {
    let message_status =
        run.message_status
            .as_deref()
            .unwrap_or(if run.state == RunStateWire::Succeeded {
                "complete"
            } else {
                "partial"
            });
    if json_lines {
        println!(
            "{}",
            json!({
                "kind": "terminal",
                "state": run.state,
                "message_status": message_status,
                "stop_reason": run.stop_reason,
                "finish_reason": run.finish_reason,
                "usage": run.usage,
                "output_bytes": run.output_bytes,
                "last_event_seq": run.last_event_seq,
            })
        );
        let _ = std::io::stdout().flush();
    } else {
        let usage_text = run.usage.map_or_else(
            || "none".to_owned(),
            |u| format!("input={} output={}", u.input_tokens, u.output_tokens),
        );
        eprintln!();
        eprintln!(
            "auqaflow: state={} message_status={} finish_reason={:?} usage={} output_bytes={} stop_reason={:?}",
            run.state.as_str(),
            message_status,
            run.finish_reason,
            usage_text,
            run.output_bytes.unwrap_or(0),
            run.stop_reason
        );
        if message_status == "partial" && run.finish_reason.as_deref() == Some("max_tokens") {
            eprintln!(
                "auqaflow: partial output stopped at max_output_tokens; committed text is retained (use run.output to read it)"
            );
        }
    }
    let code = if run.state == RunStateWire::Succeeded && message_status == "complete" {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(EXIT_RUN_NOT_SUCCEEDED)
    };
    Ok(code)
}

#[derive(Clone)]
struct ChatTurnConfig {
    options: ClientOptions,
    session_id: String,
    profile_id: String,
    prompt: String,
    request_key: String,
    max_output_tokens: Option<u32>,
    max_context_bytes: Option<u64>,
    max_context_turns: Option<u32>,
    max_estimated_tokens: Option<u64>,
    expected_base_url: Option<String>,
    expected_revision: Option<String>,
    yes_history: bool,
    json: bool,
}

fn chat_now_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis())
}

fn chat_request_key(counter: u64) -> String {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let extra = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!(
        "chat-{}-{}-{counter}-{extra}",
        std::process::id(),
        chat_now_ms()
    )
}

type ChatStdinReceiver = tokio::sync::mpsc::Receiver<std::io::Result<String>>;

fn spawn_chat_stdin_reader() -> ChatStdinReceiver {
    let (tx, rx) = tokio::sync::mpsc::channel::<std::io::Result<String>>(16);
    std::thread::Builder::new()
        .name("auqaflow-chat-stdin".to_owned())
        .spawn(move || {
            use std::io::BufRead as _;
            let stdin = std::io::stdin();
            let mut locked = stdin.lock();
            loop {
                let mut line = String::new();
                match locked.read_line(&mut line) {
                    Ok(0) => break,
                    Ok(_) => {
                        while line.ends_with('\n') || line.ends_with('\r') {
                            line.pop();
                        }
                        if tx.blocking_send(Ok(line)).is_err() {
                            return;
                        }
                    }
                    Err(error) => {
                        let _ = tx.blocking_send(Err(error));
                        return;
                    }
                }
            }
        })
        .ok();
    rx
}

async fn next_chat_stdin_line(
    lines: &mut ChatStdinReceiver,
) -> Result<Option<String>, ClientError> {
    tokio::select! {
        result = lines.recv() => match result {
            Some(Ok(line)) => Ok(Some(line)),
            Some(Err(error)) => Err(ClientError::Io(error)),
            None => Ok(None),
        },
        _ = interrupt_signal() => Ok(None),
    }
}

async fn fetch_profile_by_id(
    client: &mut DaemonClient,
    profile_id: &str,
) -> Result<Option<ProfileInfo>, ClientError> {
    let expected_store_identity = client.expected_store_identity().to_owned();
    let list = client
        .profile_list(ProfileListParams {
            limit: Some(1),
            id: Some(profile_id.to_owned()),
            expected_store_identity,
        })
        .await?;
    Ok(list.profiles.into_iter().next())
}

fn history_status_label(turn: &auqaflow_protocol::ChatTurnSummaryInfo) -> String {
    match (turn.message_status.as_str(), turn.finish_reason.as_deref()) {
        ("complete", _) => "complete".to_owned(),
        ("in_progress", _) => "in_progress".to_owned(),
        ("partial", Some("max_tokens")) => "partial: max_tokens (token limit)".to_owned(),
        ("partial", Some(fr)) => format!("partial: {fr}"),
        _ => format!("partial: {}", turn.state.as_str()),
    }
}

async fn load_history_display_text(
    client: &mut DaemonClient,
    run_id: &str,
    is_profile_stream: bool,
) -> Result<(String, bool), ClientError> {
    if is_profile_stream {
        let mut text = String::new();
        let mut after = 0u64;
        let mut truncated = false;
        for _ in 0..2 {
            let page = client
                .run_output(RunOutputParams {
                    run_id: run_id.to_owned(),
                    after_byte: Some(after),
                    max_bytes: Some(16 * 1024),
                })
                .await?;
            text.push_str(&page.text);
            after = page.next_byte;
            truncated = page.has_more;
            if !page.has_more {
                break;
            }
        }
        return Ok((text, truncated));
    }
    let detail = client
        .run_get(RunGetParams {
            run_id: run_id.to_owned(),
            messages_offset: None,
        })
        .await?;
    let raw = detail.run.result_text.unwrap_or_else(|| {
        detail
            .messages
            .iter()
            .filter(|m| m.role == "assistant")
            .map(|m| m.content.as_str())
            .collect::<Vec<_>>()
            .join("")
    });
    let mut end = raw.len().min(32 * 1024);
    while end > 0 && !raw.is_char_boundary(end) {
        end -= 1;
    }
    Ok((raw[..end].to_owned(), raw.len() > end))
}

async fn restore_chat_history(
    client: &mut DaemonClient,
    session_id: &str,
    no_restore: bool,
    json_mode: bool,
) -> Result<(), ClientError> {
    let expected_store_identity = client.expected_store_identity().to_owned();
    let page = client
        .chat_history(ChatHistoryParams {
            session_id: session_id.to_owned(),
            expected_store_identity,
            offset: Some(0),
            limit: Some(10),
        })
        .await?;
    if no_restore {
        return Ok(());
    }

    if json_mode {
        println!(
            "{}",
            json!({
                "kind": "history_page",
                "session_id": session_id,
                "has_more": page.has_more,
                "next_offset": page.next_offset,
            })
        );
    }

    for turn in &page.turns {
        let (text, display_truncated) =
            load_history_display_text(client, &turn.run_id, turn.selection.is_some()).await?;
        let label = history_status_label(turn);
        if json_mode {
            println!(
                "{}",
                json!({
                    "kind": "history_turn",
                    "session_id": session_id,
                    "run_id": turn.run_id,
                    "state": turn.state,
                    "message_status": turn.message_status,
                    "status_label": label,
                    "finish_reason": turn.finish_reason,
                    "stop_reason": turn.stop_reason,
                    "usage": turn.usage,
                    "selection": turn.selection,
                    "context": turn.context,
                    "prompt_preview": turn.prompt_preview,
                    "display_text": text,
                    "display_truncated": display_truncated,
                })
            );
        } else {
            println!(
                "[history] run={} [{}] user: {}",
                turn.run_id, label, turn.prompt_preview
            );
            if !text.is_empty() {
                println!("{text}");
            }
            if display_truncated {
                println!(
                    "... [display truncated; full text: auqaflow run output --run-id {}]",
                    turn.run_id
                );
            }
            println!();
        }
    }
    let _ = std::io::stdout().flush();
    Ok(())
}

async fn run_chat_command(args: ChatArgs) -> ExitCode {
    if args.session_id.is_none() && args.workspace_id.is_none() {
        eprintln!("auqaflow chat: provide --session-id or --workspace-id");
        return ExitCode::from(2);
    }
    if args.session_id.is_some() && args.workspace_id.is_some() {
        eprintln!("auqaflow chat: --session-id conflicts with --workspace-id");
        return ExitCode::from(2);
    }

    let options = options_for(&args.conn);
    let mut control = match DaemonClient::connect_or_start(&options).await {
        Ok(client) => client,
        Err(error) => {
            eprintln!("auqaflow chat: {error}");
            return ExitCode::from(exit_code_for(&error));
        }
    };
    if !control.store_identity_verified() {
        let error = ClientError::StoreIdentityMismatch {
            expected: control.expected_store_identity().to_owned(),
            actual: control.initialize.store_identity.clone(),
        };
        eprintln!("auqaflow chat: {error}");
        return ExitCode::from(exit_code_for(&error));
    }
    if !control.initialize.capabilities.iter().any(|c| c == "chat") {
        eprintln!(
            "auqaflow chat: daemon did not negotiate protocol 1.4 chat capability (negotiated {}.{})",
            control.initialize.protocol_version.major, control.initialize.protocol_version.minor
        );
        return ExitCode::from(1);
    }

    let session_id = if let Some(workspace_id) = args.workspace_id {
        match control
            .session_create(SessionCreateParams {
                workspace_id,
                title: Some("chat".to_owned()),
            })
            .await
        {
            Ok(s) => s.session_id,
            Err(error) => {
                eprintln!("auqaflow chat: {error}");
                return ExitCode::from(exit_code_for(&error));
            }
        }
    } else {
        args.session_id.clone().unwrap()
    };

    if args.json {
        println!("{}", json!({ "kind": "session", "session_id": session_id }));
        let _ = std::io::stdout().flush();
    } else {
        eprintln!(
            "auqaflow chat: session_id={} profile_id={} (type /exit to quit, /profile <id> to switch profile)",
            session_id, args.profile_id
        );
    }

    if let Err(error) =
        restore_chat_history(&mut control, &session_id, args.no_restore, args.json).await
    {
        eprintln!("auqaflow chat: {error}");
        return ExitCode::from(exit_code_for(&error));
    }

    let mut lines = spawn_chat_stdin_reader();

    if let Some(prompt) = args.prompt {
        let config = ChatTurnConfig {
            options,
            session_id,
            profile_id: args.profile_id,
            prompt,
            request_key: args.request_key.unwrap_or_else(|| chat_request_key(0)),
            max_output_tokens: args.max_output_tokens,
            max_context_bytes: args.max_context_bytes,
            max_context_turns: args.max_context_turns,
            max_estimated_tokens: args.max_estimated_tokens,
            expected_base_url: args.expected_base_url.clone(),
            expected_revision: args.expected_revision.clone(),
            yes_history: args.yes_history,
            json: args.json,
        };
        return match run_chat_turn(&mut control, &mut lines, &config).await {
            Ok(code) => code,
            Err(error) => {
                eprintln!("auqaflow chat: {error}");
                ExitCode::from(exit_code_for(&error))
            }
        };
    }

    let mut active_profile = args.profile_id;
    let mut turn_counter = 0u64;
    loop {
        let prompt_label = if is_stdin_console() { Some("> ") } else { None };
        if let Some(label) = prompt_label {
            eprint!("{label}");
            let _ = std::io::stderr().flush();
        }
        let line = match next_chat_stdin_line(&mut lines).await {
            Ok(Some(line)) => line,
            Ok(None) => break,
            Err(error) => {
                eprintln!("auqaflow chat: {error}");
                return ExitCode::from(exit_code_for(&error));
            }
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed == "/exit" || trimmed == "/quit" {
            break;
        }
        if trimmed == "/help" {
            eprintln!("commands: /exit, /quit, /profile <id>; otherwise type a user prompt");
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix("/profile") {
            let id = rest.trim();
            if id.is_empty() {
                eprintln!("auqaflow chat: usage /profile <profile_id>");
                continue;
            }
            match fetch_profile_by_id(&mut control, id).await {
                Ok(Some(p)) => {
                    active_profile = p.id.clone();
                    eprintln!(
                        "auqaflow chat: switched profile to {} (model={} endpoint={})",
                        p.id, p.model, p.base_url
                    );
                }
                Ok(None) => eprintln!("auqaflow chat: profile '{id}' was not found"),
                Err(error) => eprintln!("auqaflow chat: {error}"),
            }
            continue;
        }
        if trimmed.starts_with('/') {
            eprintln!("auqaflow chat: unknown command '{trimmed}'; try /help");
            continue;
        }

        turn_counter += 1;
        let config = ChatTurnConfig {
            options: options.clone(),
            session_id: session_id.clone(),
            profile_id: active_profile.clone(),
            prompt: line,
            request_key: chat_request_key(turn_counter),
            max_output_tokens: args.max_output_tokens,
            max_context_bytes: args.max_context_bytes,
            max_context_turns: args.max_context_turns,
            max_estimated_tokens: args.max_estimated_tokens,
            expected_base_url: None,
            expected_revision: None,
            yes_history: args.yes_history,
            json: args.json,
        };
        match run_chat_turn(&mut control, &mut lines, &config).await {
            Ok(_) => continue,
            Err(ClientError::Rpc(error)) => {
                eprintln!(
                    "auqaflow chat: turn rejected (rpc {}): {}",
                    error.code, error.message
                );
                continue;
            }
            Err(error) => {
                eprintln!("auqaflow chat: {error}");
                return ExitCode::from(exit_code_for(&error));
            }
        }
    }

    eprintln!("auqaflow chat: exited cleanly; resume with --session-id {session_id}");
    ExitCode::SUCCESS
}

fn emit_chat_started(
    config: &ChatTurnConfig,
    run_id: &str,
    created: bool,
    model: &str,
    base_url: &str,
) {
    if config.json {
        println!(
            "{}",
            json!({
                "kind": "turn_started",
                "session_id": config.session_id,
                "run_id": run_id,
                "request_key": config.request_key,
                "created": created,
                "model": model,
                "base_url": base_url,
            })
        );
        let _ = std::io::stdout().flush();
    } else {
        eprintln!(
            "auqaflow chat: run_id={} request_key={} created={} (other process: auqaflow run watch --run-id {} --after-seq 0)",
            run_id, config.request_key, created, run_id
        );
    }
}

struct ContextSummaryMeta<'a> {
    profile_id: &'a str,
    model: &'a str,
    base_url: &'a str,
    destination_changed: bool,
    requires_consent: bool,
    replayed: bool,
}

fn emit_context_summary(
    config: &ChatTurnConfig,
    meta: ContextSummaryMeta<'_>,
    context: &ChatContextInfo,
) {
    if config.json {
        println!(
            "{}",
            json!({
                "kind": "context",
                "model": meta.model,
                "base_url": meta.base_url,
                "profile_id": meta.profile_id,
                "destination_changed": meta.destination_changed,
                "requires_consent": meta.requires_consent,
                "replayed": meta.replayed,
                "context": context,
            })
        );
        let _ = std::io::stdout().flush();
    } else {
        let reason_counts: Vec<String> = context
            .omitted_by_reason
            .iter()
            .map(|c| format!("{}={}", c.reason, c.count))
            .collect();
        eprintln!(
            "auqaflow chat: context profile={} model={} endpoint={} replayed={} included_turns={} included_runs={:?} omitted={} ({}) history_bytes={} total_input_bytes={} estimated_tokens={} context_hash={}",
            meta.profile_id,
            meta.model,
            meta.base_url,
            meta.replayed,
            context.included_run_ids.len(),
            context.included_run_ids,
            context.omitted_total,
            reason_counts.join(", "),
            context.history_bytes,
            context.total_input_bytes,
            context.estimated_tokens,
            context.context_hash
        );
    }
}

fn consent_for_preview(
    preview: &ChatContextPreviewResult,
    session_id: &str,
    store_identity: &str,
) -> HistoryConsentParams {
    HistoryConsentParams {
        confirm_share: true,
        context_hash: preview.context.context_hash.clone(),
        history_watermark: preview.context.history_watermark.clone(),
        session_id: session_id.to_owned(),
        target_profile_id: preview.profile_id.clone(),
        target_profile_revision: preview.profile_revision.clone(),
        target_protocol: preview.protocol.clone(),
        target_base_url: preview.base_url.clone(),
        target_model: preview.model.clone(),
        store_identity: store_identity.to_owned(),
    }
}

async fn watch_started_chat_run(
    control: &mut DaemonClient,
    config: &ChatTurnConfig,
    run_id: String,
    created: bool,
    model: &str,
    base_url: &str,
) -> Result<ExitCode, ClientError> {
    emit_chat_started(config, &run_id, created, model, base_url);
    match watch_stream_events(control, &config.options, run_id, 0, config.json).await {
        Ok(code) => Ok(code),
        Err(error) => recover_after_watch_error(control, config, error).await,
    }
}

async fn run_chat_turn(
    control: &mut DaemonClient,
    lines: &mut ChatStdinReceiver,
    config: &ChatTurnConfig,
) -> Result<ExitCode, ClientError> {
    let expected_store_identity = control.expected_store_identity().to_owned();
    let existing = control
        .chat_turn_lookup(ChatTurnLookupParams {
            session_id: config.session_id.clone(),
            request_key: config.request_key.clone(),
            expected_store_identity: expected_store_identity.clone(),
        })
        .await?
        .turn;

    if let Some(info) = existing {
        let expected_base_url = config
            .expected_base_url
            .clone()
            .unwrap_or_else(|| info.expected_base_url.clone());
        let expected_revision = config
            .expected_revision
            .clone()
            .unwrap_or_else(|| info.expected_profile_revision.clone());
        let started = control
            .chat_turn_start(ChatTurnStartParams {
                session_id: config.session_id.clone(),
                request_key: config.request_key.clone(),
                prompt: config.prompt.clone(),
                profile_id: config.profile_id.clone(),
                expected_base_url: expected_base_url.clone(),
                expected_profile_revision: expected_revision.clone(),
                expected_store_identity: expected_store_identity.clone(),
                max_output_tokens: config.max_output_tokens,
                max_context_bytes: config.max_context_bytes,
                max_context_turns: config.max_context_turns,
                max_estimated_tokens: config.max_estimated_tokens,
                expected_context_hash: None,
                expected_history_watermark: None,
                history_consent: None,
            })
            .await?;
        let (model, base_url) = started
            .run
            .selection
            .as_ref()
            .map(|s| (s.model.clone(), s.base_url.clone()))
            .unwrap_or_else(|| (String::new(), expected_base_url.clone()));
        emit_context_summary(
            config,
            ContextSummaryMeta {
                profile_id: &config.profile_id,
                model: &model,
                base_url: &base_url,
                destination_changed: false,
                requires_consent: false,
                replayed: true,
            },
            &started.context,
        );
        let mut recovery_config = config.clone();
        recovery_config.expected_base_url = Some(expected_base_url);
        recovery_config.expected_revision = Some(expected_revision);
        return watch_started_chat_run(
            control,
            &recovery_config,
            started.run.run_id,
            started.created,
            &model,
            &base_url,
        )
        .await;
    }

    for attempt in 0..2 {
        let profile = fetch_profile_by_id(control, &config.profile_id).await?;
        let (expected_base_url, expected_revision) =
            match (&config.expected_base_url, &config.expected_revision) {
                (Some(base), Some(rev)) => (base.clone(), rev.clone()),
                _ => match profile {
                    Some(profile) => (profile.base_url, profile.revision),
                    // Profile is absent locally; send canonical placeholder preconditions so the
                    // backend performs the authoritative lookup and returns -32004 (exit 3).
                    None => ("http://127.0.0.1:9".to_owned(), "missing".to_owned()),
                },
            };
        let preview = control
            .chat_context_preview(ChatContextPreviewParams {
                session_id: config.session_id.clone(),
                prompt: config.prompt.clone(),
                profile_id: config.profile_id.clone(),
                expected_base_url: expected_base_url.clone(),
                expected_profile_revision: expected_revision.clone(),
                expected_store_identity: expected_store_identity.clone(),
                max_context_bytes: config.max_context_bytes,
                max_context_turns: config.max_context_turns,
                max_estimated_tokens: config.max_estimated_tokens,
            })
            .await?;

        emit_context_summary(
            config,
            ContextSummaryMeta {
                profile_id: &preview.profile_id,
                model: &preview.model,
                base_url: &preview.base_url,
                destination_changed: preview.destination_changed,
                requires_consent: preview.requires_consent,
                replayed: false,
            },
            &preview.context,
        );

        let model = preview.model.clone();
        let base_url = preview.base_url.clone();
        let context_hash = preview.context.context_hash.clone();
        let history_watermark = preview.context.history_watermark.clone();
        let included_count = preview.context.included_run_ids.len();

        let history_consent = if preview.requires_consent {
            if config.yes_history {
                Some(consent_for_preview(
                    &preview,
                    &config.session_id,
                    &expected_store_identity,
                ))
            } else {
                eprint!(
                    "auqaflow chat: share {} prior turn(s) with profile '{}' (model={} endpoint={})? Type 'y' to confirm [y/N]: ",
                    included_count, preview.profile_id, model, base_url
                );
                let _ = std::io::stderr().flush();
                let answer = next_chat_stdin_line(lines).await?;
                let confirmed = answer.as_deref().is_some_and(|s| {
                    s.trim().eq_ignore_ascii_case("y") || s.trim().eq_ignore_ascii_case("yes")
                });
                if confirmed {
                    Some(consent_for_preview(
                        &preview,
                        &config.session_id,
                        &expected_store_identity,
                    ))
                } else {
                    if config.json {
                        println!(
                            "{}",
                            json!({ "kind": "consent_declined", "reason": "user_declined" })
                        );
                        let _ = std::io::stdout().flush();
                    } else {
                        eprintln!(
                            "auqaflow chat: history consent declined; turn was not sent and no model request was made"
                        );
                    }
                    return Ok(ExitCode::from(EXIT_RUN_NOT_SUCCEEDED));
                }
            }
        } else {
            None
        };

        let mut recovery_config = config.clone();
        recovery_config.expected_base_url = Some(expected_base_url.clone());
        recovery_config.expected_revision = Some(expected_revision.clone());

        let start_result = control
            .chat_turn_start(ChatTurnStartParams {
                session_id: config.session_id.clone(),
                request_key: config.request_key.clone(),
                prompt: config.prompt.clone(),
                profile_id: config.profile_id.clone(),
                expected_base_url,
                expected_profile_revision: expected_revision,
                expected_store_identity: expected_store_identity.clone(),
                max_output_tokens: config.max_output_tokens,
                max_context_bytes: config.max_context_bytes,
                max_context_turns: config.max_context_turns,
                max_estimated_tokens: config.max_estimated_tokens,
                expected_context_hash: Some(context_hash),
                expected_history_watermark: Some(history_watermark),
                history_consent,
            })
            .await;

        match start_result {
            Ok(started) => {
                return watch_started_chat_run(
                    control,
                    &recovery_config,
                    started.run.run_id,
                    started.created,
                    &model,
                    &base_url,
                )
                .await;
            }
            Err(ClientError::Rpc(error)) if error.code == HISTORY_CONSENT_REQUIRED => {
                if attempt == 0 {
                    continue;
                }
                return Err(ClientError::Rpc(error));
            }
            Err(error @ ClientError::Rpc(_)) => return Err(error),
            Err(other) => {
                eprintln!(
                    "auqaflow chat: submission interrupted ({other}); checking admitted request key without resubmitting"
                );
                return recover_interrupted_submit(control, &recovery_config, other).await;
            }
        }
    }

    Err(ClientError::InvalidConfiguration(
        "conversation submission failed after bounded consent retry".to_owned(),
    ))
}

async fn recover_interrupted_submit(
    control: &mut DaemonClient,
    config: &ChatTurnConfig,
    original_error: ClientError,
) -> Result<ExitCode, ClientError> {
    let mut fresh = match DaemonClient::connect_or_start(&config.options).await {
        Ok(client) => client,
        Err(reconnect_error) => {
            print_manual_recovery(config);
            return Err(reconnect_error);
        }
    };

    let lookup = fresh
        .chat_turn_lookup(ChatTurnLookupParams {
            session_id: config.session_id.clone(),
            request_key: config.request_key.clone(),
            expected_store_identity: fresh.expected_store_identity().to_owned(),
        })
        .await;
    if let Ok(result) = lookup
        && let Some(info) = result.turn
    {
        // Never replace known attempted selection preconditions with a competing run's values.
        // Deliberate replay supplies original flags or falls back to lookup values in run_chat_turn.
        let base_url = config
            .expected_base_url
            .clone()
            .unwrap_or_else(|| info.expected_base_url.clone());
        let rev = config
            .expected_revision
            .clone()
            .unwrap_or_else(|| info.expected_profile_revision.clone());
        let start = fresh
            .chat_turn_start(ChatTurnStartParams {
                session_id: config.session_id.clone(),
                request_key: config.request_key.clone(),
                prompt: config.prompt.clone(),
                profile_id: config.profile_id.clone(),
                expected_base_url: base_url.clone(),
                expected_profile_revision: rev.clone(),
                expected_store_identity: fresh.expected_store_identity().to_owned(),
                max_output_tokens: config.max_output_tokens,
                max_context_bytes: config.max_context_bytes,
                max_context_turns: config.max_context_turns,
                max_estimated_tokens: config.max_estimated_tokens,
                expected_context_hash: None,
                expected_history_watermark: None,
                history_consent: None,
            })
            .await;
        match start {
            Ok(started) => {
                eprintln!(
                    "auqaflow chat: verified admitted run {} by request_key {}; resuming watch (no model resubmission)",
                    started.run.run_id, config.request_key
                );
                *control = fresh;
                let (model, sel_base) = started
                    .run
                    .selection
                    .as_ref()
                    .map(|s| (s.model.clone(), s.base_url.clone()))
                    .unwrap_or_else(|| (String::new(), base_url));
                emit_context_summary(
                    config,
                    ContextSummaryMeta {
                        profile_id: &config.profile_id,
                        model: &model,
                        base_url: &sel_base,
                        destination_changed: false,
                        requires_consent: false,
                        replayed: true,
                    },
                    &started.context,
                );
                return watch_started_chat_run(
                    control,
                    config,
                    started.run.run_id,
                    started.created,
                    &model,
                    &sel_base,
                )
                .await;
            }
            Err(error) => {
                eprintln!(
                    "auqaflow chat: admitted request_key matched but exact intent verification failed: {error}"
                );
                print_manual_recovery(config);
                return Err(error);
            }
        }
    }

    eprintln!(
        "auqaflow chat: original submission error was {original_error}; admitted run not found by exact lookup"
    );
    print_manual_recovery(config);
    Err(ClientError::InvalidConfiguration(
        "conversation submission outcome unknown; automatic resubmission suppressed".to_owned(),
    ))
}

fn ps_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn print_manual_recovery(config: &ChatTurnConfig) {
    let mut route = format!("--endpoint {}", ps_quote(&config.options.endpoint));
    if let Some(dir) = &config.options.data_dir {
        route.push_str(&format!(" --data-dir {}", ps_quote(&dir.to_string_lossy())));
    }
    let mut selection = String::new();
    if let Some(base) = &config.expected_base_url {
        selection.push_str(&format!(" --expected-base-url {}", ps_quote(base)));
    }
    if let Some(rev) = &config.expected_revision {
        selection.push_str(&format!(" --expected-revision {}", ps_quote(rev)));
    }
    if let Some(max_out) = config.max_output_tokens {
        selection.push_str(&format!(" --max-output-tokens {max_out}"));
    }
    if let Some(v) = config.max_context_bytes {
        selection.push_str(&format!(" --max-context-bytes {v}"));
    }
    if let Some(v) = config.max_context_turns {
        selection.push_str(&format!(" --max-context-turns {v}"));
    }
    if let Some(v) = config.max_estimated_tokens {
        selection.push_str(&format!(" --max-estimated-tokens {v}"));
    }
    eprintln!(
        "auqaflow chat: inspect with `auqaflow session get --session-id {} {}` and `auqaflow run output --run-id <run_id> {}`. If truly not admitted, retry manually with identical command: `auqaflow chat --session-id {} --profile-id {} --prompt {} --request-key {}{} {}` (backend idempotency prevents duplicate runs).",
        ps_quote(&config.session_id),
        route,
        route,
        ps_quote(&config.session_id),
        ps_quote(&config.profile_id),
        ps_quote(&config.prompt),
        ps_quote(&config.request_key),
        selection,
        route
    );
}

async fn recover_after_watch_error(
    control: &mut DaemonClient,
    config: &ChatTurnConfig,
    watch_error: ClientError,
) -> Result<ExitCode, ClientError> {
    let run_id = find_run_id_for_key(control, config).await;
    if let Ok(mut fresh) = DaemonClient::connect_or_start(&config.options).await
        && let Some(id) = run_id.clone()
        && let Ok(detail) = fresh
            .run_get(RunGetParams {
                run_id: id.clone(),
                messages_offset: None,
            })
            .await
        && state_is_terminal(detail.run.state)
    {
        eprintln!(
            "auqaflow chat: watch interrupted; recovered terminal snapshot from durable store (full text via `auqaflow run output --run-id {id}`)"
        );
        *control = fresh;
        return emit_terminal_summary(&detail.run, config.json);
    }
    if let Some(id) = run_id {
        eprintln!(
            "auqaflow chat: watch interrupted; resume read-only with `auqaflow run watch --run-id {id} --after-seq 0 --endpoint {}` or read text with `auqaflow run output --run-id {id}` (model request is not resent)",
            config.options.endpoint
        );
    }
    Err(watch_error)
}

async fn find_run_id_for_key(
    control: &mut DaemonClient,
    config: &ChatTurnConfig,
) -> Option<String> {
    let page = control
        .session_get(SessionGetParams {
            session_id: config.session_id.clone(),
            runs_offset: None,
            messages_offset: Some(0),
        })
        .await
        .ok()?;
    page.runs
        .into_iter()
        .find(|r| r.request_key == config.request_key)
        .map(|r| r.run_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::timeout;

    struct TestTempDir(PathBuf);
    impl TestTempDir {
        fn new() -> Self {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            let path =
                std::env::temp_dir().join(format!("aq007-cli-unit-{}-{nanos}", std::process::id()));
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }
    impl Drop for TestTempDir {
        fn drop(&mut self) {
            for _ in 0..25 {
                if std::fs::remove_dir_all(&self.0).is_ok() || !self.0.exists() {
                    return;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }

    fn synthetic_reset_error() -> ClientError {
        ClientError::Io(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "synthetic connection reset",
        ))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn reviewer_interrupted_submission_cannot_substitute_other_revision() {
        let tmp = TestTempDir::new();
        let data_dir = tmp.0.join("data");
        let ws_dir = tmp.0.join("ws");
        std::fs::create_dir_all(&ws_dir).unwrap();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let endpoint = format!("aq007-cli-rec-{}-{nanos}", std::process::id());
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(auqaflow_daemon::run_until(
            auqaflow_daemon::DaemonConfig {
                endpoint: endpoint.clone(),
                idle_grace: Duration::from_secs(60),
                data_dir: Some(data_dir.clone()),
                vault: Some(std::sync::Arc::new(
                    auqaflow_application::InMemoryCredentialVault::new(),
                )),
                provider_registry: None,
                ..Default::default()
            },
            async move {
                let _ = stop_rx.await;
            },
        ));

        let options = ClientOptions {
            endpoint: endpoint.clone(),
            daemon_path: std::env::current_exe().unwrap(),
            data_dir: Some(data_dir.clone()),
            startup_timeout: Duration::from_secs(15),
            request_timeout: Duration::from_secs(15),
            idle_grace: Duration::from_secs(60),
            ..ClientOptions::default()
        };
        let mut client = timeout_client_connect(&options).await;
        let store_id = client.expected_store_identity().to_owned();
        let ws = client
            .workspace_open(WorkspaceOpenParams {
                path: ws_dir.to_string_lossy().into_owned(),
            })
            .await
            .unwrap();
        let session_id = client
            .session_create(SessionCreateParams {
                workspace_id: ws.workspace_id,
                title: Some("recovery".to_owned()),
            })
            .await
            .unwrap()
            .session_id;

        let base1 = "http://127.0.0.1:19481".to_owned();
        let base2 = "http://127.0.0.1:19482".to_owned();
        let p1 = client
            .profile_import(ProfileImportParams {
                json: json!({
                    "format": "auqaflow.profile/1",
                    "id": "cli-recovery-p",
                    "protocol": "mock",
                    "base_url": base1,
                    "model": "mock-model",
                    "timeout_ms": 8000,
                    "capabilities": {"streaming": true, "usage": true}
                })
                .to_string(),
                on_duplicate: None,
                expected_store_identity: store_id.clone(),
            })
            .await
            .unwrap()
            .profile;
        let rev1 = p1.revision.clone();

        let p2 = client
            .profile_update(auqaflow_protocol::ProfileUpdateParams {
                id: p1.id.clone(),
                protocol: None,
                base_url: Some(base2.clone()),
                model: None,
                timeout_ms: None,
                capabilities: None,
                expected_store_identity: store_id.clone(),
            })
            .await
            .unwrap()
            .profile;
        assert_ne!(p2.revision, rev1);

        // Competing run admitted with same key/prompt/budgets under the new endpoint and revision.
        let competing = client
            .chat_turn_start(ChatTurnStartParams {
                session_id: session_id.clone(),
                request_key: "shared-recovery-key".to_owned(),
                prompt: "same prompt".to_owned(),
                profile_id: p1.id.clone(),
                expected_base_url: base2.clone(),
                expected_profile_revision: p2.revision.clone(),
                expected_store_identity: store_id.clone(),
                max_output_tokens: None,
                max_context_bytes: None,
                max_context_turns: None,
                max_estimated_tokens: None,
                expected_context_hash: None,
                expected_history_watermark: None,
                history_consent: None,
            })
            .await
            .unwrap();
        let competing_run_id = competing.run.run_id.clone();
        timeout(Duration::from_secs(10), async {
            loop {
                let detail = client
                    .run_get(RunGetParams {
                        run_id: competing_run_id.clone(),
                        messages_offset: Some(0),
                    })
                    .await
                    .unwrap();
                if state_is_terminal(detail.run.state) {
                    assert_eq!(detail.run.state, RunStateWire::Succeeded);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();

        let base_cfg = ChatTurnConfig {
            options: options.clone(),
            session_id: session_id.clone(),
            profile_id: p1.id.clone(),
            prompt: "same prompt".to_owned(),
            request_key: "shared-recovery-key".to_owned(),
            max_output_tokens: None,
            max_context_bytes: None,
            max_context_turns: None,
            max_estimated_tokens: None,
            expected_base_url: Some(base1.clone()),
            expected_revision: Some(rev1.clone()),
            yes_history: false,
            json: true,
        };

        // Conflicting original selection: recovery must NOT substitute the competing run's
        // endpoint/revision; it returns conflict and leaves the competing run untouched.
        let err = recover_interrupted_submit(&mut client, &base_cfg, synthetic_reset_error())
            .await
            .unwrap_err();
        assert!(
            matches!(err, ClientError::Rpc(ref e) if e.code == -32005),
            "expected -32005 conflict, got {err:?}"
        );

        // Identical-intent positive recovery resumes watch on the admitted run and exits 0.
        let cfg_ok = ChatTurnConfig {
            expected_base_url: Some(base2.clone()),
            expected_revision: Some(p2.revision.clone()),
            ..base_cfg.clone()
        };
        let code = recover_interrupted_submit(&mut client, &cfg_ok, synthetic_reset_error())
            .await
            .unwrap();
        assert_eq!(code, ExitCode::SUCCESS);

        // Different max_output_tokens intent is also rejected without watching another run.
        let mut cfg_out_changed = cfg_ok.clone();
        cfg_out_changed.max_output_tokens = Some(64);
        assert!(
            recover_interrupted_submit(&mut client, &cfg_out_changed, synthetic_reset_error())
                .await
                .is_err()
        );

        // Missing admitted key: no automatic model resubmission.
        let mut cfg_missing = base_cfg.clone();
        cfg_missing.request_key = "never-admitted-key".to_owned();
        assert!(
            recover_interrupted_submit(&mut client, &cfg_missing, synthetic_reset_error())
                .await
                .is_err()
        );
        let detail = client
            .session_get(SessionGetParams {
                session_id: session_id.clone(),
                runs_offset: None,
                messages_offset: Some(0),
            })
            .await
            .unwrap();
        assert_eq!(detail.runs.len(), 1, "recovery never admitted another run");
        assert_eq!(detail.runs[0].run_id, competing_run_id);

        client.close().await;
        let _ = stop_tx.send(());
        timeout(Duration::from_secs(20), server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    async fn timeout_client_connect(options: &ClientOptions) -> DaemonClient {
        timeout(Duration::from_secs(15), async {
            loop {
                if let Ok(client) = DaemonClient::connect_existing(options).await {
                    break client;
                }
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        })
        .await
        .expect("in-process daemon accepts named pipe client")
    }
}
