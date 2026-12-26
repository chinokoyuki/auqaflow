use std::io::{Read as _, Write as _};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use auqaflow_client::{ClientError, ClientOptions, DaemonClient, default_daemon_path};
use auqaflow_platform::{is_stdin_console, read_masked_line};
use auqaflow_protocol::{
    CredentialClearParams, CredentialSetParams, ModelCapabilitiesPatch, ProfileDeleteParams,
    ProfileImportParams, ProfileListParams, ProfileUpdateParams, RunCancelParams, RunGetParams,
    RunInfo, RunOutputParams, RunStartParams, RunStateWire, RunStreamStartParams,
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
