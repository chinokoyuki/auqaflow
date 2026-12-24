use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use auqaflow_client::{ClientError, ClientOptions, DaemonClient, default_daemon_path};
use auqaflow_protocol::{
    RunCancelParams, RunGetParams, RunStartParams, RunSubscribeParams, SessionCreateParams,
    SessionGetParams, SessionListParams, WorkspaceOpenParams,
};
use clap::{Args, Parser, Subcommand};
use serde::Serialize;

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
    Get(RunGetArgs),
    Cancel(RunCancelArgs),
    Subscribe(RunSubscribeArgs),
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
    let options = options_for(conn);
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
        _ => 1,
    }
}
