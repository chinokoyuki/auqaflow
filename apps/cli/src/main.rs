use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use auqaflow_client::{ClientError, ClientOptions, DaemonClient, default_daemon_path};
use clap::{Args, Parser, Subcommand};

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
}

#[derive(Debug, Args)]
struct HealthArgs {
    #[arg(long, default_value = "default")]
    endpoint: String,

    #[arg(long)]
    daemon_path: Option<PathBuf>,

    #[arg(long, default_value_t = 15_000)]
    startup_timeout_ms: u64,

    #[arg(long, default_value_t = 10_000)]
    idle_grace_ms: u64,

    #[arg(long)]
    no_start: bool,

    #[arg(long)]
    json: bool,
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    match cli.command {
        Command::Health(args) => run_health(args).await,
    }
}

async fn run_health(args: HealthArgs) -> ExitCode {
    let options = ClientOptions {
        endpoint: args.endpoint,
        daemon_path: args.daemon_path.unwrap_or_else(default_daemon_path),
        startup_timeout: Duration::from_millis(args.startup_timeout_ms.max(1)),
        idle_grace: Duration::from_millis(args.idle_grace_ms.max(1)),
        ..ClientOptions::default()
    };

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
                    match serde_json::to_string_pretty(&health) {
                        Ok(text) => println!("{text}"),
                        Err(error) => {
                            eprintln!("auqaflow health: failed to format output: {error}");
                            return ExitCode::from(1);
                        }
                    }
                } else {
                    let status_text = match health.status {
                        auqaflow_protocol::HealthStatus::Ok => "ok",
                    };
                    println!("status: {status_text}");
                    println!("instance_id: {}", health.instance_id);
                    println!("process_id: {}", health.process_id);
                    println!(
                        "protocol_version: {}.{}",
                        health.protocol_version.major, health.protocol_version.minor
                    );
                    println!("active_connections: {}", health.active_connections);
                    println!("uptime_ms: {}", health.uptime_ms);
                }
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
