use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use auqaflow_daemon::{DaemonConfig, DaemonError, run_until};
use clap::Parser;

#[derive(Debug, Parser)]
#[command(name = "auqaflowd", about = "auqaflow local RPC daemon")]
struct Args {
    #[arg(long, default_value = "default")]
    endpoint: String,

    #[arg(long, default_value_t = 10_000)]
    idle_grace_ms: u64,

    #[arg(long, default_value_t = 5_000)]
    incomplete_frame_timeout_ms: u64,

    #[arg(long)]
    data_dir: Option<PathBuf>,
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> ExitCode {
    let args = Args::parse();
    let config = DaemonConfig {
        endpoint: args.endpoint,
        idle_grace: Duration::from_millis(args.idle_grace_ms),
        incomplete_frame_timeout: Duration::from_millis(args.incomplete_frame_timeout_ms),
        data_dir: args.data_dir,
        ..DaemonConfig::default()
    };

    match run_until(config, async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await
    {
        Ok(()) => ExitCode::SUCCESS,
        Err(DaemonError::AlreadyRunning) => {
            eprintln!("auqaflowd: another daemon instance is already serving this endpoint");
            ExitCode::from(auqaflow_daemon::EXIT_ALREADY_RUNNING as u8)
        }
        Err(DaemonError::StoreLocked) => {
            eprintln!("auqaflowd: data directory is already supervised by another live daemon");
            ExitCode::from(auqaflow_daemon::EXIT_STORE_LOCKED as u8)
        }
        Err(error) => {
            eprintln!("auqaflowd: fatal error: {error}");
            ExitCode::FAILURE
        }
    }
}
