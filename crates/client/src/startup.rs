use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use auqaflow_platform::{
    current_logon_session, open_pipe_client, pipe_name, verify_pipe_server_peer,
};
use auqaflow_protocol::{
    HealthResult, INITIALIZE_METHOD, InitializeParams, InitializeResult, MAX_FRAME_BYTES,
    PROTOCOL_VERSION_1_0,
};
use serde_json::json;

use crate::{ClientError, RpcConnection};

#[derive(Debug, Clone)]
pub struct ClientOptions {
    pub endpoint: String,
    pub daemon_path: PathBuf,
    pub startup_timeout: Duration,
    pub request_timeout: Duration,
    pub idle_grace: Duration,
    pub incomplete_frame_timeout_ms: u64,
    pub max_spawn_attempts: u32,
}

impl Default for ClientOptions {
    fn default() -> Self {
        Self {
            endpoint: "default".to_owned(),
            daemon_path: default_daemon_path(),
            startup_timeout: Duration::from_secs(15),
            request_timeout: Duration::from_secs(5),
            idle_grace: Duration::from_secs(10),
            incomplete_frame_timeout_ms: 5_000,
            max_spawn_attempts: 4,
        }
    }
}

pub fn default_daemon_path() -> PathBuf {
    std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(|dir| dir.to_path_buf()))
        .unwrap_or_else(|| PathBuf::from("."))
        .join("auqaflowd.exe")
}

pub struct DaemonClient {
    connection: RpcConnection,
    pub initialize: InitializeResult,
    pub server_pid: u32,
    pub pipe_name: String,
}

impl DaemonClient {
    pub async fn connect_or_start(options: &ClientOptions) -> Result<Self, ClientError> {
        connect(options, true).await
    }

    pub async fn connect_existing(options: &ClientOptions) -> Result<Self, ClientError> {
        connect(options, false).await
    }

    pub async fn health(&mut self) -> Result<HealthResult, ClientError> {
        self.connection.call("health", Some(json!({}))).await
    }

    pub async fn close(self) {
        self.connection.close().await;
    }
}

async fn connect(options: &ClientOptions, allow_spawn: bool) -> Result<DaemonClient, ClientError> {
    if options.endpoint.is_empty() {
        return Err(ClientError::InvalidConfiguration(
            "endpoint must not be empty".to_owned(),
        ));
    }

    let startup_timeout = options.startup_timeout.max(Duration::from_millis(50));

    let inner = async {
        let daemon_path = options.daemon_path.clone();
        let display_path = daemon_path.display().to_string();
        let canonical_daemon = tokio::task::spawn_blocking(move || daemon_path.canonicalize())
            .await
            .map_err(|error| ClientError::Io(std::io::Error::other(error.to_string())))?
            .map_err(|error| {
                ClientError::InvalidConfiguration(format!(
                    "expected daemon executable {display_path} is not accessible: {error}"
                ))
            })?;

        let logon = tokio::task::spawn_blocking(current_logon_session)
            .await
            .map_err(|error| ClientError::Io(std::io::Error::other(error.to_string())))??;
        let pipe = pipe_name(&options.endpoint, logon.luid);
        connect_loop(options, allow_spawn, &pipe, &canonical_daemon, logon.luid).await
    };

    match tokio::time::timeout(startup_timeout, inner).await {
        Ok(result) => result,
        Err(_) => Err(ClientError::StartupTimeout {
            timeout_ms: startup_timeout.as_millis() as u64,
            detail: format!(
                "no compatible daemon answered on endpoint {}",
                options.endpoint
            ),
        }),
    }
}

async fn connect_loop(
    options: &ClientOptions,
    allow_spawn: bool,
    pipe: &str,
    canonical_daemon: &Path,
    expected_luid: u64,
) -> Result<DaemonClient, ClientError> {
    let mut spawn_attempts = 0u32;

    loop {
        match open_pipe_client(pipe) {
            Ok(stream) => {
                match verify_pipe_server_peer(&stream, expected_luid, canonical_daemon).await {
                    Ok(server_pid) => {
                        let handshake_timeout = options
                            .request_timeout
                            .min(Duration::from_millis(3_000))
                            .max(Duration::from_millis(100));
                        let mut connection =
                            RpcConnection::new(stream, MAX_FRAME_BYTES, handshake_timeout);
                        let params = InitializeParams {
                            protocol_version: PROTOCOL_VERSION_1_0,
                            client_name: format!("auqaflow-client-{}", env!("CARGO_PKG_VERSION")),
                            capabilities: None,
                        };
                        let init_value =
                            serde_json::to_value(&params).map_err(ClientError::Encode)?;
                        match connection
                            .call::<InitializeResult>(INITIALIZE_METHOD, Some(init_value))
                            .await
                        {
                            Ok(init) => {
                                return Ok(DaemonClient {
                                    connection,
                                    initialize: init,
                                    server_pid,
                                    pipe_name: pipe.to_owned(),
                                });
                            }
                            Err(ClientError::Rpc(error)) => {
                                return Err(ClientError::Rpc(error));
                            }
                            Err(error) => {
                                if !matches!(error, ClientError::Timeout(_)) {
                                    return Err(error);
                                }
                            }
                        }
                    }
                    Err(peer_error) => {
                        return Err(ClientError::PeerRejected(peer_error.to_string()));
                    }
                }
            }
            Err(open_error) => {
                let code = open_error.raw_os_error();
                let retryable = code == Some(2)
                    || code == Some(231)
                    || open_error.kind() == std::io::ErrorKind::NotFound;
                if !retryable {
                    return Err(ClientError::Io(open_error));
                }
                if allow_spawn && spawn_attempts < options.max_spawn_attempts {
                    spawn_attempts += 1;
                    spawn_daemon(options, canonical_daemon).await?;
                }
            }
        }

        tokio::time::sleep(Duration::from_millis(40)).await;
    }
}

async fn spawn_daemon(options: &ClientOptions, canonical_daemon: &Path) -> Result<(), ClientError> {
    let mut command = std::process::Command::new(canonical_daemon);
    command
        .arg("--endpoint")
        .arg(&options.endpoint)
        .arg("--idle-grace-ms")
        .arg(options.idle_grace.as_millis().max(1).to_string())
        .arg("--incomplete-frame-timeout-ms")
        .arg(options.incomplete_frame_timeout_ms.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());

    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        command.creation_flags(CREATE_NO_WINDOW);
    }

    tokio::task::spawn_blocking(move || {
        let child = command.spawn().map_err(ClientError::Io)?;
        drop(child);
        Ok(())
    })
    .await
    .map_err(|error| ClientError::Io(std::io::Error::other(error.to_string())))?
}
