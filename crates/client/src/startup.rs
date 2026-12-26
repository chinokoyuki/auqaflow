use std::path::{Path, PathBuf};
use std::time::Duration;

use auqaflow_platform::{
    canonical_store_dir, current_logon_session, default_data_dir, open_pipe_client, pipe_name,
    store_identity, verify_pipe_server_peer,
};
use auqaflow_protocol::{
    CAP_CHAT, CAP_CREDENTIAL, CAP_PROFILE, CAP_RUN_STREAM, CHAT_CONTEXT_PREVIEW_METHOD,
    CHAT_HISTORY_METHOD, CHAT_TURN_LOOKUP_METHOD, CHAT_TURN_START_METHOD, CREDENTIAL_CLEAR_METHOD,
    CREDENTIAL_SET_METHOD, ChatContextPreviewParams, ChatContextPreviewResult, ChatHistoryParams,
    ChatHistoryResult, ChatTurnLookupParams, ChatTurnLookupResult, ChatTurnStartParams,
    ChatTurnStartResult, CredentialClearParams, CredentialClearResult, CredentialSetParams,
    CredentialSetResult, HealthResult, INITIALIZE_METHOD, InitializeParams, InitializeResult,
    MAX_FRAME_BYTES, PROFILE_DELETE_METHOD, PROFILE_IMPORT_METHOD, PROFILE_LIST_METHOD,
    PROFILE_UPDATE_METHOD, PROTOCOL_VERSION_1_4, ProfileDeleteParams, ProfileDeleteResult,
    ProfileImportParams, ProfileImportResult, ProfileListParams, ProfileListResult,
    ProfileUpdateParams, ProfileUpdateResult, RUN_CANCEL_METHOD, RUN_GET_METHOD, RUN_OUTPUT_METHOD,
    RUN_START_METHOD, RUN_STREAM_START_METHOD, RUN_SUBSCRIBE_METHOD, RunCancelParams,
    RunCancelResult, RunGetParams, RunGetResult, RunOutputParams, RunOutputResult, RunStartParams,
    RunStartResult, RunStreamStartParams, RunStreamStartResult, RunSubscribeParams,
    RunSubscribeResult, SESSION_CREATE_METHOD, SESSION_GET_METHOD, SESSION_LIST_METHOD,
    SessionCreateParams, SessionGetParams, SessionGetResult, SessionInfo, SessionListParams,
    SessionListResult, WORKSPACE_OPEN_METHOD, WorkspaceInfo, WorkspaceOpenParams,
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
    pub data_dir: Option<PathBuf>,
    pub excluded_env_vars: Vec<String>,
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
            data_dir: None,
            excluded_env_vars: Vec::new(),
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
    expected_store_identity: String,
}

impl DaemonClient {
    pub async fn connect_or_start(options: &ClientOptions) -> Result<Self, ClientError> {
        connect(options, true).await
    }

    pub async fn connect_existing(options: &ClientOptions) -> Result<Self, ClientError> {
        connect(options, false).await
    }

    pub fn expected_store_identity(&self) -> &str {
        &self.expected_store_identity
    }

    pub fn server_store_identity(&self) -> Option<&str> {
        self.initialize.store_identity.as_deref()
    }

    pub fn store_identity_verified(&self) -> bool {
        self.initialize.protocol_version.minor >= 2
            && self.initialize.store_identity.as_deref()
                == Some(self.expected_store_identity.as_str())
    }

    pub async fn health(&mut self) -> Result<HealthResult, ClientError> {
        self.connection.call("health", Some(json!({}))).await
    }

    pub async fn close(self) {
        self.connection.close().await;
    }

    pub async fn workspace_open(
        &mut self,
        params: WorkspaceOpenParams,
    ) -> Result<WorkspaceInfo, ClientError> {
        self.connection
            .call(
                WORKSPACE_OPEN_METHOD,
                Some(serde_json::to_value(params).map_err(ClientError::Encode)?),
            )
            .await
    }

    pub async fn session_create(
        &mut self,
        params: SessionCreateParams,
    ) -> Result<SessionInfo, ClientError> {
        self.connection
            .call(
                SESSION_CREATE_METHOD,
                Some(serde_json::to_value(params).map_err(ClientError::Encode)?),
            )
            .await
    }

    pub async fn session_list(
        &mut self,
        params: SessionListParams,
    ) -> Result<SessionListResult, ClientError> {
        self.connection
            .call(
                SESSION_LIST_METHOD,
                Some(serde_json::to_value(params).map_err(ClientError::Encode)?),
            )
            .await
    }

    pub async fn session_get(
        &mut self,
        params: SessionGetParams,
    ) -> Result<SessionGetResult, ClientError> {
        self.connection
            .call(
                SESSION_GET_METHOD,
                Some(serde_json::to_value(params).map_err(ClientError::Encode)?),
            )
            .await
    }

    pub async fn run_start(
        &mut self,
        params: RunStartParams,
    ) -> Result<RunStartResult, ClientError> {
        self.connection
            .call(
                RUN_START_METHOD,
                Some(serde_json::to_value(params).map_err(ClientError::Encode)?),
            )
            .await
    }

    pub async fn run_get(&mut self, params: RunGetParams) -> Result<RunGetResult, ClientError> {
        self.connection
            .call(
                RUN_GET_METHOD,
                Some(serde_json::to_value(params).map_err(ClientError::Encode)?),
            )
            .await
    }

    pub async fn run_cancel(
        &mut self,
        params: RunCancelParams,
    ) -> Result<RunCancelResult, ClientError> {
        self.connection
            .call(
                RUN_CANCEL_METHOD,
                Some(serde_json::to_value(params).map_err(ClientError::Encode)?),
            )
            .await
    }

    pub async fn run_subscribe(
        &mut self,
        params: RunSubscribeParams,
    ) -> Result<RunSubscribeResult, ClientError> {
        let timeout =
            Duration::from_millis(params.max_wait_ms.unwrap_or(1_000).min(10_000) + 3_000);
        self.connection
            .call_with_timeout(
                RUN_SUBSCRIBE_METHOD,
                Some(serde_json::to_value(params).map_err(ClientError::Encode)?),
                timeout,
            )
            .await
    }

    pub async fn profile_import(
        &mut self,
        params: ProfileImportParams,
    ) -> Result<ProfileImportResult, ClientError> {
        self.verify_store_channel(CAP_PROFILE)?;
        self.connection
            .call(
                PROFILE_IMPORT_METHOD,
                Some(serde_json::to_value(params).map_err(ClientError::Encode)?),
            )
            .await
    }

    pub async fn profile_list(
        &mut self,
        params: ProfileListParams,
    ) -> Result<ProfileListResult, ClientError> {
        self.verify_store_channel(CAP_PROFILE)?;
        self.connection
            .call(
                PROFILE_LIST_METHOD,
                Some(serde_json::to_value(params).map_err(ClientError::Encode)?),
            )
            .await
    }

    pub async fn profile_update(
        &mut self,
        params: ProfileUpdateParams,
    ) -> Result<ProfileUpdateResult, ClientError> {
        self.verify_store_channel(CAP_PROFILE)?;
        self.connection
            .call(
                PROFILE_UPDATE_METHOD,
                Some(serde_json::to_value(params).map_err(ClientError::Encode)?),
            )
            .await
    }

    pub async fn profile_delete(
        &mut self,
        params: ProfileDeleteParams,
    ) -> Result<ProfileDeleteResult, ClientError> {
        self.verify_store_channel(CAP_PROFILE)?;
        self.connection
            .call(
                PROFILE_DELETE_METHOD,
                Some(serde_json::to_value(params).map_err(ClientError::Encode)?),
            )
            .await
    }

    pub async fn credential_set(
        &mut self,
        params: CredentialSetParams,
    ) -> Result<CredentialSetResult, ClientError> {
        self.verify_store_channel(CAP_CREDENTIAL)?;
        self.connection
            .call(
                CREDENTIAL_SET_METHOD,
                Some(serde_json::to_value(params).map_err(ClientError::Encode)?),
            )
            .await
    }

    pub async fn credential_clear(
        &mut self,
        params: CredentialClearParams,
    ) -> Result<CredentialClearResult, ClientError> {
        self.verify_store_channel(CAP_CREDENTIAL)?;
        self.connection
            .call(
                CREDENTIAL_CLEAR_METHOD,
                Some(serde_json::to_value(params).map_err(ClientError::Encode)?),
            )
            .await
    }

    pub async fn run_stream_start(
        &mut self,
        params: RunStreamStartParams,
    ) -> Result<RunStreamStartResult, ClientError> {
        self.verify_store_channel(CAP_RUN_STREAM)?;
        self.connection
            .call(
                RUN_STREAM_START_METHOD,
                Some(serde_json::to_value(params).map_err(ClientError::Encode)?),
            )
            .await
    }

    pub async fn run_output(
        &mut self,
        params: RunOutputParams,
    ) -> Result<RunOutputResult, ClientError> {
        self.verify_store_channel(CAP_RUN_STREAM)?;
        self.connection
            .call(
                RUN_OUTPUT_METHOD,
                Some(serde_json::to_value(params).map_err(ClientError::Encode)?),
            )
            .await
    }

    pub async fn chat_context_preview(
        &mut self,
        params: ChatContextPreviewParams,
    ) -> Result<ChatContextPreviewResult, ClientError> {
        self.verify_store_channel(CAP_CHAT)?;
        self.connection
            .call(
                CHAT_CONTEXT_PREVIEW_METHOD,
                Some(serde_json::to_value(params).map_err(ClientError::Encode)?),
            )
            .await
    }

    pub async fn chat_turn_start(
        &mut self,
        params: ChatTurnStartParams,
    ) -> Result<ChatTurnStartResult, ClientError> {
        self.verify_store_channel(CAP_CHAT)?;
        self.connection
            .call(
                CHAT_TURN_START_METHOD,
                Some(serde_json::to_value(params).map_err(ClientError::Encode)?),
            )
            .await
    }

    pub async fn chat_turn_lookup(
        &mut self,
        params: ChatTurnLookupParams,
    ) -> Result<ChatTurnLookupResult, ClientError> {
        self.verify_store_channel(CAP_CHAT)?;
        self.connection
            .call(
                CHAT_TURN_LOOKUP_METHOD,
                Some(serde_json::to_value(params).map_err(ClientError::Encode)?),
            )
            .await
    }

    pub async fn chat_history(
        &mut self,
        params: ChatHistoryParams,
    ) -> Result<ChatHistoryResult, ClientError> {
        self.verify_store_channel(CAP_CHAT)?;
        self.connection
            .call(
                CHAT_HISTORY_METHOD,
                Some(serde_json::to_value(params).map_err(ClientError::Encode)?),
            )
            .await
    }

    fn verify_store_channel(&self, required_capability: &str) -> Result<(), ClientError> {
        if !self.store_identity_verified() {
            return Err(ClientError::StoreIdentityMismatch {
                expected: self.expected_store_identity.clone(),
                actual: self.initialize.store_identity.clone(),
            });
        }
        if !self
            .initialize
            .capabilities
            .iter()
            .any(|cap| cap == required_capability)
        {
            return Err(ClientError::InvalidConfiguration(format!(
                "daemon did not negotiate capability {required_capability} for this protocol version"
            )));
        }
        Ok(())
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

        let raw_data_dir = match &options.data_dir {
            Some(dir) => dir.clone(),
            None => default_data_dir().map_err(ClientError::Io)?,
        };
        let canonical_data_dir =
            tokio::task::spawn_blocking(move || canonical_store_dir(&raw_data_dir))
                .await
                .map_err(|error| ClientError::Io(std::io::Error::other(error.to_string())))?
                .map_err(|error| {
                    ClientError::InvalidConfiguration(format!(
                        "data directory cannot be canonicalized: {error}"
                    ))
                })?;

        let logon = tokio::task::spawn_blocking(current_logon_session)
            .await
            .map_err(|error| ClientError::Io(std::io::Error::other(error.to_string())))??;
        let expected_store_identity = {
            let dir_for_key = canonical_data_dir.clone();
            tokio::task::spawn_blocking(move || store_identity(&dir_for_key))
                .await
                .map_err(|error| ClientError::Io(std::io::Error::other(error.to_string())))??
        };
        let pipe = pipe_name(&options.endpoint, logon.luid, &canonical_data_dir);
        connect_loop(
            options,
            allow_spawn,
            &pipe,
            &canonical_daemon,
            logon.luid,
            &canonical_data_dir,
            &expected_store_identity,
        )
        .await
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
    canonical_data_dir: &Path,
    expected_store_identity: &str,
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
                            protocol_version: PROTOCOL_VERSION_1_4,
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
                                    expected_store_identity: expected_store_identity.to_owned(),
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
                    spawn_daemon(options, canonical_daemon, canonical_data_dir).await?;
                }
            }
        }

        tokio::time::sleep(Duration::from_millis(40)).await;
    }
}

async fn spawn_daemon(
    options: &ClientOptions,
    canonical_daemon: &Path,
    canonical_data_dir: &Path,
) -> Result<(), ClientError> {
    let args = vec![
        "--endpoint".to_owned(),
        options.endpoint.clone(),
        "--idle-grace-ms".to_owned(),
        options.idle_grace.as_millis().max(1).to_string(),
        "--incomplete-frame-timeout-ms".to_owned(),
        options.incomplete_frame_timeout_ms.to_string(),
        "--data-dir".to_owned(),
        canonical_data_dir.to_string_lossy().into_owned(),
    ];
    let daemon_path = canonical_daemon.to_path_buf();
    let excluded_env_vars = options.excluded_env_vars.clone();
    tokio::task::spawn_blocking(move || {
        auqaflow_platform::spawn_detached_process_scoped_env(
            &daemon_path,
            &args,
            &excluded_env_vars,
        )
        .map(|_pid| ())
        .map_err(ClientError::Io)
    })
    .await
    .map_err(|error| ClientError::Io(std::io::Error::other(error.to_string())))?
}
