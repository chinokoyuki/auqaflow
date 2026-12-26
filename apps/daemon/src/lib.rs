mod dispatch;

use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use auqaflow_application::{ProfileService, RunService};
use auqaflow_core::{CredentialStore, StorageError};
use auqaflow_platform::{
    PipeSecurity, WindowsCredentialVault, canonical_store_dir, create_pipe_server,
    current_logon_session, default_data_dir, pipe_name, store_identity, verify_pipe_client_peer,
};
use auqaflow_protocol::{
    FrameDecoder, HEALTH_METHOD, INITIALIZE_METHOD, INVALID_REQUEST, MAX_FRAME_BYTES,
    ProtocolLimits, ProtocolSession, RpcErrorObject, RpcRequest, RpcResponse, ServerIdentity,
    encode_frame,
};
use auqaflow_providers::{MockProvider, ProviderRegistry};
use auqaflow_storage::SqliteStore;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::windows::named_pipe::NamedPipeServer;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;

pub const EXIT_ALREADY_RUNNING: i32 = 10;
pub const EXIT_STORE_LOCKED: i32 = 11;

const DUPLICATE_INSTANCE_ERRORS: [i32; 3] = [5, 183, 231];

static INSTANCE_COUNTER: AtomicU64 = AtomicU64::new(1);

#[derive(Clone)]
pub struct DaemonConfig {
    pub endpoint: String,
    pub idle_grace: Duration,
    pub incomplete_frame_timeout: Duration,
    pub accept_workers: usize,
    pub data_dir: Option<PathBuf>,
    pub vault: Option<Arc<dyn CredentialStore>>,
    pub provider_registry: Option<Arc<ProviderRegistry>>,
    pub shutdown_grace: Duration,
}

impl std::fmt::Debug for DaemonConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DaemonConfig")
            .field("endpoint", &self.endpoint)
            .field("idle_grace", &self.idle_grace)
            .field("incomplete_frame_timeout", &self.incomplete_frame_timeout)
            .field("accept_workers", &self.accept_workers)
            .field("data_dir", &self.data_dir)
            .field("vault_override", &self.vault.is_some())
            .field("registry_override", &self.provider_registry.is_some())
            .field("shutdown_grace", &self.shutdown_grace)
            .finish()
    }
}

impl Default for DaemonConfig {
    fn default() -> Self {
        Self {
            endpoint: "default".to_owned(),
            idle_grace: Duration::from_secs(10),
            incomplete_frame_timeout: Duration::from_secs(5),
            accept_workers: 8,
            data_dir: None,
            vault: None,
            provider_registry: None,
            shutdown_grace: Duration::from_secs(30),
        }
    }
}

#[derive(Debug)]
pub enum DaemonError {
    AlreadyRunning,
    StoreLocked,
    Io(io::Error),
    Task(String),
}

impl std::fmt::Display for DaemonError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AlreadyRunning => f.write_str("a daemon is already serving this endpoint"),
            Self::StoreLocked => {
                f.write_str("store data directory is already owned by another live daemon")
            }
            Self::Io(error) => write!(f, "daemon I/O error: {error}"),
            Self::Task(message) => write!(f, "daemon task error: {message}"),
        }
    }
}

impl std::error::Error for DaemonError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for DaemonError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

struct LiveConnectionGuard(Arc<AtomicUsize>);

impl Drop for LiveConnectionGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

struct AbortHandlesOnDrop(Vec<tokio::task::JoinHandle<()>>);

impl Drop for AbortHandlesOnDrop {
    fn drop(&mut self) {
        for handle in &self.0 {
            handle.abort();
        }
    }
}

pub async fn run_until<F>(config: DaemonConfig, shutdown: F) -> Result<(), DaemonError>
where
    F: std::future::Future<Output = ()>,
{
    if config.endpoint.is_empty() {
        return Err(DaemonError::Task("endpoint must not be empty".to_owned()));
    }

    let started_at = Instant::now();
    let process_id = std::process::id();
    let logon = tokio::task::spawn_blocking(current_logon_session)
        .await
        .map_err(|error| DaemonError::Task(error.to_string()))??;
    let security = Arc::new(PipeSecurity::for_logon_sid(&logon.logon_sid)?);

    let data_dir_raw = match &config.data_dir {
        Some(path) => path.clone(),
        None => default_data_dir().map_err(DaemonError::Io)?,
    };
    let data_dir = tokio::task::spawn_blocking(move || canonical_store_dir(&data_dir_raw))
        .await
        .map_err(|error| DaemonError::Task(error.to_string()))?
        .map_err(DaemonError::Io)?;
    let store_key = {
        let dir_for_key = data_dir.clone();
        tokio::task::spawn_blocking(move || store_identity(&dir_for_key))
            .await
            .map_err(|error| DaemonError::Task(error.to_string()))?
            .map_err(DaemonError::Io)?
    };
    let pipe = pipe_name(&config.endpoint, logon.luid, &data_dir);
    let bootstrap = match create_pipe_server(&pipe, &security, true) {
        Ok(server) => server,
        Err(error)
            if DUPLICATE_INSTANCE_ERRORS.contains(&error.raw_os_error().unwrap_or_default()) =>
        {
            return Err(DaemonError::AlreadyRunning);
        }
        Err(error) => return Err(DaemonError::Io(error)),
    };
    let store = match SqliteStore::open(data_dir).await {
        Ok(store) => Arc::new(store),
        Err(StorageError::StoreLocked) => {
            drop(bootstrap);
            return Err(DaemonError::StoreLocked);
        }
        Err(error) => {
            drop(bootstrap);
            return Err(DaemonError::Task(error.to_string()));
        }
    };
    let vault: Arc<dyn CredentialStore> = config
        .vault
        .clone()
        .unwrap_or_else(|| Arc::new(WindowsCredentialVault::new()));
    let profile_service = Arc::new(ProfileService::new(
        Arc::clone(&store),
        vault,
        store_key.clone(),
    ));
    let service = Arc::new(
        RunService::new(
            Arc::clone(&store),
            Arc::new(MockProvider::new()),
            store.commit_watch(),
        )
        .with_profile_streaming(
            Arc::clone(&profile_service),
            config
                .provider_registry
                .clone()
                .unwrap_or_else(|| Arc::new(ProviderRegistry::builtin())),
        )
        .with_shutdown_grace(config.shutdown_grace),
    );
    service
        .recover_interrupted()
        .await
        .map_err(|error| DaemonError::Task(error.to_string()))?;
    profile_service
        .retry_vault_cleanup()
        .await
        .map_err(|error| DaemonError::Task(error.to_string()))?;

    let worker_count = config.accept_workers.clamp(2, 64);
    let (incoming_tx, mut incoming_rx) = mpsc::channel::<NamedPipeServer>(worker_count * 2);
    let mut initial_servers = Vec::with_capacity(worker_count);
    initial_servers.push(bootstrap);
    for _ in 1..worker_count {
        match create_pipe_server(&pipe, &security, false) {
            Ok(server) => initial_servers.push(server),
            Err(_) => break,
        }
    }

    let mut accept_handles = Vec::with_capacity(initial_servers.len());
    for initial in initial_servers {
        let name = pipe.clone();
        let sec = Arc::clone(&security);
        let tx = incoming_tx.clone();
        accept_handles.push(tokio::spawn(async move {
            run_accept_worker(initial, name, sec, tx).await;
        }));
    }
    drop(incoming_tx);
    let mut accept_guard = AbortHandlesOnDrop(accept_handles);

    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let counter = INSTANCE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let identity = Arc::new(ServerIdentity {
        daemon_version: env!("CARGO_PKG_VERSION").to_owned(),
        instance_id: format!("{process_id:08x}-{nanos:x}-{counter:x}"),
        process_id,
        limits: ProtocolLimits {
            max_frame_bytes: MAX_FRAME_BYTES,
            incomplete_frame_timeout_ms: config.incomplete_frame_timeout.as_millis() as u64,
        },
        store_identity: Some(store_key.clone()),
    });
    let (close_tx, close_rx) = watch::channel(false);
    let live_connections = Arc::new(AtomicUsize::new(0));
    let mut tasks: JoinSet<()> = JoinSet::new();
    let mut active_tasks = 0usize;
    let mut active_runs_rx = service.active_runs_watch();
    let mut lifecycle_rx = service.lifecycle_recovery_watch();
    let mut degraded_exit = service.is_degraded();

    tokio::pin!(shutdown);
    let idle_sleep = tokio::time::sleep(config.idle_grace);
    tokio::pin!(idle_sleep);

    loop {
        tokio::select! {
            _ = &mut shutdown => break,
            _ = &mut idle_sleep, if active_tasks == 0 && !service.has_pending_work() => {
                if active_tasks != 0 || !incoming_rx.is_empty() || service.has_pending_work() {
                    idle_sleep.as_mut().reset(tokio::time::Instant::now() + config.idle_grace);
                    continue;
                }
                break;
            }
            _ = active_runs_rx.changed() => {
                if service.is_degraded() {
                    degraded_exit = true;
                    break;
                }
                idle_sleep.as_mut().reset(tokio::time::Instant::now() + config.idle_grace);
            }
            _ = lifecycle_rx.changed() => {
                if service.is_degraded() {
                    degraded_exit = true;
                    break;
                }
            }
            incoming = incoming_rx.recv() => {
                match incoming {
                    Some(server) => {
                        let deps = ConnectionDeps {
                            identity: Arc::clone(&identity),
                            expected_luid: logon.luid,
                            incomplete_timeout: config.incomplete_frame_timeout,
                            started_at,
                            service: Arc::clone(&service),
                            profiles: Arc::clone(&profile_service),
                            store_key: store_key.clone(),
                        };
                        let close_rx = close_rx.clone();
                        let live = Arc::clone(&live_connections);
                        active_tasks += 1;
                        tasks.spawn(async move {
                            handle_connection(server, deps, close_rx, live).await;
                        });
                    }
                    None => break,
                }
            }
            completed = tasks.join_next(), if !tasks.is_empty() => {
                let _ = completed;
                active_tasks = active_tasks.saturating_sub(1);
                if active_tasks == 0 {
                    idle_sleep.as_mut().reset(tokio::time::Instant::now() + config.idle_grace);
                }
            }
        }
    }

    let _ = close_tx.send(true);
    let run_shutdown = service.shutdown_runs_checked().await;
    let profile_shutdown = profile_service.shutdown_vault_ops().await;
    drop(incoming_rx);
    for handle in &accept_guard.0 {
        handle.abort();
    }
    for mut handle in std::mem::take(&mut accept_guard.0) {
        let _ = (&mut handle).await;
    }
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        while tasks.join_next().await.is_some() {}
    })
    .await;
    tasks.abort_all();
    // Always stop and join the single-writer thread before releasing the store lock so
    // a new supervisor cannot share the database with leftover local tasks.
    let store_shutdown = store.shutdown().await;

    if let Err(error) = run_shutdown {
        return Err(DaemonError::Task(format!(
            "run shutdown did not drain cleanly before writer stop: {error}"
        )));
    }
    if let Err(error) = profile_shutdown {
        return Err(DaemonError::Task(format!(
            "profile credential operations did not drain before writer stop: {error}"
        )));
    }
    if degraded_exit || service.is_degraded() {
        return Err(DaemonError::Task(
            "run supervision entered a degraded lifecycle state".to_owned(),
        ));
    }
    if let Err(error) = store_shutdown {
        return Err(DaemonError::Task(format!(
            "storage shutdown failed: {error}"
        )));
    }
    Ok(())
}

async fn run_accept_worker(
    initial: NamedPipeServer,
    pipe: String,
    security: Arc<PipeSecurity>,
    tx: mpsc::Sender<NamedPipeServer>,
) {
    let mut pending_slot = Some(initial);
    loop {
        let server = match pending_slot.take() {
            Some(server) => server,
            None => match create_pipe_server(&pipe, &security, false) {
                Ok(server) => server,
                Err(_) => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    continue;
                }
            },
        };

        if server.connect().await.is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
            continue;
        }

        if tx.send(server).await.is_err() {
            return;
        }
    }
}

struct ConnectionDeps {
    identity: Arc<ServerIdentity>,
    expected_luid: u64,
    incomplete_timeout: Duration,
    started_at: Instant,
    service: Arc<RunService<SqliteStore>>,
    profiles: Arc<ProfileService<SqliteStore>>,
    store_key: String,
}

async fn handle_connection(
    server: NamedPipeServer,
    deps: ConnectionDeps,
    mut close_rx: watch::Receiver<bool>,
    live_connections: Arc<AtomicUsize>,
) {
    let ConnectionDeps {
        identity,
        expected_luid,
        incomplete_timeout,
        started_at,
        service,
        profiles,
        store_key,
    } = deps;
    if verify_pipe_client_peer(&server, expected_luid)
        .await
        .is_err()
    {
        return;
    }

    live_connections.fetch_add(1, Ordering::Relaxed);
    let _live_guard = LiveConnectionGuard(Arc::clone(&live_connections));

    let (mut reader, mut writer) = tokio::io::split(server);
    let max_frame = identity.limits.max_frame_bytes;
    let mut decoder = FrameDecoder::new(max_frame);
    let mut session = ProtocolSession::new();
    let mut read_buf = vec![0u8; 16 * 1024];
    let mut frame_deadline: Option<tokio::time::Instant> = None;

    loop {
        let read_result = if decoder.has_partial_frame() {
            let now = tokio::time::Instant::now();
            let deadline = *frame_deadline.get_or_insert_with(|| now + incomplete_timeout);
            let remaining = deadline.saturating_duration_since(now);
            if remaining.is_zero() {
                return;
            }
            tokio::select! {
                timed = tokio::time::timeout(remaining, reader.read(&mut read_buf)) => {
                    match timed {
                        Ok(result) => result,
                        Err(_) => return,
                    }
                }
                changed = close_rx.changed() => {
                    let _ = changed;
                    return;
                }
            }
        } else {
            frame_deadline = None;
            tokio::select! {
                result = reader.read(&mut read_buf) => result,
                changed = close_rx.changed() => {
                    let _ = changed;
                    return;
                }
            }
        };

        match read_result {
            Ok(0) | Err(_) => return,
            Ok(n) => {
                if decoder.push(&read_buf[..n]).is_err() {
                    let response = RpcResponse::failure(
                        None,
                        RpcErrorObject::new(INVALID_REQUEST, "frame buffer limit exceeded", None),
                    );
                    send_response(&mut writer, &response, max_frame).await;
                    return;
                }
            }
        }

        loop {
            match decoder.next_frame() {
                Ok(Some(payload)) => {
                    frame_deadline = None;
                    let response = match RpcRequest::parse(&payload) {
                        Ok(request)
                            if request.method == INITIALIZE_METHOD
                                || request.method == HEALTH_METHOD =>
                        {
                            let uptime_ms =
                                started_at.elapsed().as_millis().min(u64::MAX as u128) as u64;
                            let snapshot = auqaflow_protocol::HealthSnapshot {
                                uptime_ms,
                                active_connections: u32::try_from(
                                    live_connections.load(Ordering::Relaxed),
                                )
                                .unwrap_or(u32::MAX),
                            };
                            session.handle_request(&request, &identity, snapshot)
                        }
                        Ok(request) => {
                            tokio::select! {
                                response = dispatch::dispatch_service_request(&session, &service, &profiles, &store_key, &request) => response,
                                changed = close_rx.changed() => {
                                    let _ = changed;
                                    return;
                                }
                            }
                        }
                        Err(error) => RpcResponse::failure(error.id, error.error),
                    };
                    if !send_response(&mut writer, &response, max_frame).await {
                        return;
                    }
                }
                Ok(None) => break,
                Err(_) => {
                    let response = RpcResponse::failure(
                        None,
                        RpcErrorObject::new(INVALID_REQUEST, "malformed frame length", None),
                    );
                    send_response(&mut writer, &response, max_frame).await;
                    return;
                }
            }
        }

        if decoder.has_partial_frame() {
            if frame_deadline.is_none() {
                frame_deadline = Some(tokio::time::Instant::now() + incomplete_timeout);
            }
        } else {
            frame_deadline = None;
        }
    }
}

async fn send_response(
    writer: &mut tokio::io::WriteHalf<NamedPipeServer>,
    response: &RpcResponse,
    max_frame: u32,
) -> bool {
    let frame = match response
        .to_bytes()
        .ok()
        .and_then(|bytes| encode_frame(&bytes, max_frame).ok())
    {
        Some(frame) => frame,
        None => {
            let fallback = RpcResponse::failure(
                response.id.clone(),
                RpcErrorObject::new(
                    auqaflow_protocol::INVALID_PARAMS,
                    "response exceeds maximum frame size; request a smaller page",
                    None,
                ),
            );
            let Ok(bytes) = fallback.to_bytes() else {
                return false;
            };
            let Ok(frame) = encode_frame(&bytes, max_frame) else {
                return false;
            };
            frame
        }
    };
    matches!(
        tokio::time::timeout(Duration::from_secs(5), writer.write_all(&frame)).await,
        Ok(Ok(()))
    )
}
