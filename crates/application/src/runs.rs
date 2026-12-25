use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use auqaflow_core::{
    CreateRunParams, EventPage, MAX_PROMPT_BYTES, MAX_REQUEST_KEY_BYTES, MAX_TITLE_BYTES, Message,
    ModelRequest, Provider, ProviderError, Run, RunId, RunState, RunStore, Session, SessionId,
    StorageError, StoredMessage, Workspace, WorkspaceId,
};
use tokio::sync::{oneshot, watch};

pub const MAX_PAGE_LIMIT: u32 = 100;
pub const DEFAULT_PAGE_LIMIT: u32 = 50;
pub const MAX_EVENT_PAGE_BYTES: usize = 256 * 1024;
pub const MAX_LONG_POLL_WAIT_MS: u64 = 10_000;
pub const DEFAULT_LONG_POLL_WAIT_MS: u64 = 1_000;
pub const MAX_MOCK_STEPS: u32 = 64;
pub const DEFAULT_MOCK_STEPS: u32 = 4;
pub const MAX_STEP_DELAY_MS: u64 = 2_000;
pub const DEFAULT_STEP_DELAY_MS: u64 = 40;

const WRITE_RETRY_BUDGET: Duration = Duration::from_secs(30);
const CANCEL_PERSIST_BUDGET: Duration = Duration::from_secs(30);
const SHUTDOWN_START_TIMEOUT: Duration = Duration::from_secs(30);
const SHUTDOWN_CANCEL_TIMEOUT: Duration = Duration::from_secs(25);
const SHUTDOWN_WORKER_TIMEOUT: Duration = Duration::from_secs(45);
const RETRY_INITIAL_BACKOFF_MS: u64 = 50;
const RETRY_MAX_BACKOFF_MS: u64 = 500;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServiceError {
    InvalidInput(&'static str),
    NotFound(&'static str),
    IdempotencyConflict,
    Conflict(&'static str),
    InvalidCursor { cursor: u64, tail: u64 },
    StoreLocked,
    ShuttingDown,
    VaultUnavailable,
    StoreIdentityMismatch,
    Unavailable,
}

impl std::fmt::Display for ServiceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidInput(message) => write!(f, "invalid input: {message}"),
            Self::NotFound(entity) => write!(f, "{entity} was not found"),
            Self::IdempotencyConflict => {
                f.write_str("request_key is already used with different parameters")
            }
            Self::Conflict(message) => f.write_str(message),
            Self::InvalidCursor { cursor, tail } => {
                write!(f, "cursor {cursor} is ahead of run tail {tail}")
            }
            Self::StoreLocked => f.write_str("store is already owned by another live daemon"),
            Self::ShuttingDown => f.write_str("daemon is shutting down and not accepting new runs"),
            Self::VaultUnavailable => f.write_str("credential vault operation failed"),
            Self::StoreIdentityMismatch => {
                f.write_str("daemon store identity does not match the requested data directory")
            }
            Self::Unavailable => f.write_str("service is temporarily unavailable"),
        }
    }
}

impl std::error::Error for ServiceError {}

impl From<StorageError> for ServiceError {
    fn from(error: StorageError) -> Self {
        match error {
            StorageError::NotFound(entity) => Self::NotFound(entity),
            StorageError::IdempotencyConflict => Self::IdempotencyConflict,
            StorageError::InvalidCursor { cursor, tail } => Self::InvalidCursor { cursor, tail },
            StorageError::StoreLocked => Self::StoreLocked,
            StorageError::ProfileConflict => {
                Self::Conflict("profile id already exists; choose --replace or update")
            }
            StorageError::ProfileEndpointChanged | StorageError::ProfileRevisionChanged => {
                Self::Conflict("profile endpoint or revision changed; reload profile and retry")
            }
            StorageError::Busy | StorageError::WriterUnavailable | StorageError::Backend(_) => {
                Self::Unavailable
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct StartRunInput {
    pub session_id: SessionId,
    pub request_key: String,
    pub prompt: String,
    pub steps: Option<u32>,
    pub step_delay_ms: Option<u64>,
}

struct LifecycleGate {
    shutting_down: bool,
    in_flight_starts: usize,
    active: HashMap<RunId, watch::Sender<bool>>,
}

struct ServiceShared<S: RunStore> {
    store: Arc<S>,
    provider: Arc<dyn Provider>,
    gate: Mutex<LifecycleGate>,
    active_count: AtomicUsize,
    active_watch_tx: watch::Sender<usize>,
    in_flight_watch_tx: watch::Sender<usize>,
    degraded: Arc<AtomicBool>,
}

pub struct RunService<S: RunStore> {
    shared: Arc<ServiceShared<S>>,
    commit_watch: watch::Receiver<u64>,
}

impl<S: RunStore + 'static> RunService<S> {
    pub fn new(
        store: Arc<S>,
        provider: Arc<dyn Provider>,
        commit_watch: watch::Receiver<u64>,
    ) -> Self {
        let (active_watch_tx, _) = watch::channel(0usize);
        let (in_flight_watch_tx, _) = watch::channel(0usize);
        Self {
            shared: Arc::new(ServiceShared {
                store,
                provider,
                gate: Mutex::new(LifecycleGate {
                    shutting_down: false,
                    in_flight_starts: 0,
                    active: HashMap::new(),
                }),
                active_count: AtomicUsize::new(0),
                active_watch_tx,
                in_flight_watch_tx,
                degraded: Arc::new(AtomicBool::new(false)),
            }),
            commit_watch,
        }
    }

    pub fn store(&self) -> &Arc<S> {
        &self.shared.store
    }

    pub fn active_runs_watch(&self) -> watch::Receiver<usize> {
        self.shared.active_watch_tx.subscribe()
    }

    pub fn active_run_count(&self) -> usize {
        self.shared.active_count.load(Ordering::SeqCst)
    }

    pub fn in_flight_start_count(&self) -> usize {
        lock_gate(&self.shared).in_flight_starts
    }

    pub fn has_pending_work(&self) -> bool {
        self.active_run_count() > 0 || self.in_flight_start_count() > 0
    }

    pub fn is_degraded(&self) -> bool {
        self.shared.degraded.load(Ordering::SeqCst)
    }

    pub async fn open_workspace(&self, path: PathBuf) -> Result<Workspace, ServiceError> {
        let canonical = tokio::task::spawn_blocking(move || {
            let resolved = path.canonicalize()?;
            if !resolved.is_dir() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "workspace path is not a directory",
                ));
            }
            Ok::<_, std::io::Error>(resolved)
        })
        .await
        .map_err(|_| ServiceError::Unavailable)?
        .map_err(|_| ServiceError::InvalidInput("workspace path is not an existing directory"))?;

        let display_name = canonical
            .file_name()
            .map(|name| name.to_string_lossy().chars().take(64).collect::<String>())
            .filter(|name| !name.is_empty())
            .unwrap_or_else(|| "workspace".to_owned());

        Ok(self
            .shared
            .store
            .open_workspace(canonical, display_name, now_ms())
            .await?)
    }

    pub async fn create_session(
        &self,
        workspace_id: WorkspaceId,
        title: Option<String>,
    ) -> Result<Session, ServiceError> {
        let raw_title = title.unwrap_or_else(|| "Session".to_owned());
        let trimmed = raw_title.trim();
        let title = if trimmed.is_empty() {
            "Session".to_owned()
        } else {
            trimmed.to_owned()
        };
        if title.len() > MAX_TITLE_BYTES {
            return Err(ServiceError::InvalidInput("title is too long"));
        }
        let session_id = SessionId::new(unique_id("ses")).map_err(|_| ServiceError::Unavailable)?;
        Ok(self
            .shared
            .store
            .create_session(session_id, workspace_id, title, now_ms())
            .await?)
    }

    pub async fn list_sessions(
        &self,
        workspace_id: Option<WorkspaceId>,
        limit: Option<u32>,
    ) -> Result<Vec<Session>, ServiceError> {
        let limit = check_limit(limit)?;
        Ok(self.shared.store.list_sessions(workspace_id, limit).await?)
    }

    pub async fn get_session(
        &self,
        session_id: SessionId,
    ) -> Result<(Session, Vec<Run>, Vec<StoredMessage>), ServiceError> {
        self.get_session_page(session_id, 0, 32, 0, 32).await
    }

    pub async fn get_session_page(
        &self,
        session_id: SessionId,
        runs_offset: u32,
        runs_limit: u32,
        messages_offset: u32,
        messages_limit: u32,
    ) -> Result<(Session, Vec<Run>, Vec<StoredMessage>), ServiceError> {
        if runs_limit == 0
            || runs_limit > MAX_PAGE_LIMIT
            || messages_limit == 0
            || messages_limit > MAX_PAGE_LIMIT
        {
            return Err(ServiceError::InvalidInput("page limits must be 1..=100"));
        }
        Ok(self
            .shared
            .store
            .get_session_detail(
                session_id,
                runs_offset,
                runs_limit,
                messages_offset,
                messages_limit,
            )
            .await?)
    }

    pub async fn get_run(&self, run_id: RunId) -> Result<(Run, Vec<StoredMessage>), ServiceError> {
        self.get_run_page(run_id, 0, 32).await
    }

    pub async fn get_run_page(
        &self,
        run_id: RunId,
        messages_offset: u32,
        messages_limit: u32,
    ) -> Result<(Run, Vec<StoredMessage>), ServiceError> {
        if messages_limit == 0 || messages_limit > MAX_PAGE_LIMIT {
            return Err(ServiceError::InvalidInput("messages_limit must be 1..=100"));
        }
        Ok(self
            .shared
            .store
            .get_run_with_messages(run_id, messages_offset, messages_limit)
            .await?)
    }

    pub async fn start_run(&self, input: StartRunInput) -> Result<(Run, bool), ServiceError> {
        let key = input.request_key.trim();
        if key.is_empty() || input.request_key.len() > MAX_REQUEST_KEY_BYTES {
            return Err(ServiceError::InvalidInput(
                "request_key must be 1..=128 bytes",
            ));
        }
        if input.prompt.trim().is_empty() || input.prompt.len() > MAX_PROMPT_BYTES {
            return Err(ServiceError::InvalidInput(
                "prompt must be non-empty and at most 16 KiB",
            ));
        }
        let steps = input.steps.unwrap_or(DEFAULT_MOCK_STEPS);
        if steps == 0 || steps > MAX_MOCK_STEPS {
            return Err(ServiceError::InvalidInput("steps must be 1..=64"));
        }
        let step_delay_ms = input.step_delay_ms.unwrap_or(DEFAULT_STEP_DELAY_MS);
        if step_delay_ms > MAX_STEP_DELAY_MS {
            return Err(ServiceError::InvalidInput(
                "step_delay_ms must be at most 2000",
            ));
        }

        // Admission and shutdown flag share one critical section, so once shutdown
        // sets `shutting_down` the in-flight count can only decrease.
        {
            let mut gate = lock_gate(&self.shared);
            if gate.shutting_down {
                return Err(ServiceError::ShuttingDown);
            }
            gate.in_flight_starts += 1;
            self.shared
                .in_flight_watch_tx
                .send_replace(gate.in_flight_starts);
        }

        let shared = Arc::clone(&self.shared);
        let (result_tx, result_rx) = oneshot::channel();

        // The durable start and supervision registration live in a lifecycle-owned task so
        // dropping the RPC waiter future cannot orphan a committed run.
        tokio::spawn(async move {
            let _guard = InFlightStartGuard {
                shared: Arc::clone(&shared),
            };
            let result = start_and_supervise(&shared, input).await;
            let _ = result_tx.send(result);
        });

        result_rx.await.map_err(|_| ServiceError::Unavailable)?
    }

    pub async fn cancel_run(&self, run_id: RunId) -> Result<Run, ServiceError> {
        // Persist cancellation before signalling the in-memory runner so a cancelled runner
        // never leaves a non-terminal durable run behind.
        let run = self
            .shared
            .store
            .cancel_run(run_id.clone(), "cancelled_by_client".to_owned(), now_ms())
            .await?;

        let cancel_tx = lock_gate(&self.shared).active.get(&run_id).cloned();
        if let Some(tx) = cancel_tx {
            let _ = tx.send(true);
        }
        Ok(run)
    }

    pub async fn recover_interrupted(&self) -> Result<u32, ServiceError> {
        Ok(self.shared.store.recover_interrupted(now_ms()).await?)
    }

    pub async fn subscribe_events(
        &self,
        run_id: RunId,
        after_seq: u64,
        limit: Option<u32>,
        max_wait_ms: Option<u64>,
    ) -> Result<EventPage, ServiceError> {
        let limit = check_limit(limit)?;
        let wait_ms = max_wait_ms
            .unwrap_or(DEFAULT_LONG_POLL_WAIT_MS)
            .min(MAX_LONG_POLL_WAIT_MS);
        let deadline = tokio::time::Instant::now() + Duration::from_millis(wait_ms);

        loop {
            let mut rx = self.commit_watch.clone();
            rx.borrow_and_update();

            let page = self
                .shared
                .store
                .list_events_page(run_id.clone(), after_seq, limit, MAX_EVENT_PAGE_BYTES)
                .await?;
            if !page.events.is_empty() || wait_ms == 0 {
                return Ok(page);
            }

            match rx.has_changed() {
                Ok(true) => continue,
                Ok(false) => {}
                Err(_) => return Err(ServiceError::Unavailable),
            }

            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Ok(page);
            }

            let sleep = tokio::time::sleep(remaining);
            tokio::pin!(sleep);
            tokio::select! {
                changed = rx.changed() => {
                    if changed.is_err() {
                        return Err(ServiceError::Unavailable);
                    }
                }
                _ = &mut sleep => {
                    let final_page = self
                        .shared
                        .store
                        .list_events_page(run_id.clone(), after_seq, limit, MAX_EVENT_PAGE_BYTES)
                        .await?;
                    return Ok(final_page);
                }
            }
        }
    }

    pub async fn shutdown_runs(&self) {
        let _ = self.shutdown_runs_checked().await;
    }

    pub async fn shutdown_runs_checked(&self) -> Result<(), ServiceError> {
        {
            let mut gate = lock_gate(&self.shared);
            gate.shutting_down = true;
        }

        // Drain actual in-flight starts. A start task registers its runner in `gate.active`
        // before the in-flight guard decrements `in_flight_starts`, so reaching zero under
        // the gate lock guarantees no new worker can be added afterwards.
        let mut in_flight_rx = self.shared.in_flight_watch_tx.subscribe();
        tokio::time::timeout(SHUTDOWN_START_TIMEOUT, async {
            loop {
                if lock_gate(&self.shared).in_flight_starts == 0 {
                    break;
                }
                if in_flight_rx.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
        .map_err(|_| ServiceError::Unavailable)?;

        let entries: Vec<(RunId, watch::Sender<bool>)> = {
            let gate = lock_gate(&self.shared);
            gate.active
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        };
        for (_, tx) in &entries {
            let _ = tx.send(true);
        }

        if !entries.is_empty() {
            let mut cancel_set = tokio::task::JoinSet::new();
            for (run_id, _) in &entries {
                let store = Arc::clone(&self.shared.store);
                let run_id = run_id.clone();
                cancel_set.spawn(async move {
                    persist_cancel_retry(&store, &run_id, "daemon_shutdown", CANCEL_PERSIST_BUDGET)
                        .await
                });
            }
            let _ = tokio::time::timeout(SHUTDOWN_CANCEL_TIMEOUT, async {
                while cancel_set.join_next().await.is_some() {}
            })
            .await;
        }

        // Use the synchronized map under the gate lock as the source of truth.
        let mut active_rx = self.shared.active_watch_tx.subscribe();
        tokio::time::timeout(SHUTDOWN_WORKER_TIMEOUT, async {
            loop {
                if lock_gate(&self.shared).active.is_empty() {
                    break;
                }
                if active_rx.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
        .map_err(|_| ServiceError::Unavailable)?;

        // Final safety sweep so no non-terminal row survives a completed shutdown.
        self.shared
            .store
            .recover_interrupted(now_ms())
            .await
            .map_err(|_| ServiceError::Unavailable)?;
        Ok(())
    }
}

fn lock_gate<S: RunStore>(shared: &ServiceShared<S>) -> MutexGuard<'_, LifecycleGate> {
    shared.gate.lock().unwrap_or_else(PoisonError::into_inner)
}

struct InFlightStartGuard<S: RunStore + 'static> {
    shared: Arc<ServiceShared<S>>,
}

impl<S: RunStore + 'static> Drop for InFlightStartGuard<S> {
    fn drop(&mut self) {
        let mut gate = lock_gate(&self.shared);
        gate.in_flight_starts = gate.in_flight_starts.saturating_sub(1);
        self.shared
            .in_flight_watch_tx
            .send_replace(gate.in_flight_starts);
    }
}

async fn start_and_supervise<S: RunStore + 'static>(
    shared: &Arc<ServiceShared<S>>,
    input: StartRunInput,
) -> Result<(Run, bool), ServiceError> {
    let steps = input.steps.unwrap_or(DEFAULT_MOCK_STEPS);
    let step_delay_ms = input.step_delay_ms.unwrap_or(DEFAULT_STEP_DELAY_MS);
    let key = input.request_key.trim().to_owned();
    let request_payload = format!(
        "{steps}:{step_delay_ms}:{}:{}",
        input.prompt.len(),
        input.prompt
    );
    let run_id = RunId::new(unique_id("run")).map_err(|_| ServiceError::Unavailable)?;
    let now_ms = now_ms();
    let record = shared
        .store
        .start_run_record(CreateRunParams {
            run_id,
            session_id: input.session_id,
            request_key: key,
            request_payload,
            prompt: input.prompt,
            now_ms,
        })
        .await?;

    if record.created {
        let (cancel_tx, cancel_rx) = watch::channel(false);
        {
            let mut gate = lock_gate(shared);
            gate.active.insert(record.run.id.clone(), cancel_tx);
            let count = gate.active.len();
            shared.active_count.store(count, Ordering::SeqCst);
            shared.active_watch_tx.send_replace(count);
        }

        let runner = MockRunner {
            store: Arc::clone(&shared.store),
            provider: Arc::clone(&shared.provider),
            degraded: Arc::clone(&shared.degraded),
        };
        let task_shared = Arc::clone(shared);
        let task_run_id = record.run.id.clone();
        let prompt = record.run.prompt.clone();
        let delay = Duration::from_millis(step_delay_ms);
        tokio::spawn(async move {
            let _guard = ActiveTaskGuard {
                run_id: task_run_id.clone(),
                shared: task_shared,
            };
            run_mock_execution(runner, task_run_id, prompt, steps, delay, cancel_rx).await;
        });
    }

    Ok((record.run, record.created))
}

struct ActiveTaskGuard<S: RunStore + 'static> {
    run_id: RunId,
    shared: Arc<ServiceShared<S>>,
}

impl<S: RunStore + 'static> Drop for ActiveTaskGuard<S> {
    fn drop(&mut self) {
        let mut gate = lock_gate(&self.shared);
        gate.active.remove(&self.run_id);
        let count = gate.active.len();
        self.shared.active_count.store(count, Ordering::SeqCst);
        self.shared.active_watch_tx.send_replace(count);
    }
}

#[derive(Clone)]
struct MockRunner<S: RunStore> {
    store: Arc<S>,
    provider: Arc<dyn Provider>,
    degraded: Arc<AtomicBool>,
}

enum CompletionPlan {
    Succeed(String),
    Fail(&'static str),
}

async fn run_mock_execution<S: RunStore>(
    runner: MockRunner<S>,
    run_id: RunId,
    prompt: String,
    steps: u32,
    delay: Duration,
    mut cancel_rx: watch::Receiver<bool>,
) {
    if !begin_with_retry(&runner, &run_id, &mut cancel_rx).await {
        return;
    }

    for step in 1..=steps {
        if *cancel_rx.borrow() {
            ensure_terminal_cancel(&runner, &run_id).await;
            return;
        }
        if !delay.is_zero() && sleep_or_cancel(&mut cancel_rx, delay).await {
            ensure_terminal_cancel(&runner, &run_id).await;
            return;
        }
        if *cancel_rx.borrow() {
            ensure_terminal_cancel(&runner, &run_id).await;
            return;
        }

        let detail = format!("step {step}/{steps}");
        if !progress_with_retry(&runner, &run_id, detail, &mut cancel_rx).await {
            return;
        }
    }

    if *cancel_rx.borrow() {
        ensure_terminal_cancel(&runner, &run_id).await;
        return;
    }

    let request = ModelRequest {
        model: "mock-model".to_owned(),
        messages: vec![Message::user(prompt)],
        max_output_tokens: None,
    };
    let plan = match runner.provider.complete(&request, None) {
        Ok(response) => CompletionPlan::Succeed(response.message.content),
        Err(error) => CompletionPlan::Fail(sanitized_provider_reason(&error)),
    };
    complete_with_retry(&runner, &run_id, plan, &mut cancel_rx).await;
}

async fn begin_with_retry<S: RunStore>(
    runner: &MockRunner<S>,
    run_id: &RunId,
    cancel_rx: &mut watch::Receiver<bool>,
) -> bool {
    let deadline = tokio::time::Instant::now() + WRITE_RETRY_BUDGET;
    let mut backoff = Duration::from_millis(RETRY_INITIAL_BACKOFF_MS);
    loop {
        if *cancel_rx.borrow() {
            ensure_terminal_cancel(runner, run_id).await;
            return false;
        }

        match runner.store.begin_run(run_id.clone(), now_ms()).await {
            Ok(Some(_)) => return true,
            Ok(None) => match runner
                .store
                .get_run_with_messages(run_id.clone(), 0, 1)
                .await
            {
                Ok((run, _)) if run.state == RunState::Running => return true,
                Ok((run, _)) if run.state.is_terminal() => return false,
                Ok(_) => {}
                Err(StorageError::Busy) => {}
                Err(_) => {
                    reconcile_failure(runner, run_id, "storage_begin_failed", cancel_rx).await;
                    return false;
                }
            },
            Err(StorageError::Busy) => {}
            Err(_) => {
                reconcile_failure(runner, run_id, "storage_begin_failed", cancel_rx).await;
                return false;
            }
        }

        let now = tokio::time::Instant::now();
        if now >= deadline {
            reconcile_failure(runner, run_id, "storage_begin_unavailable", cancel_rx).await;
            return false;
        }
        if sleep_or_cancel(
            cancel_rx,
            backoff.min(deadline.saturating_duration_since(now)),
        )
        .await
        {
            ensure_terminal_cancel(runner, run_id).await;
            return false;
        }
        backoff = next_backoff(backoff);
    }
}

async fn progress_with_retry<S: RunStore>(
    runner: &MockRunner<S>,
    run_id: &RunId,
    detail: String,
    cancel_rx: &mut watch::Receiver<bool>,
) -> bool {
    let deadline = tokio::time::Instant::now() + WRITE_RETRY_BUDGET;
    let mut backoff = Duration::from_millis(RETRY_INITIAL_BACKOFF_MS);
    loop {
        if *cancel_rx.borrow() {
            ensure_terminal_cancel(runner, run_id).await;
            return false;
        }

        match runner
            .store
            .record_progress(run_id.clone(), detail.clone(), now_ms())
            .await
        {
            Ok(Some(_)) => return true,
            // Leaving Running means a terminal transition is already durable.
            Ok(None) => return false,
            Err(StorageError::Busy) => {}
            Err(_) => {
                reconcile_failure(runner, run_id, "storage_progress_failed", cancel_rx).await;
                return false;
            }
        }

        let now = tokio::time::Instant::now();
        if now >= deadline {
            reconcile_failure(runner, run_id, "storage_progress_unavailable", cancel_rx).await;
            return false;
        }
        if sleep_or_cancel(
            cancel_rx,
            backoff.min(deadline.saturating_duration_since(now)),
        )
        .await
        {
            ensure_terminal_cancel(runner, run_id).await;
            return false;
        }
        backoff = next_backoff(backoff);
    }
}

async fn complete_with_retry<S: RunStore>(
    runner: &MockRunner<S>,
    run_id: &RunId,
    plan: CompletionPlan,
    cancel_rx: &mut watch::Receiver<bool>,
) {
    let deadline = tokio::time::Instant::now() + WRITE_RETRY_BUDGET;
    let mut backoff = Duration::from_millis(RETRY_INITIAL_BACKOFF_MS);
    loop {
        if *cancel_rx.borrow() {
            ensure_terminal_cancel(runner, run_id).await;
            return;
        }

        let attempt = match &plan {
            CompletionPlan::Succeed(text) => {
                runner
                    .store
                    .complete_run(run_id.clone(), text.clone(), now_ms())
                    .await
            }
            CompletionPlan::Fail(reason) => {
                runner
                    .store
                    .fail_run(run_id.clone(), (*reason).to_owned(), now_ms())
                    .await
            }
        };

        match attempt {
            Ok(Some(_)) | Ok(None) => return,
            Err(StorageError::Busy) => {}
            Err(_) => {
                reconcile_failure(runner, run_id, "storage_finalize_failed", cancel_rx).await;
                return;
            }
        }

        let now = tokio::time::Instant::now();
        if now >= deadline {
            reconcile_failure(runner, run_id, "storage_finalize_unavailable", cancel_rx).await;
            return;
        }
        if sleep_or_cancel(
            cancel_rx,
            backoff.min(deadline.saturating_duration_since(now)),
        )
        .await
        {
            ensure_terminal_cancel(runner, run_id).await;
            return;
        }
        backoff = next_backoff(backoff);
    }
}

async fn reconcile_failure<S: RunStore>(
    runner: &MockRunner<S>,
    run_id: &RunId,
    reason: &str,
    cancel_rx: &mut watch::Receiver<bool>,
) {
    if !persist_failure_retry(&runner.store, run_id, reason, WRITE_RETRY_BUDGET, cancel_rx).await {
        runner.degraded.store(true, Ordering::SeqCst);
    }
}

async fn ensure_terminal_cancel<S: RunStore>(runner: &MockRunner<S>, run_id: &RunId) {
    if !persist_cancel_retry(
        &runner.store,
        run_id,
        "cancelled_by_signal",
        CANCEL_PERSIST_BUDGET,
    )
    .await
    {
        runner.degraded.store(true, Ordering::SeqCst);
    }
}

async fn persist_cancel_retry<S: RunStore>(
    store: &Arc<S>,
    run_id: &RunId,
    reason: &str,
    budget: Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + budget;
    let mut backoff = Duration::from_millis(RETRY_INITIAL_BACKOFF_MS);
    loop {
        match store
            .cancel_run(run_id.clone(), reason.to_owned(), now_ms())
            .await
        {
            Ok(run) if run.state.is_terminal() => return true,
            Ok(_) => {}
            Err(StorageError::Busy) => {}
            Err(_) => return false,
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return false;
        }
        tokio::time::sleep(backoff.min(deadline.saturating_duration_since(now))).await;
        backoff = next_backoff(backoff);
    }
}

async fn persist_failure_retry<S: RunStore>(
    store: &Arc<S>,
    run_id: &RunId,
    reason: &str,
    budget: Duration,
    cancel_rx: &mut watch::Receiver<bool>,
) -> bool {
    let deadline = tokio::time::Instant::now() + budget;
    let mut backoff = Duration::from_millis(RETRY_INITIAL_BACKOFF_MS);
    loop {
        if *cancel_rx.borrow() {
            return persist_cancel_retry(store, run_id, "cancelled_by_signal", budget).await;
        }

        let attempt = match store
            .fail_run(run_id.clone(), reason.to_owned(), now_ms())
            .await
        {
            Ok(Some(_)) => return true,
            Ok(None) => store
                .cancel_run(run_id.clone(), reason.to_owned(), now_ms())
                .await
                .map(|run| run.state.is_terminal()),
            Err(StorageError::Busy) => Err(StorageError::Busy),
            Err(error) => Err(error),
        };
        match attempt {
            Ok(true) => return true,
            Ok(false) | Err(StorageError::Busy) => {}
            Err(_) => return false,
        }

        let now = tokio::time::Instant::now();
        if now >= deadline {
            return false;
        }
        if sleep_or_cancel(
            cancel_rx,
            backoff.min(deadline.saturating_duration_since(now)),
        )
        .await
        {
            return persist_cancel_retry(store, run_id, "cancelled_by_signal", budget).await;
        }
        backoff = next_backoff(backoff);
    }
}

fn next_backoff(current: Duration) -> Duration {
    (current * 2).min(Duration::from_millis(RETRY_MAX_BACKOFF_MS))
}

async fn sleep_or_cancel(cancel_rx: &mut watch::Receiver<bool>, duration: Duration) -> bool {
    if *cancel_rx.borrow() {
        return true;
    }
    if duration.is_zero() {
        return false;
    }
    tokio::select! {
        _ = tokio::time::sleep(duration) => *cancel_rx.borrow(),
        changed = cancel_rx.changed() => {
            let _ = changed;
            true
        }
    }
}

fn sanitized_provider_reason(error: &ProviderError) -> &'static str {
    match error {
        ProviderError::InvalidRequest(_) => "provider_invalid_request",
        ProviderError::Authentication(_) => "provider_authentication_failed",
        ProviderError::PermissionDenied => "provider_permission_denied",
        ProviderError::RateLimited => "provider_rate_limited",
        ProviderError::Timeout => "provider_timeout",
        ProviderError::Unavailable(_) => "provider_unavailable",
        ProviderError::InvalidResponse(_) => "provider_invalid_response",
        ProviderError::UnsupportedCapability(_) => "provider_unsupported_capability",
    }
}

fn check_limit(limit: Option<u32>) -> Result<u32, ServiceError> {
    let value = limit.unwrap_or(DEFAULT_PAGE_LIMIT);
    if value == 0 || value > MAX_PAGE_LIMIT {
        return Err(ServiceError::InvalidInput("limit must be 1..=100"));
    }
    Ok(value)
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis().min(i64::MAX as u128) as i64)
}

fn unique_id(prefix: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(1);
    let count = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);
    let mixed = nanos.rotate_left(13) ^ count.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    format!("{prefix}_{:016x}{:08x}", mixed, std::process::id() as u32)
}
