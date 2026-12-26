use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use auqaflow_core::{
    CHAT_HASH_HEX_LEN, CHAT_HISTORY_MAX_LIMIT, ChatContextBudget, ChatHistoryPage, CreateRunParams,
    CreateStreamRunParams, CreateTurnRunParams, EventPage, FinishReason, MAX_BASE_URL_BYTES,
    MAX_PROMPT_BYTES, MAX_REQUEST_KEY_BYTES, MAX_STREAM_SEGMENT_BYTES, MAX_TITLE_BYTES, Message,
    ModelRequest, Provider, ProviderError, Run, RunId, RunSelection, RunState, RunStore, Session,
    SessionId, StorageError, StoredMessage, StreamEvent, StreamFinalizeRequest, StreamOutputPage,
    TurnContextRecord, Workspace, WorkspaceId, normalize_base_url, validate_profile_id,
};
use auqaflow_providers::{ProviderRegistry, ProviderRegistryError};
use tokio::sync::{Mutex as TokioMutex, oneshot, watch};

use crate::context::{
    ConversationPreviewInput, ConversationPreviewOutcome, ConversationTurnInput,
    ConversationTurnLookup, HistoryConsentInput, StartConversationTurnOutcome,
    assemble_conversation_context,
};
use crate::profiles::ProfileService;

pub const MAX_PAGE_LIMIT: u32 = 100;
pub const DEFAULT_PAGE_LIMIT: u32 = 50;
pub const MAX_EVENT_PAGE_BYTES: usize = 256 * 1024;
pub const MAX_LONG_POLL_WAIT_MS: u64 = 10_000;
pub const DEFAULT_LONG_POLL_WAIT_MS: u64 = 1_000;
pub const MAX_MOCK_STEPS: u32 = 64;
pub const DEFAULT_MOCK_STEPS: u32 = 4;
pub const MAX_STEP_DELAY_MS: u64 = 2_000;
pub const DEFAULT_STEP_DELAY_MS: u64 = 40;

pub const MAX_STREAM_RUN_OUTPUT_BYTES: usize = 4 * 1024 * 1024;
pub const DEFAULT_STREAM_BATCH_BYTES: usize = MAX_STREAM_SEGMENT_BYTES;
pub const DEFAULT_STREAM_FLUSH_INTERVAL_MS: u64 = 50;
pub const MAX_RUN_OUTPUT_PAGE_BYTES: usize = 32 * 1024;
pub const DEFAULT_RUN_OUTPUT_PAGE_BYTES: usize = 32 * 1024;

#[derive(Debug, Clone)]
pub struct StreamRunConfig {
    pub max_output_bytes: usize,
    pub batch_max_bytes: usize,
    pub flush_interval: Duration,
}

impl Default for StreamRunConfig {
    fn default() -> Self {
        Self {
            max_output_bytes: MAX_STREAM_RUN_OUTPUT_BYTES,
            batch_max_bytes: DEFAULT_STREAM_BATCH_BYTES,
            flush_interval: Duration::from_millis(DEFAULT_STREAM_FLUSH_INTERVAL_MS),
        }
    }
}

impl StreamRunConfig {
    fn normalized(self) -> Self {
        Self {
            max_output_bytes: self.max_output_bytes.max(1),
            batch_max_bytes: self.batch_max_bytes.clamp(1, DEFAULT_STREAM_BATCH_BYTES),
            flush_interval: self.flush_interval.max(Duration::from_millis(1)),
        }
    }
}

#[derive(Debug, Clone)]
pub struct StartProfileStreamInput {
    pub session_id: SessionId,
    pub request_key: String,
    pub prompt: String,
    pub profile_id: String,
    pub expected_base_url: String,
    pub expected_profile_revision: String,
    pub expected_store_identity: String,
    pub max_output_tokens: Option<u32>,
}

const WRITE_RETRY_BUDGET: Duration = Duration::from_secs(30);
const CANCEL_PERSIST_BUDGET: Duration = Duration::from_secs(30);
const SHUTDOWN_GRACE_INTERVAL: Duration = Duration::from_secs(30);
const RETRY_INITIAL_BACKOFF_MS: u64 = 50;
const RETRY_MAX_BACKOFF_MS: u64 = 500;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryConsentDetails {
    pub context_hash: String,
    pub history_watermark: String,
    pub session_id: String,
    pub target_profile_id: String,
    pub target_profile_revision: String,
    pub target_protocol: String,
    pub target_base_url: String,
    pub target_model: String,
    pub store_identity: String,
    pub prior_destinations: Vec<RunSelection>,
}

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
    HistoryConsentRequired { details: Box<HistoryConsentDetails> },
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
            Self::HistoryConsentRequired { .. } => {
                f.write_str("explicit history consent required for the selected destination")
            }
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
            StorageError::InvalidByteOffset => {
                Self::InvalidInput("after_byte is not a UTF-8 character boundary")
            }
            StorageError::InvalidStreamSegment => {
                Self::InvalidInput("stream segment exceeds maximum durable event size")
            }
            StorageError::HistoryChanged => {
                Self::Conflict("session history changed during admission; re-preview and retry")
            }
            StorageError::ConcurrentTurn => Self::Conflict(
                "concurrent turn active in session; wait for completion or cancel first",
            ),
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

#[derive(Clone)]
struct ActiveRegistration {
    cancel_tx: watch::Sender<bool>,
    dispatch_lock: Arc<Mutex<()>>,
}

struct LifecycleGate {
    shutting_down: bool,
    in_flight_starts: usize,
    in_flight_cancels: usize,
    active: HashMap<RunId, ActiveRegistration>,
}

#[derive(Clone)]
struct LifecycleSignal {
    flag: Arc<AtomicBool>,
    gate: Arc<Mutex<LifecycleGate>>,
    active_watch_tx: watch::Sender<usize>,
    in_flight_watch_tx: watch::Sender<usize>,
    degraded_watch_tx: watch::Sender<bool>,
}

impl LifecycleSignal {
    fn trigger(&self) {
        let (active_count, pending_in_flight) = {
            let mut gate = self.gate.lock().unwrap_or_else(PoisonError::into_inner);
            // Atomically close new run admission together with marking recovery required.
            gate.shutting_down = true;
            self.flag.store(true, Ordering::SeqCst);
            (
                gate.active.len(),
                gate.in_flight_starts + gate.in_flight_cancels,
            )
        };
        // send_replace notifies even when active_count itself did not change (e.g. zero workers).
        self.active_watch_tx.send_replace(active_count);
        self.in_flight_watch_tx.send_replace(pending_in_flight);
        self.degraded_watch_tx.send_replace(true);
    }

    fn is_triggered(&self) -> bool {
        self.flag.load(Ordering::SeqCst)
    }

    fn subscribe(&self) -> watch::Receiver<bool> {
        self.degraded_watch_tx.subscribe()
    }
}

struct ServiceShared<S: RunStore> {
    store: Arc<S>,
    provider: Arc<dyn Provider>,
    gate: Arc<Mutex<LifecycleGate>>,
    active_count: AtomicUsize,
    active_watch_tx: watch::Sender<usize>,
    in_flight_watch_tx: watch::Sender<usize>,
    degraded: LifecycleSignal,
    admission_stripes: Vec<Arc<TokioMutex<()>>>,
}

pub struct RunService<S: RunStore> {
    shared: Arc<ServiceShared<S>>,
    commit_watch: watch::Receiver<u64>,
    profiles: Option<Arc<ProfileService<S>>>,
    registry: Arc<ProviderRegistry>,
    stream_config: StreamRunConfig,
    shutdown_grace: Duration,
}

impl<S: RunStore + 'static> RunService<S> {
    pub fn new(
        store: Arc<S>,
        provider: Arc<dyn Provider>,
        commit_watch: watch::Receiver<u64>,
    ) -> Self {
        let (active_watch_tx, _) = watch::channel(0usize);
        let (in_flight_watch_tx, _) = watch::channel(0usize);
        let (degraded_watch_tx, _) = watch::channel(false);
        let gate = Arc::new(Mutex::new(LifecycleGate {
            shutting_down: false,
            in_flight_starts: 0,
            in_flight_cancels: 0,
            active: HashMap::new(),
        }));
        let lifecycle_signal = LifecycleSignal {
            flag: Arc::new(AtomicBool::new(false)),
            gate: Arc::clone(&gate),
            active_watch_tx: active_watch_tx.clone(),
            in_flight_watch_tx: in_flight_watch_tx.clone(),
            degraded_watch_tx,
        };
        Self {
            shared: Arc::new(ServiceShared {
                store,
                provider,
                gate,
                active_count: AtomicUsize::new(0),
                active_watch_tx,
                in_flight_watch_tx,
                degraded: lifecycle_signal,
                admission_stripes: (0..64).map(|_| Arc::new(TokioMutex::new(()))).collect(),
            }),
            commit_watch,
            profiles: None,
            registry: Arc::new(ProviderRegistry::builtin()),
            stream_config: StreamRunConfig::default(),
            shutdown_grace: SHUTDOWN_GRACE_INTERVAL,
        }
    }

    pub fn with_profile_streaming(
        mut self,
        profiles: Arc<ProfileService<S>>,
        registry: Arc<ProviderRegistry>,
    ) -> Self {
        self.profiles = Some(profiles);
        self.registry = registry;
        self
    }

    pub fn with_stream_run_config(mut self, config: StreamRunConfig) -> Self {
        self.stream_config = config.normalized();
        self
    }

    pub fn with_shutdown_grace(mut self, grace: Duration) -> Self {
        self.shutdown_grace = grace.max(Duration::from_millis(10));
        self
    }

    pub fn store(&self) -> &Arc<S> {
        &self.shared.store
    }

    pub fn active_runs_watch(&self) -> watch::Receiver<usize> {
        self.shared.active_watch_tx.subscribe()
    }

    pub fn lifecycle_recovery_watch(&self) -> watch::Receiver<bool> {
        self.shared.degraded.subscribe()
    }

    pub fn active_run_count(&self) -> usize {
        self.shared.active_count.load(Ordering::SeqCst)
    }

    pub fn in_flight_start_count(&self) -> usize {
        lock_gate(&self.shared).in_flight_starts
    }

    pub fn has_pending_work(&self) -> bool {
        let gate = lock_gate(&self.shared);
        self.active_run_count() > 0 || gate.in_flight_starts > 0 || gate.in_flight_cancels > 0
    }

    pub fn is_degraded(&self) -> bool {
        self.shared.degraded.is_triggered()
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

    pub async fn get_stream_output_page(
        &self,
        run_id: RunId,
        after_byte: Option<u64>,
        max_bytes: Option<u32>,
    ) -> Result<StreamOutputPage, ServiceError> {
        let max_bytes = max_bytes.unwrap_or(DEFAULT_RUN_OUTPUT_PAGE_BYTES as u32);
        if max_bytes == 0 || max_bytes as usize > MAX_RUN_OUTPUT_PAGE_BYTES {
            return Err(ServiceError::InvalidInput("max_bytes must be 1..=32768"));
        }
        Ok(self
            .shared
            .store
            .get_stream_output_page(run_id, after_byte.unwrap_or(0), max_bytes as usize)
            .await?)
    }

    pub async fn start_profile_stream(
        &self,
        input: StartProfileStreamInput,
    ) -> Result<(Run, bool), ServiceError> {
        let Some(profiles) = self.profiles.clone() else {
            return Err(ServiceError::Unavailable);
        };
        let key_owned = input.request_key.trim().to_owned();
        if key_owned.is_empty() || input.request_key.len() > MAX_REQUEST_KEY_BYTES {
            return Err(ServiceError::InvalidInput(
                "request_key must be 1..=128 bytes",
            ));
        }
        if input.prompt.trim().is_empty() || input.prompt.len() > MAX_PROMPT_BYTES {
            return Err(ServiceError::InvalidInput(
                "prompt must be non-empty and at most 16 KiB",
            ));
        }
        validate_profile_id(&input.profile_id).map_err(|e| ServiceError::InvalidInput(e.0))?;
        if input.expected_base_url.is_empty()
            || input.expected_base_url.len() > MAX_BASE_URL_BYTES
            || input.expected_profile_revision.is_empty()
            || input.expected_profile_revision.len() > 128
            || input.expected_store_identity.is_empty()
            || input.expected_store_identity.len() > 512
        {
            return Err(ServiceError::InvalidInput("invalid selection precondition"));
        }
        if input.max_output_tokens == Some(0) {
            return Err(ServiceError::InvalidInput(
                "max_output_tokens must be positive",
            ));
        }
        if input.expected_store_identity != profiles.store_key() {
            return Err(ServiceError::StoreIdentityMismatch);
        }
        let canonical_base = normalize_base_url(&input.expected_base_url)
            .map_err(|_| ServiceError::InvalidInput("expected_base_url is not canonical"))?;
        if canonical_base != input.expected_base_url {
            return Err(ServiceError::InvalidInput(
                "expected_base_url is not canonical",
            ));
        }

        {
            let mut gate = lock_gate(&self.shared);
            if gate.shutting_down {
                return Err(ServiceError::ShuttingDown);
            }
            gate.in_flight_starts += 1;
            self.shared
                .in_flight_watch_tx
                .send_replace(gate.in_flight_starts + gate.in_flight_cancels);
        }

        let shared = Arc::clone(&self.shared);
        let registry = Arc::clone(&self.registry);
        let stream_config = self.stream_config.clone();
        let mut clean_input = input;
        clean_input.request_key = key_owned;
        let payload = profile_stream_payload(&clean_input);
        let (result_tx, result_rx) = oneshot::channel();

        tokio::spawn(async move {
            let _guard = InFlightStartGuard {
                shared: Arc::clone(&shared),
            };
            let result = start_and_supervise_profile_stream(
                &shared,
                &profiles,
                &registry,
                &stream_config,
                clean_input,
                payload,
            )
            .await;
            let _ = result_tx.send(result);
        });

        result_rx.await.map_err(|_| ServiceError::Unavailable)?
    }

    pub async fn preview_conversation_turn(
        &self,
        input: ConversationPreviewInput,
    ) -> Result<ConversationPreviewOutcome, ServiceError> {
        let Some(profiles) = self.profiles.clone() else {
            return Err(ServiceError::Unavailable);
        };
        let budget = validate_conversation_common(
            &input.prompt,
            &input.profile_id,
            &input.expected_base_url,
            &input.expected_profile_revision,
            &input.expected_store_identity,
            profiles.store_key(),
            input.max_context_bytes,
            input.max_context_turns,
            input.max_estimated_tokens,
        )?;

        let snapshot = profiles.validated_snapshot(&input.profile_id).await?;
        if snapshot.base_url() != input.expected_base_url {
            return Err(ServiceError::Conflict(
                "profile endpoint changed or does not match expected_base_url",
            ));
        }
        if snapshot.revision() != input.expected_profile_revision {
            return Err(ServiceError::Conflict(
                "profile revision changed; reload profile and retry",
            ));
        }

        let assembled = assemble_conversation_context(
            &self.shared.store,
            &input.session_id,
            &input.prompt,
            budget,
        )
        .await?;
        let destination_changed = assembled.destination_changed(
            snapshot.profile_id(),
            snapshot.protocol().as_str(),
            snapshot.model(),
            snapshot.base_url(),
        );
        let requires_consent = destination_changed && !assembled.meta.included_run_ids.is_empty();
        let prior_destinations = assembled.prior_destinations();

        Ok(ConversationPreviewOutcome {
            profile_id: snapshot.profile_id().to_owned(),
            model: snapshot.model().to_owned(),
            protocol: snapshot.protocol().as_str().to_owned(),
            base_url: snapshot.base_url().to_owned(),
            profile_revision: snapshot.revision().to_owned(),
            context: assembled.meta,
            destination_changed,
            requires_consent,
            prior_destinations,
        })
    }

    pub async fn start_conversation_turn(
        &self,
        input: ConversationTurnInput,
    ) -> Result<StartConversationTurnOutcome, ServiceError> {
        let Some(profiles) = self.profiles.clone() else {
            return Err(ServiceError::Unavailable);
        };
        let key_owned = input.request_key.trim().to_owned();
        if key_owned.is_empty() || input.request_key.len() > MAX_REQUEST_KEY_BYTES {
            return Err(ServiceError::InvalidInput(
                "request_key must be 1..=128 bytes",
            ));
        }
        if input.max_output_tokens == Some(0) {
            return Err(ServiceError::InvalidInput(
                "max_output_tokens must be positive",
            ));
        }
        let budget = validate_conversation_common(
            &input.prompt,
            &input.profile_id,
            &input.expected_base_url,
            &input.expected_profile_revision,
            &input.expected_store_identity,
            profiles.store_key(),
            input.max_context_bytes,
            input.max_context_turns,
            input.max_estimated_tokens,
        )?;
        validate_optional_hash64(&input.expected_context_hash)?;
        validate_optional_hash64(&input.expected_history_watermark)?;
        if let Some(consent) = &input.history_consent
            && (!is_hex64(&consent.context_hash)
                || !is_hex64(&consent.history_watermark)
                || consent.session_id.is_empty()
                || consent.target_profile_id.is_empty()
                || consent.target_profile_revision.is_empty()
                || consent.target_protocol.is_empty()
                || consent.target_base_url.is_empty()
                || consent.target_model.is_empty()
                || consent.store_identity.is_empty())
        {
            return Err(ServiceError::InvalidInput(
                "history_consent fields or hash format are invalid",
            ));
        }

        {
            let mut gate = lock_gate(&self.shared);
            if gate.shutting_down {
                return Err(ServiceError::ShuttingDown);
            }
            gate.in_flight_starts += 1;
            self.shared
                .in_flight_watch_tx
                .send_replace(gate.in_flight_starts + gate.in_flight_cancels);
        }

        let stripe_idx = (fnv1a64(input.session_id.as_str().as_bytes())
            % self.shared.admission_stripes.len() as u64) as usize;
        let stripe = Arc::clone(&self.shared.admission_stripes[stripe_idx]);
        let shared = Arc::clone(&self.shared);
        let registry = Arc::clone(&self.registry);
        let stream_config = self.stream_config.clone();
        let mut clean_input = input;
        clean_input.request_key = key_owned;
        let payload = conversation_turn_payload(&clean_input, budget);
        let (result_tx, result_rx) = oneshot::channel();

        tokio::spawn(async move {
            let _guard = InFlightStartGuard {
                shared: Arc::clone(&shared),
            };
            let _session_guard = stripe.lock().await;
            let result = start_and_supervise_conversation_turn(
                &shared,
                &profiles,
                &registry,
                &stream_config,
                budget,
                clean_input,
                payload,
            )
            .await;
            let _ = result_tx.send(result);
        });

        result_rx.await.map_err(|_| ServiceError::Unavailable)?
    }

    pub async fn lookup_conversation_turn(
        &self,
        session_id: SessionId,
        request_key: &str,
        expected_store_identity: &str,
    ) -> Result<Option<ConversationTurnLookup>, ServiceError> {
        let Some(profiles) = self.profiles.as_ref() else {
            return Err(ServiceError::Unavailable);
        };
        if expected_store_identity != profiles.store_key() {
            return Err(ServiceError::StoreIdentityMismatch);
        }
        if request_key.trim().is_empty() || request_key.len() > MAX_REQUEST_KEY_BYTES {
            return Err(ServiceError::InvalidInput(
                "request_key must be 1..=128 bytes",
            ));
        }
        let key = request_key.trim();
        let Some(run) =
            get_run_by_key_reconcile(&self.shared.store, &session_id, key, WRITE_RETRY_BUDGET)
                .await?
        else {
            return Ok(None);
        };
        let Some(context) =
            get_turn_context_reconcile(&self.shared.store, &run.id, WRITE_RETRY_BUDGET)
                .await
                .map_err(ServiceError::from)?
        else {
            return Ok(None);
        };
        let fields = parse_conversation_turn_payload(&run.request_payload)
            .ok_or(ServiceError::Unavailable)?;
        let max_output_tokens = if fields[3] == "none" {
            None
        } else {
            let parsed = fields[3]
                .parse::<u32>()
                .ok()
                .filter(|v| *v > 0)
                .ok_or(ServiceError::Unavailable)?;
            Some(parsed)
        };
        let budget = ChatContextBudget {
            max_bytes: fields[5].parse().map_err(|_| ServiceError::Unavailable)?,
            max_turns: fields[6].parse().map_err(|_| ServiceError::Unavailable)?,
            max_estimated_tokens: fields[7].parse().map_err(|_| ServiceError::Unavailable)?,
        };
        let selection = run.selection.as_ref().ok_or(ServiceError::Unavailable)?;
        if fields[0] != selection.profile_id
            || fields[1] != selection.base_url
            || fields[2].is_empty()
            || fields[4] != run.prompt
            || context.run_id != run.id
            || context.meta.max_bytes != budget.max_bytes
            || context.meta.max_turns != budget.max_turns
            || context.meta.max_estimated_tokens != budget.max_estimated_tokens
        {
            return Err(ServiceError::Unavailable);
        }
        Ok(Some(ConversationTurnLookup {
            run,
            context,
            profile_id: fields[0].clone(),
            expected_base_url: fields[1].clone(),
            expected_profile_revision: fields[2].clone(),
            max_output_tokens,
            budget,
        }))
    }

    pub async fn get_chat_history(
        &self,
        session_id: SessionId,
        offset: Option<u32>,
        limit: Option<u32>,
    ) -> Result<ChatHistoryPage, ServiceError> {
        let limit = limit.unwrap_or(CHAT_HISTORY_MAX_LIMIT);
        if limit == 0 || limit > CHAT_HISTORY_MAX_LIMIT {
            return Err(ServiceError::InvalidInput("history limit must be 1..=10"));
        }
        Ok(self
            .shared
            .store
            .list_chat_history(session_id, offset.unwrap_or(0), limit)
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
                .send_replace(gate.in_flight_starts + gate.in_flight_cancels);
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
        // Atomic admission under the lifecycle gate shared with shutdown: once
        // shutdown sets `shutting_down` no new cancellation persistence task can
        // be registered, and once `in_flight_cancels` is incremented it is already
        // visible to shutdown's initial drain barrier.
        {
            let mut gate = lock_gate(&self.shared);
            if gate.shutting_down {
                return Err(ServiceError::ShuttingDown);
            }
            gate.in_flight_cancels += 1;
            self.shared
                .in_flight_watch_tx
                .send_replace(gate.in_flight_starts + gate.in_flight_cancels);
        }

        // Registered in in_flight_cancels before signalling or spawning. Signal
        // immediately under the run's dispatch lock, then persist and reconcile in
        // a lifecycle-owned task that survives caller drop/abort.
        signal_active_cancel(&self.shared, &run_id);

        let shared = Arc::clone(&self.shared);
        let task_run_id = run_id.clone();
        let (result_tx, result_rx) = oneshot::channel();
        tokio::spawn(async move {
            let _guard = InFlightCancelGuard {
                shared: Arc::clone(&shared),
            };
            let result = persist_client_cancel(&shared, &task_run_id).await;
            let _ = result_tx.send(result);
        });

        result_rx.await.map_err(|_| ServiceError::Unavailable)?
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

        // Exclusive store ownership and the writer stay alive until every admitted start
        // and active worker has actually stopped and reconciled persistence. Grace
        // intervals only re-signal cancellation; they never abandon live work.
        loop {
            let mut in_flight_rx = self.shared.in_flight_watch_tx.subscribe();
            let drain_starts = async {
                loop {
                    let pending = {
                        let gate = lock_gate(&self.shared);
                        gate.in_flight_starts + gate.in_flight_cancels
                    };
                    if pending == 0 {
                        break;
                    }
                    if in_flight_rx.changed().await.is_err() {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            };
            if tokio::time::timeout(self.shutdown_grace, drain_starts)
                .await
                .is_ok()
            {
                break;
            }
            signal_active_cancels(&self.shared);
        }

        signal_active_cancels(&self.shared);
        let active_ids: Vec<RunId> = {
            let gate = lock_gate(&self.shared);
            gate.active.keys().cloned().collect()
        };
        if !active_ids.is_empty() {
            let mut cancel_set = tokio::task::JoinSet::new();
            for run_id in &active_ids {
                let store = Arc::clone(&self.shared.store);
                let run_id = run_id.clone();
                cancel_set.spawn(async move {
                    persist_cancel_retry(&store, &run_id, "daemon_shutdown", CANCEL_PERSIST_BUDGET)
                        .await
                });
            }
            let cancel_drain = async { while cancel_set.join_next().await.is_some() {} };
            tokio::pin!(cancel_drain);
            loop {
                if tokio::time::timeout(self.shutdown_grace, &mut cancel_drain)
                    .await
                    .is_ok()
                {
                    break;
                }
                signal_active_cancels(&self.shared);
            }
        }

        loop {
            let mut active_rx = self.shared.active_watch_tx.subscribe();
            let drain_workers = async {
                loop {
                    if lock_gate(&self.shared).active.is_empty() {
                        break;
                    }
                    if active_rx.changed().await.is_err() {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            };
            if tokio::time::timeout(self.shutdown_grace, drain_workers)
                .await
                .is_ok()
            {
                break;
            }
            signal_active_cancels(&self.shared);
        }

        loop {
            match self.shared.store.recover_interrupted(now_ms()).await {
                Ok(_) => break,
                Err(StorageError::Busy) => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(error) => return Err(ServiceError::from(error)),
            }
        }
        Ok(())
    }
}

fn lock_gate<S: RunStore>(shared: &ServiceShared<S>) -> MutexGuard<'_, LifecycleGate> {
    shared.gate.lock().unwrap_or_else(PoisonError::into_inner)
}

fn signal_active_cancel<S: RunStore>(shared: &ServiceShared<S>, run_id: &RunId) {
    let handle = lock_gate(shared).active.get(run_id).cloned();
    if let Some(handle) = handle {
        let _dispatch_guard = handle
            .dispatch_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let _ = handle.cancel_tx.send(true);
    }
}

fn signal_active_cancels<S: RunStore>(shared: &ServiceShared<S>) {
    let handles: Vec<ActiveRegistration> = lock_gate(shared).active.values().cloned().collect();
    for handle in handles {
        let _dispatch_guard = handle
            .dispatch_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let _ = handle.cancel_tx.send(true);
    }
}

fn is_shutting_down<S: RunStore>(shared: &ServiceShared<S>) -> bool {
    lock_gate(shared).shutting_down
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
            .send_replace(gate.in_flight_starts + gate.in_flight_cancels);
    }
}

struct InFlightCancelGuard<S: RunStore + 'static> {
    shared: Arc<ServiceShared<S>>,
}

impl<S: RunStore + 'static> Drop for InFlightCancelGuard<S> {
    fn drop(&mut self) {
        let mut gate = lock_gate(&self.shared);
        gate.in_flight_cancels = gate.in_flight_cancels.saturating_sub(1);
        self.shared
            .in_flight_watch_tx
            .send_replace(gate.in_flight_starts + gate.in_flight_cancels);
    }
}

async fn persist_client_cancel<S: RunStore>(
    shared: &Arc<ServiceShared<S>>,
    run_id: &RunId,
) -> Result<Run, ServiceError> {
    let deadline = tokio::time::Instant::now() + CANCEL_PERSIST_BUDGET;
    let mut backoff = Duration::from_millis(RETRY_INITIAL_BACKOFF_MS);
    loop {
        match shared
            .store
            .cancel_run(run_id.clone(), "cancelled_by_client".to_owned(), now_ms())
            .await
        {
            Ok(run) if run.state.is_terminal() => {
                signal_active_cancel(shared, run_id);
                return Ok(run);
            }
            Ok(_) => {}
            Err(StorageError::NotFound(entity)) => return Err(ServiceError::NotFound(entity)),
            Err(error) => {
                if let Ok((run, _)) = shared
                    .store
                    .get_run_with_messages(run_id.clone(), 0, 1)
                    .await
                    && run.state.is_terminal()
                {
                    signal_active_cancel(shared, run_id);
                    return Ok(run);
                }
                let _ = error;
            }
        }
        signal_active_cancel(shared, run_id);
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(ServiceError::Unavailable);
        }
        tokio::time::sleep(backoff.min(deadline.saturating_duration_since(now))).await;
        backoff = next_backoff(backoff);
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
        let gate_closed = is_shutting_down(shared);
        if gate_closed {
            if !persist_cancel_retry(
                &shared.store,
                &record.run.id,
                "daemon_shutdown",
                CANCEL_PERSIST_BUDGET,
            )
            .await
            {
                shared.degraded.trigger();
            }
            let (run, _) = shared
                .store
                .get_run_with_messages(record.run.id.clone(), 0, 1)
                .await
                .map_err(ServiceError::from)?;
            return Ok((run, true));
        }
        let (cancel_tx, cancel_rx) = watch::channel(false);
        {
            let mut gate = lock_gate(shared);
            gate.active.insert(
                record.run.id.clone(),
                ActiveRegistration {
                    cancel_tx,
                    dispatch_lock: Arc::new(Mutex::new(())),
                },
            );
            let count = gate.active.len();
            shared.active_count.store(count, Ordering::SeqCst);
            shared.active_watch_tx.send_replace(count);
        }

        let runner = MockRunner {
            store: Arc::clone(&shared.store),
            provider: Arc::clone(&shared.provider),
            degraded: shared.degraded.clone(),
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
    degraded: LifecycleSignal,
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
        runner.degraded.trigger();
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
        runner.degraded.trigger();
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

fn profile_stream_payload(input: &StartProfileStreamInput) -> String {
    let mut payload = String::from("aq-profile-stream-v1|");
    let token_limit = input
        .max_output_tokens
        .map_or_else(|| "none".to_owned(), |v| v.to_string());
    for field in [
        input.profile_id.as_str(),
        input.expected_base_url.as_str(),
        input.expected_profile_revision.as_str(),
        token_limit.as_str(),
        input.prompt.as_str(),
    ] {
        payload.push_str(&field.len().to_string());
        payload.push(':');
        payload.push_str(field);
        payload.push('|');
    }
    payload
}

fn map_registry_build_error(error: ProviderRegistryError) -> ServiceError {
    match error {
        ProviderRegistryError::MissingCredential => {
            ServiceError::InvalidInput("profile credential is not configured")
        }
        ProviderRegistryError::InvalidCredential => {
            ServiceError::InvalidInput("profile credential is invalid")
        }
        ProviderRegistryError::AdapterNotImplemented(_)
        | ProviderRegistryError::ProtocolNotRegistered(_) => {
            ServiceError::InvalidInput("profile protocol adapter is not implemented")
        }
        ProviderRegistryError::UnsupportedCapability(_) => {
            ServiceError::InvalidInput("provider does not support streaming capability")
        }
        ProviderRegistryError::InvalidSnapshot(_) => {
            ServiceError::InvalidInput("profile snapshot is invalid")
        }
        ProviderRegistryError::HttpClientUnavailable => ServiceError::Unavailable,
        ProviderRegistryError::DuplicateRegistration(_) => {
            ServiceError::InvalidInput("provider registration conflict")
        }
    }
}

async fn get_run_by_key_reconcile<S: RunStore>(
    store: &Arc<S>,
    session_id: &SessionId,
    key: &str,
    budget: Duration,
) -> Result<Option<Run>, ServiceError> {
    let deadline = tokio::time::Instant::now() + budget;
    let mut backoff = Duration::from_millis(RETRY_INITIAL_BACKOFF_MS);
    loop {
        match store.get_run_by_key(session_id.clone(), key).await {
            Ok(found) => return Ok(found),
            Err(StorageError::Busy | StorageError::WriterUnavailable) => {}
            Err(error) => return Err(ServiceError::from(error)),
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(ServiceError::Unavailable);
        }
        tokio::time::sleep(backoff.min(deadline.saturating_duration_since(now))).await;
        backoff = next_backoff(backoff);
    }
}

async fn get_turn_context_reconcile<S: RunStore>(
    store: &Arc<S>,
    run_id: &RunId,
    budget: Duration,
) -> Result<Option<TurnContextRecord>, StorageError> {
    let deadline = tokio::time::Instant::now() + budget;
    let mut backoff = Duration::from_millis(RETRY_INITIAL_BACKOFF_MS);
    loop {
        match store.get_turn_context(run_id.clone()).await {
            Ok(found) => return Ok(found),
            Err(error @ (StorageError::Busy | StorageError::WriterUnavailable)) => {
                let now = tokio::time::Instant::now();
                if now >= deadline {
                    return Err(error);
                }
                tokio::time::sleep(backoff.min(deadline.saturating_duration_since(now))).await;
                backoff = next_backoff(backoff);
            }
            Err(error) => return Err(error),
        }
    }
}

async fn start_and_supervise_profile_stream<S: RunStore + 'static>(
    shared: &Arc<ServiceShared<S>>,
    profiles: &Arc<ProfileService<S>>,
    registry: &Arc<ProviderRegistry>,
    stream_config: &StreamRunConfig,
    input: StartProfileStreamInput,
    payload: String,
) -> Result<(Run, bool), ServiceError> {
    if let Some(existing) = get_run_by_key_reconcile(
        &shared.store,
        &input.session_id,
        &input.request_key,
        WRITE_RETRY_BUDGET,
    )
    .await?
    {
        if existing.request_payload != payload {
            return Err(ServiceError::IdempotencyConflict);
        }
        return Ok((existing, false));
    }
    if is_shutting_down(shared) {
        return Err(ServiceError::ShuttingDown);
    }

    let snapshot = profiles.validated_snapshot(&input.profile_id).await?;
    if snapshot.base_url() != input.expected_base_url {
        return Err(ServiceError::Conflict(
            "profile endpoint changed or does not match expected_base_url",
        ));
    }
    if snapshot.revision() != input.expected_profile_revision {
        return Err(ServiceError::Conflict(
            "profile revision changed; reload profile and retry",
        ));
    }
    if !snapshot.capabilities().streaming {
        return Err(ServiceError::InvalidInput(
            "profile streaming capability is disabled",
        ));
    }

    let binding = profiles.resolve_snapshot_credential(&snapshot).await?;
    if is_shutting_down(shared) {
        return Err(ServiceError::ShuttingDown);
    }
    let registry_for_build = Arc::clone(registry);
    let provider =
        tokio::task::spawn_blocking(move || registry_for_build.build_for_binding(&binding))
            .await
            .map_err(|_| ServiceError::Unavailable)?
            .map_err(map_registry_build_error)?;
    if is_shutting_down(shared) {
        return Err(ServiceError::ShuttingDown);
    }
    if !provider.capabilities().streaming {
        return Err(ServiceError::InvalidInput("provider streaming is disabled"));
    }

    let model = snapshot.model().to_owned();
    let request = ModelRequest {
        model: model.clone(),
        messages: vec![Message::user(input.prompt.clone())],
        max_output_tokens: input.max_output_tokens,
    };
    let candidate_run_id = RunId::new(unique_id("run")).map_err(|_| ServiceError::Unavailable)?;
    let params = CreateStreamRunParams {
        run_id: candidate_run_id.clone(),
        session_id: input.session_id.clone(),
        request_key: input.request_key.clone(),
        request_payload: payload.clone(),
        prompt: input.prompt.clone(),
        selection: RunSelection {
            profile_id: snapshot.profile_id().to_owned(),
            protocol: snapshot.protocol().as_str().to_owned(),
            model,
            base_url: snapshot.base_url().to_owned(),
        },
        now_ms: now_ms(),
    };

    let record = match shared.store.start_stream_run_record(params).await {
        Ok(record) => record,
        Err(first_error) => {
            let budget = match &first_error {
                StorageError::Busy | StorageError::WriterUnavailable => WRITE_RETRY_BUDGET,
                _ => Duration::from_millis(500),
            };
            match get_run_by_key_reconcile(
                &shared.store,
                &input.session_id,
                &input.request_key,
                budget,
            )
            .await
            {
                Ok(Some(existing)) => {
                    if existing.request_payload != payload {
                        return Err(ServiceError::IdempotencyConflict);
                    }
                    if existing.id != candidate_run_id {
                        return Ok((existing, false));
                    }
                    auqaflow_core::StartRunRecord {
                        run: existing,
                        created: true,
                    }
                }
                Ok(None) => return Err(ServiceError::from(first_error)),
                Err(_) => {
                    shared.degraded.trigger();
                    return Err(ServiceError::Unavailable);
                }
            }
        }
    };

    if !record.created {
        return Ok((record.run, false));
    }

    if record.created {
        let mut registration_to_spawn = None;
        let mut cancelled_by_shutdown = false;
        {
            let mut gate = lock_gate(shared);
            if gate.shutting_down {
                cancelled_by_shutdown = true;
            } else if record.run.state == RunState::Queued
                && !gate.active.contains_key(&record.run.id)
            {
                let (cancel_tx, cancel_rx) = watch::channel(false);
                let dispatch_lock = Arc::new(Mutex::new(()));
                gate.active.insert(
                    record.run.id.clone(),
                    ActiveRegistration {
                        cancel_tx,
                        dispatch_lock: Arc::clone(&dispatch_lock),
                    },
                );
                let count = gate.active.len();
                shared.active_count.store(count, Ordering::SeqCst);
                shared.active_watch_tx.send_replace(count);
                registration_to_spawn = Some((cancel_rx, dispatch_lock));
            }
        }

        if cancelled_by_shutdown {
            if !persist_cancel_retry(
                &shared.store,
                &record.run.id,
                "daemon_shutdown",
                CANCEL_PERSIST_BUDGET,
            )
            .await
            {
                shared.degraded.trigger();
            }
            let (run, _) = shared
                .store
                .get_run_with_messages(record.run.id.clone(), 0, 1)
                .await
                .map_err(ServiceError::from)?;
            return Ok((run, true));
        }

        if let Some((cancel_rx, dispatch_lock)) = registration_to_spawn {
            spawn_stream_worker(
                shared,
                record.run.id.clone(),
                provider,
                request,
                stream_config.clone(),
                cancel_rx,
                dispatch_lock,
            );
        }
    }

    Ok((record.run, true))
}

#[allow(clippy::too_many_arguments)]
fn spawn_stream_worker<S: RunStore + 'static>(
    shared: &Arc<ServiceShared<S>>,
    run_id: RunId,
    provider: Arc<dyn Provider>,
    request: ModelRequest,
    stream_config: StreamRunConfig,
    cancel_rx: watch::Receiver<bool>,
    dispatch_lock: Arc<Mutex<()>>,
) {
    let runner_store = Arc::clone(&shared.store);
    let runner_degraded = shared.degraded.clone();
    let task_shared = Arc::clone(shared);
    let mut supervisor_cancel_rx = cancel_rx.clone();
    tokio::spawn(async move {
        let _guard = ActiveTaskGuard {
            run_id: run_id.clone(),
            shared: task_shared,
        };
        let worker_store = Arc::clone(&runner_store);
        let worker_degraded = runner_degraded.clone();
        let worker_run_id = run_id.clone();
        let worker = tokio::spawn(async move {
            run_profile_stream_execution(
                worker_store,
                worker_degraded,
                worker_run_id,
                provider,
                request,
                stream_config,
                StreamControl {
                    cancel_rx,
                    dispatch_lock,
                },
            )
            .await;
        });
        if worker.await.is_err() {
            handle_unexpected_worker_exit(
                &runner_store,
                &runner_degraded,
                &run_id,
                &mut supervisor_cancel_rx,
            )
            .await;
        }
    });
}

fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in bytes {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

#[allow(clippy::too_many_arguments)]
fn validate_conversation_common(
    prompt: &str,
    profile_id: &str,
    expected_base_url: &str,
    expected_profile_revision: &str,
    expected_store_identity: &str,
    store_key: &str,
    max_context_bytes: Option<u64>,
    max_context_turns: Option<u32>,
    max_estimated_tokens: Option<u64>,
) -> Result<ChatContextBudget, ServiceError> {
    if prompt.trim().is_empty() || prompt.len() > MAX_PROMPT_BYTES {
        return Err(ServiceError::InvalidInput(
            "prompt must be non-empty and at most 16 KiB",
        ));
    }
    validate_profile_id(profile_id).map_err(|e| ServiceError::InvalidInput(e.0))?;
    if expected_base_url.is_empty()
        || expected_base_url.len() > MAX_BASE_URL_BYTES
        || expected_profile_revision.is_empty()
        || expected_profile_revision.len() > 128
        || expected_store_identity.is_empty()
        || expected_store_identity.len() > 512
    {
        return Err(ServiceError::InvalidInput("invalid selection precondition"));
    }
    if expected_store_identity != store_key {
        return Err(ServiceError::StoreIdentityMismatch);
    }
    let canonical_base = normalize_base_url(expected_base_url)
        .map_err(|_| ServiceError::InvalidInput("expected_base_url is not canonical"))?;
    if canonical_base != expected_base_url {
        return Err(ServiceError::InvalidInput(
            "expected_base_url is not canonical",
        ));
    }
    ChatContextBudget::resolve(max_context_bytes, max_context_turns, max_estimated_tokens)
        .map_err(ServiceError::InvalidInput)
}

fn validate_optional_hash64(value: &Option<String>) -> Result<(), ServiceError> {
    if let Some(raw) = value
        && (raw.len() != CHAT_HASH_HEX_LEN || !raw.chars().all(|c| c.is_ascii_hexdigit()))
    {
        return Err(ServiceError::InvalidInput(
            "hash preconditions must be 64 hex characters",
        ));
    }
    Ok(())
}

fn conversation_turn_payload(input: &ConversationTurnInput, budget: ChatContextBudget) -> String {
    let mut payload = String::from("aq-chat-turn-v1|");
    let token_limit = input
        .max_output_tokens
        .map_or_else(|| "none".to_owned(), |v| v.to_string());
    let budget_fields = [
        budget.max_bytes.to_string(),
        budget.max_turns.to_string(),
        budget.max_estimated_tokens.to_string(),
    ];
    for field in [
        input.profile_id.as_str(),
        input.expected_base_url.as_str(),
        input.expected_profile_revision.as_str(),
        token_limit.as_str(),
        input.prompt.as_str(),
        budget_fields[0].as_str(),
        budget_fields[1].as_str(),
        budget_fields[2].as_str(),
    ] {
        payload.push_str(&field.len().to_string());
        payload.push(':');
        payload.push_str(field);
        payload.push('|');
    }
    payload
}

fn is_hex64(value: &str) -> bool {
    value.len() == CHAT_HASH_HEX_LEN && value.chars().all(|c| c.is_ascii_hexdigit())
}

fn parse_conversation_turn_payload(payload: &str) -> Option<[String; 8]> {
    let mut rest = payload.strip_prefix("aq-chat-turn-v1|")?;
    let mut fields = Vec::with_capacity(8);
    for _ in 0..8 {
        let (len_raw, tail) = rest.split_once(':')?;
        if len_raw.is_empty() || !len_raw.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let len: usize = len_raw.parse().ok()?;
        if tail.len() <= len || !tail.is_char_boundary(len) || tail.as_bytes()[len] != b'|' {
            return None;
        }
        fields.push(tail[..len].to_owned());
        rest = &tail[len + 1..];
    }
    if rest.is_empty() {
        fields.try_into().ok()
    } else {
        None
    }
}

#[allow(clippy::too_many_arguments)]
fn history_consent_service_error(
    meta: &auqaflow_core::TurnContextMeta,
    snapshot: &auqaflow_core::ValidatedProfileSnapshot,
    session_id: &SessionId,
    store_identity: &str,
    prior_destinations: Vec<RunSelection>,
) -> ServiceError {
    ServiceError::HistoryConsentRequired {
        details: Box::new(HistoryConsentDetails {
            context_hash: meta.context_hash.clone(),
            history_watermark: meta.history_watermark.clone(),
            session_id: session_id.as_str().to_owned(),
            target_profile_id: snapshot.profile_id().to_owned(),
            target_profile_revision: snapshot.revision().to_owned(),
            target_protocol: snapshot.protocol().as_str().to_owned(),
            target_base_url: snapshot.base_url().to_owned(),
            target_model: snapshot.model().to_owned(),
            store_identity: store_identity.to_owned(),
            prior_destinations,
        }),
    }
}

fn consent_matches(
    consent: &HistoryConsentInput,
    meta: &auqaflow_core::TurnContextMeta,
    snapshot: &auqaflow_core::ValidatedProfileSnapshot,
    session_id: &SessionId,
    store_identity: &str,
) -> bool {
    consent.confirm_share
        && consent.context_hash == meta.context_hash
        && consent.history_watermark == meta.history_watermark
        && consent.session_id == session_id.as_str()
        && consent.target_profile_id == snapshot.profile_id()
        && consent.target_profile_revision == snapshot.revision()
        && consent.target_protocol == snapshot.protocol().as_str()
        && consent.target_base_url == snapshot.base_url()
        && consent.target_model == snapshot.model()
        && consent.store_identity == store_identity
}

async fn start_and_supervise_conversation_turn<S: RunStore + 'static>(
    shared: &Arc<ServiceShared<S>>,
    profiles: &Arc<ProfileService<S>>,
    registry: &Arc<ProviderRegistry>,
    stream_config: &StreamRunConfig,
    budget: ChatContextBudget,
    input: ConversationTurnInput,
    payload: String,
) -> Result<StartConversationTurnOutcome, ServiceError> {
    if let Some(existing) = get_run_by_key_reconcile(
        &shared.store,
        &input.session_id,
        &input.request_key,
        WRITE_RETRY_BUDGET,
    )
    .await?
    {
        if existing.request_payload != payload {
            return Err(ServiceError::IdempotencyConflict);
        }
        let context = get_turn_context_reconcile(&shared.store, &existing.id, WRITE_RETRY_BUDGET)
            .await
            .map_err(ServiceError::from)?
            .ok_or(ServiceError::Unavailable)?;
        return Ok(StartConversationTurnOutcome {
            run: existing,
            created: false,
            context,
            expected_profile_revision: input.expected_profile_revision.clone(),
        });
    }
    if is_shutting_down(shared) {
        return Err(ServiceError::ShuttingDown);
    }

    let snapshot = profiles.validated_snapshot(&input.profile_id).await?;
    if snapshot.base_url() != input.expected_base_url {
        return Err(ServiceError::Conflict(
            "profile endpoint changed or does not match expected_base_url",
        ));
    }
    if snapshot.revision() != input.expected_profile_revision {
        return Err(ServiceError::Conflict(
            "profile revision changed; reload profile and retry",
        ));
    }
    if !snapshot.capabilities().streaming {
        return Err(ServiceError::InvalidInput(
            "profile streaming capability is disabled",
        ));
    }

    let assembled =
        assemble_conversation_context(&shared.store, &input.session_id, &input.prompt, budget)
            .await?;

    if input
        .expected_context_hash
        .as_ref()
        .is_some_and(|expected| expected != &assembled.meta.context_hash)
    {
        return Err(ServiceError::Conflict(
            "context changed since preview; review and retry",
        ));
    }
    if input
        .expected_history_watermark
        .as_ref()
        .is_some_and(|expected| expected != &assembled.meta.history_watermark)
    {
        return Err(ServiceError::Conflict(
            "session history watermark changed; review and retry",
        ));
    }

    let destination_changed = assembled.destination_changed(
        snapshot.profile_id(),
        snapshot.protocol().as_str(),
        snapshot.model(),
        snapshot.base_url(),
    );
    let requires_consent = destination_changed && !assembled.meta.included_run_ids.is_empty();
    let store_identity = profiles.store_key();
    if requires_consent {
        let prior_destinations = assembled.prior_destinations();
        match &input.history_consent {
            Some(consent)
                if consent_matches(
                    consent,
                    &assembled.meta,
                    &snapshot,
                    &input.session_id,
                    store_identity,
                ) => {}
            _ => {
                return Err(history_consent_service_error(
                    &assembled.meta,
                    &snapshot,
                    &input.session_id,
                    store_identity,
                    prior_destinations,
                ));
            }
        }
    } else if let Some(consent) = &input.history_consent
        && !consent_matches(
            consent,
            &assembled.meta,
            &snapshot,
            &input.session_id,
            store_identity,
        )
    {
        return Err(ServiceError::Conflict(
            "supplied history consent is stale or does not match destination, session or profile revision",
        ));
    }

    let binding = profiles.resolve_snapshot_credential(&snapshot).await?;
    if is_shutting_down(shared) {
        return Err(ServiceError::ShuttingDown);
    }
    let registry_for_build = Arc::clone(registry);
    let provider =
        tokio::task::spawn_blocking(move || registry_for_build.build_for_binding(&binding))
            .await
            .map_err(|_| ServiceError::Unavailable)?
            .map_err(map_registry_build_error)?;
    if is_shutting_down(shared) {
        return Err(ServiceError::ShuttingDown);
    }
    if !provider.capabilities().streaming {
        return Err(ServiceError::InvalidInput("provider streaming is disabled"));
    }

    let model = snapshot.model().to_owned();
    let request = ModelRequest {
        model: model.clone(),
        messages: assembled.messages,
        max_output_tokens: input.max_output_tokens,
    };
    let candidate_run_id = RunId::new(unique_id("run")).map_err(|_| ServiceError::Unavailable)?;
    let context_record = TurnContextRecord {
        run_id: candidate_run_id.clone(),
        meta: assembled.meta,
    };
    let params = CreateTurnRunParams {
        stream: CreateStreamRunParams {
            run_id: candidate_run_id.clone(),
            session_id: input.session_id.clone(),
            request_key: input.request_key.clone(),
            request_payload: payload.clone(),
            prompt: input.prompt.clone(),
            selection: RunSelection {
                profile_id: snapshot.profile_id().to_owned(),
                protocol: snapshot.protocol().as_str().to_owned(),
                model,
                base_url: snapshot.base_url().to_owned(),
            },
            now_ms: now_ms(),
        },
        context: context_record,
    };

    let candidate_context = params.context.clone();
    let record = match shared.store.start_turn_run_record(params).await {
        Ok(record) => record,
        Err(error @ StorageError::HistoryChanged) | Err(error @ StorageError::ConcurrentTurn) => {
            return Err(ServiceError::from(error));
        }
        Err(first_error) => {
            let budget_time = match &first_error {
                StorageError::Busy | StorageError::WriterUnavailable => WRITE_RETRY_BUDGET,
                _ => Duration::from_millis(500),
            };
            match get_run_by_key_reconcile(
                &shared.store,
                &input.session_id,
                &input.request_key,
                budget_time,
            )
            .await
            {
                Ok(Some(existing)) => {
                    if existing.request_payload != payload {
                        return Err(ServiceError::IdempotencyConflict);
                    }
                    let created = existing.id == candidate_run_id;
                    let context = if created {
                        // The atomic SQL admission committed run and turn_contexts together under
                        // this candidate run_id, so its immutable context is already known.
                        candidate_context
                    } else {
                        get_turn_context_reconcile(&shared.store, &existing.id, WRITE_RETRY_BUDGET)
                            .await
                            .map_err(ServiceError::from)?
                            .ok_or(ServiceError::Unavailable)?
                    };
                    auqaflow_core::TurnRunRecord {
                        run: existing,
                        created,
                        context,
                    }
                }
                Ok(None) => return Err(ServiceError::from(first_error)),
                Err(_) => {
                    // Commit outcome remains unconfirmed; never leave a possible admitted row
                    // behind while reporting a healthy service or retrying dispatch.
                    shared.degraded.trigger();
                    return Err(ServiceError::Unavailable);
                }
            }
        }
    };

    if !record.created {
        return Ok(StartConversationTurnOutcome {
            run: record.run,
            created: false,
            context: record.context,
            expected_profile_revision: input.expected_profile_revision,
        });
    }

    let mut registration_to_spawn = None;
    let mut cancelled_by_shutdown = false;
    {
        let mut gate = lock_gate(shared);
        if gate.shutting_down {
            cancelled_by_shutdown = true;
        } else if record.run.state == RunState::Queued && !gate.active.contains_key(&record.run.id)
        {
            let (cancel_tx, cancel_rx) = watch::channel(false);
            let dispatch_lock = Arc::new(Mutex::new(()));
            gate.active.insert(
                record.run.id.clone(),
                ActiveRegistration {
                    cancel_tx,
                    dispatch_lock: Arc::clone(&dispatch_lock),
                },
            );
            let count = gate.active.len();
            shared.active_count.store(count, Ordering::SeqCst);
            shared.active_watch_tx.send_replace(count);
            registration_to_spawn = Some((cancel_rx, dispatch_lock));
        }
    }

    if cancelled_by_shutdown {
        if !persist_cancel_retry(
            &shared.store,
            &record.run.id,
            "daemon_shutdown",
            CANCEL_PERSIST_BUDGET,
        )
        .await
        {
            shared.degraded.trigger();
        }
        let (run, _) = shared
            .store
            .get_run_with_messages(record.run.id.clone(), 0, 1)
            .await
            .map_err(ServiceError::from)?;
        return Ok(StartConversationTurnOutcome {
            run,
            created: true,
            context: record.context,
            expected_profile_revision: input.expected_profile_revision,
        });
    }

    if let Some((cancel_rx, dispatch_lock)) = registration_to_spawn {
        spawn_stream_worker(
            shared,
            record.run.id.clone(),
            provider,
            request,
            stream_config.clone(),
            cancel_rx,
            dispatch_lock,
        );
    }

    Ok(StartConversationTurnOutcome {
        run: record.run,
        created: true,
        context: record.context,
        expected_profile_revision: input.expected_profile_revision,
    })
}

fn floor_char_boundary(text: &str, end: usize) -> usize {
    let mut end = end.min(text.len());
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    end
}

enum StreamStepResult {
    Progress,
    AlreadyTerminal,
    StorageFailed(&'static str),
}

struct StreamControl {
    cancel_rx: watch::Receiver<bool>,
    dispatch_lock: Arc<Mutex<()>>,
}

async fn run_profile_stream_execution<S: RunStore + 'static>(
    store: Arc<S>,
    degraded: LifecycleSignal,
    run_id: RunId,
    provider: Arc<dyn Provider>,
    request: ModelRequest,
    config: StreamRunConfig,
    control: StreamControl,
) {
    let StreamControl {
        mut cancel_rx,
        dispatch_lock,
    } = control;
    if *cancel_rx.borrow() || degraded.is_triggered() {
        ensure_stream_cancel(&store, &run_id, &degraded).await;
        return;
    }
    if !begin_stream_with_retry(&store, &run_id, &degraded, &mut cancel_rx).await {
        return;
    }

    if let Ok((run, _)) = store.get_run_with_messages(run_id.clone(), 0, 1).await
        && run.state != RunState::Running
    {
        ensure_stream_cancel(&store, &run_id, &degraded).await;
        return;
    }

    // Linearization point for dispatch vs cancel: cancel signallers set the watch
    // flag while holding `dispatch_lock`, and provider.stream() is synchronous and
    // returns a handle immediately. A cancel that acquired this lock first is seen
    // here and never starts a provider stream; a dispatch that acquired it first
    // hands its stream handle straight to the cancel-aware select loop below.
    let stream_started = {
        let _dispatch_guard = dispatch_lock.lock().unwrap_or_else(PoisonError::into_inner);
        if *cancel_rx.borrow() || degraded.is_triggered() {
            None
        } else {
            Some(provider.stream(request))
        }
    };
    let Some(mut stream) = stream_started else {
        ensure_stream_cancel(&store, &run_id, &degraded).await;
        return;
    };
    let mut committed_offset = 0u64;
    let mut pending_text = String::new();
    let mut flush_timer = tokio::time::interval_at(
        tokio::time::Instant::now() + config.flush_interval,
        config.flush_interval,
    );
    flush_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            changed = cancel_rx.changed() => {
                let _ = changed;
                if *cancel_rx.borrow() {
                    stream.cancel();
                    drop(stream);
                    ensure_stream_cancel(&store, &run_id, &degraded).await;
                    return;
                }
            }
            _ = flush_timer.tick(), if !pending_text.is_empty() => {
                match flush_stream_batch(&store, &run_id, &mut committed_offset, &mut pending_text, config.batch_max_bytes).await {
                    StreamStepResult::Progress => {}
                    StreamStepResult::AlreadyTerminal => {
                        stream.cancel();
                        return;
                    }
                    StreamStepResult::StorageFailed(reason) => {
                        stream.cancel();
                        persist_stream_storage_failure(&store, &degraded, &run_id, reason).await;
                        return;
                    }
                }
            }
            item = stream.next() => {
                match item {
                    Some(Ok(StreamEvent::TextDelta(delta))) => {
                        let used = committed_offset
                            .saturating_add(pending_text.len() as u64);
                        let remaining = (config.max_output_bytes as u64).saturating_sub(used);
                        if delta.len() as u64 > remaining {
                            let take = floor_char_boundary(&delta, remaining as usize);
                            pending_text.push_str(&delta[..take]);
                            if !drain_pending_before_finalize(
                                &store,
                                &degraded,
                                &run_id,
                                &mut stream,
                                &mut committed_offset,
                                &mut pending_text,
                                config.batch_max_bytes,
                            )
                            .await
                            {
                                return;
                            }
                            stream.cancel();
                            finalize_stream_with_retry(
                                &store,
                                &degraded,
                                StreamFinalizeRequest {
                                    run_id: run_id.clone(),
                                    expected: vec![RunState::Running],
                                    to_state: RunState::Failed,
                                    finish_reason: Some("output_limit".to_owned()),
                                    stop_reason: "run_output_limit".to_owned(),
                                    input_tokens: None,
                                    output_tokens: None,
                                    tail_text: None,
                                    now_ms: now_ms(),
                                },
                            )
                            .await;
                            return;
                        }
                        pending_text.push_str(&delta);
                        while pending_text.len() >= config.batch_max_bytes {
                            match flush_stream_batch(&store, &run_id, &mut committed_offset, &mut pending_text, config.batch_max_bytes).await {
                                StreamStepResult::Progress => {}
                                StreamStepResult::AlreadyTerminal => {
                                    stream.cancel();
                                    return;
                                }
                                StreamStepResult::StorageFailed(reason) => {
                                    stream.cancel();
                                    persist_stream_storage_failure(&store, &degraded, &run_id, reason).await;
                                    return;
                                }
                            }
                        }
                    }
                    Some(Ok(StreamEvent::Finished(completion))) => {
                        let (to_state, stop_reason, finish_reason) = match completion.finish_reason {
                            FinishReason::Stop => (RunState::Succeeded, "completed", Some("stop".to_owned())),
                            FinishReason::MaxTokens => (RunState::Succeeded, "max_tokens", Some("max_tokens".to_owned())),
                            FinishReason::Incomplete => (RunState::Failed, "provider_incomplete", Some("incomplete".to_owned())),
                            FinishReason::Cancelled => (RunState::Cancelled, "provider_cancelled", Some("cancelled".to_owned())),
                        };
                        let (input_tokens, output_tokens) = completion
                            .usage
                            .map_or((None, None), |u| (Some(u.input_tokens), Some(u.output_tokens)));
                        if !drain_pending_before_finalize(
                            &store,
                            &degraded,
                            &run_id,
                            &mut stream,
                            &mut committed_offset,
                            &mut pending_text,
                            config.batch_max_bytes,
                        )
                        .await
                        {
                            return;
                        }
                        finalize_stream_with_retry(
                            &store,
                            &degraded,
                            StreamFinalizeRequest {
                                run_id: run_id.clone(),
                                expected: vec![RunState::Running],
                                to_state,
                                finish_reason,
                                stop_reason: stop_reason.to_owned(),
                                input_tokens,
                                output_tokens,
                                tail_text: None,
                                now_ms: now_ms(),
                            },
                        )
                        .await;
                        return;
                    }
                    Some(Err(error)) => {
                        let reason = sanitized_provider_reason(&error);
                        if !drain_pending_before_finalize(
                            &store,
                            &degraded,
                            &run_id,
                            &mut stream,
                            &mut committed_offset,
                            &mut pending_text,
                            config.batch_max_bytes,
                        )
                        .await
                        {
                            return;
                        }
                        finalize_stream_with_retry(
                            &store,
                            &degraded,
                            StreamFinalizeRequest {
                                run_id: run_id.clone(),
                                expected: vec![RunState::Running],
                                to_state: RunState::Failed,
                                finish_reason: None,
                                stop_reason: reason.to_owned(),
                                input_tokens: None,
                                output_tokens: None,
                                tail_text: None,
                                now_ms: now_ms(),
                            },
                        )
                        .await;
                        return;
                    }
                    None => {
                        if !drain_pending_before_finalize(
                            &store,
                            &degraded,
                            &run_id,
                            &mut stream,
                            &mut committed_offset,
                            &mut pending_text,
                            config.batch_max_bytes,
                        )
                        .await
                        {
                            return;
                        }
                        finalize_stream_with_retry(
                            &store,
                            &degraded,
                            StreamFinalizeRequest {
                                run_id: run_id.clone(),
                                expected: vec![RunState::Running],
                                to_state: RunState::Failed,
                                finish_reason: None,
                                stop_reason: "provider_unavailable".to_owned(),
                                input_tokens: None,
                                output_tokens: None,
                                tail_text: None,
                                now_ms: now_ms(),
                            },
                        )
                        .await;
                        return;
                    }
                }
            }
        }
    }
}

async fn drain_pending_stream<S: RunStore>(
    store: &Arc<S>,
    run_id: &RunId,
    committed_offset: &mut u64,
    pending_text: &mut String,
    batch_max_bytes: usize,
) -> StreamStepResult {
    while !pending_text.is_empty() {
        match flush_stream_batch(
            store,
            run_id,
            committed_offset,
            pending_text,
            batch_max_bytes,
        )
        .await
        {
            StreamStepResult::Progress => {}
            other => return other,
        }
    }
    StreamStepResult::Progress
}

async fn drain_pending_before_finalize<S: RunStore>(
    store: &Arc<S>,
    degraded: &LifecycleSignal,
    run_id: &RunId,
    stream: &mut auqaflow_core::ProviderStream,
    committed_offset: &mut u64,
    pending_text: &mut String,
    batch_max_bytes: usize,
) -> bool {
    match drain_pending_stream(
        store,
        run_id,
        committed_offset,
        pending_text,
        batch_max_bytes,
    )
    .await
    {
        StreamStepResult::Progress => true,
        StreamStepResult::AlreadyTerminal => {
            stream.cancel();
            false
        }
        StreamStepResult::StorageFailed(reason) => {
            stream.cancel();
            persist_stream_storage_failure(store, degraded, run_id, reason).await;
            false
        }
    }
}

fn floor_batch_prefix(text: &str, max_bytes: usize) -> usize {
    let end = floor_char_boundary(text, max_bytes);
    if end == 0 {
        text.chars().next().map_or(0, char::len_utf8)
    } else {
        end
    }
}

async fn flush_stream_batch<S: RunStore>(
    store: &Arc<S>,
    run_id: &RunId,
    committed_offset: &mut u64,
    pending_text: &mut String,
    max_bytes: usize,
) -> StreamStepResult {
    let take_len = floor_batch_prefix(pending_text, max_bytes);
    if take_len == 0 {
        return StreamStepResult::Progress;
    }
    let batch = pending_text[..take_len].to_owned();
    let deadline = tokio::time::Instant::now() + WRITE_RETRY_BUDGET;
    let mut backoff = Duration::from_millis(RETRY_INITIAL_BACKOFF_MS);
    loop {
        match store
            .append_stream_batch(run_id.clone(), *committed_offset, batch.clone(), now_ms())
            .await
        {
            Ok(commit) => {
                if commit.appended {
                    *committed_offset += batch.len() as u64;
                    pending_text.drain(..take_len);
                    return StreamStepResult::Progress;
                }
                if commit.run.state.is_terminal() {
                    return StreamStepResult::AlreadyTerminal;
                }
                if commit.total_bytes >= *committed_offset + batch.len() as u64 {
                    *committed_offset += batch.len() as u64;
                    pending_text.drain(..take_len);
                    return StreamStepResult::Progress;
                }
            }
            Err(StorageError::Busy) => {}
            Err(error) => {
                match reconcile_batch_commit(store, run_id, *committed_offset, &batch).await {
                    Ok(true) => {
                        *committed_offset += batch.len() as u64;
                        pending_text.drain(..take_len);
                        return StreamStepResult::Progress;
                    }
                    Ok(false) | Err(_) => {
                        let _ = error;
                        return StreamStepResult::StorageFailed("storage_progress_failed");
                    }
                }
            }
        }

        if let Ok(true) = reconcile_batch_commit(store, run_id, *committed_offset, &batch).await {
            *committed_offset += batch.len() as u64;
            pending_text.drain(..take_len);
            return StreamStepResult::Progress;
        }

        let now = tokio::time::Instant::now();
        if now >= deadline {
            return StreamStepResult::StorageFailed("storage_progress_unavailable");
        }
        tokio::time::sleep(backoff.min(deadline.saturating_duration_since(now))).await;
        backoff = next_backoff(backoff);
    }
}

async fn reconcile_batch_commit<S: RunStore>(
    store: &Arc<S>,
    run_id: &RunId,
    offset: u64,
    batch: &str,
) -> Result<bool, StorageError> {
    let page = store
        .get_stream_output_page(run_id.clone(), offset, batch.len())
        .await?;
    if page.run.state.is_terminal() {
        return Ok(false);
    }
    if page.total_bytes >= offset + batch.len() as u64 {
        return Ok(page.text == batch);
    }
    Ok(false)
}

async fn handle_unexpected_worker_exit<S: RunStore>(
    store: &Arc<S>,
    degraded: &LifecycleSignal,
    run_id: &RunId,
    cancel_rx: &mut watch::Receiver<bool>,
) {
    let ok = if *cancel_rx.borrow() {
        persist_cancel_retry(store, run_id, "cancelled_by_signal", CANCEL_PERSIST_BUDGET).await
    } else {
        finalize_stream_with_retry(
            store,
            degraded,
            StreamFinalizeRequest {
                run_id: run_id.clone(),
                expected: vec![RunState::Queued, RunState::Running],
                to_state: RunState::Failed,
                finish_reason: None,
                stop_reason: "provider_worker_failed".to_owned(),
                input_tokens: None,
                output_tokens: None,
                tail_text: None,
                now_ms: now_ms(),
            },
        )
        .await
    };
    if !ok {
        degraded.trigger();
    }
}

async fn begin_stream_with_retry<S: RunStore>(
    store: &Arc<S>,
    run_id: &RunId,
    degraded: &LifecycleSignal,
    cancel_rx: &mut watch::Receiver<bool>,
) -> bool {
    let deadline = tokio::time::Instant::now() + WRITE_RETRY_BUDGET;
    let mut backoff = Duration::from_millis(RETRY_INITIAL_BACKOFF_MS);
    loop {
        if *cancel_rx.borrow() {
            ensure_stream_cancel(store, run_id, degraded).await;
            return false;
        }
        match store.begin_run(run_id.clone(), now_ms()).await {
            Ok(Some(_)) => return true,
            Ok(None) => match store.get_run_with_messages(run_id.clone(), 0, 1).await {
                Ok((run, _)) if run.state == RunState::Running => return true,
                Ok((run, _)) if run.state.is_terminal() => return false,
                Err(StorageError::Busy) => {}
                Ok(_) | Err(_) => {
                    persist_stream_storage_failure(store, degraded, run_id, "storage_begin_failed")
                        .await;
                    return false;
                }
            },
            Err(StorageError::Busy) => {}
            Err(_) => {
                persist_stream_storage_failure(store, degraded, run_id, "storage_begin_failed")
                    .await;
                return false;
            }
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            persist_stream_storage_failure(store, degraded, run_id, "storage_begin_unavailable")
                .await;
            return false;
        }
        if sleep_or_cancel(
            cancel_rx,
            backoff.min(deadline.saturating_duration_since(now)),
        )
        .await
        {
            ensure_stream_cancel(store, run_id, degraded).await;
            return false;
        }
        backoff = next_backoff(backoff);
    }
}

async fn finalize_stream_with_retry<S: RunStore>(
    store: &Arc<S>,
    degraded: &LifecycleSignal,
    mut request: StreamFinalizeRequest,
) -> bool {
    let deadline = tokio::time::Instant::now() + WRITE_RETRY_BUDGET;
    let mut backoff = Duration::from_millis(RETRY_INITIAL_BACKOFF_MS);
    loop {
        request.now_ms = now_ms();
        match store.finalize_stream_run(request.clone()).await {
            Ok(run) if run.state.is_terminal() => return true,
            Ok(_) => {}
            Err(error) => {
                if let Ok((run, _)) = store
                    .get_run_with_messages(request.run_id.clone(), 0, 1)
                    .await
                    && run.state.is_terminal()
                {
                    return true;
                }
                let _ = error;
            }
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            degraded.trigger();
            return false;
        }
        tokio::time::sleep(backoff.min(deadline.saturating_duration_since(now))).await;
        backoff = next_backoff(backoff);
    }
}

async fn persist_stream_storage_failure<S: RunStore>(
    store: &Arc<S>,
    degraded: &LifecycleSignal,
    run_id: &RunId,
    reason: &str,
) {
    let ok = finalize_stream_with_retry(
        store,
        degraded,
        StreamFinalizeRequest {
            run_id: run_id.clone(),
            expected: vec![RunState::Queued, RunState::Running],
            to_state: RunState::Failed,
            finish_reason: None,
            stop_reason: reason.to_owned(),
            input_tokens: None,
            output_tokens: None,
            tail_text: None,
            now_ms: now_ms(),
        },
    )
    .await;
    if !ok {
        degraded.trigger();
    }
}

async fn ensure_stream_cancel<S: RunStore>(
    store: &Arc<S>,
    run_id: &RunId,
    degraded: &LifecycleSignal,
) {
    if !persist_cancel_retry(store, run_id, "cancelled_by_signal", CANCEL_PERSIST_BUDGET).await {
        degraded.trigger();
    }
}
