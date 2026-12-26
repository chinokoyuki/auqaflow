use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use auqaflow_application::{
    InMemoryCredentialVault, ProfileService, RunService, ServiceError, StartProfileStreamInput,
};
use auqaflow_core::{
    BoundProfileCredential, FinishReason, ModelCapabilities, ModelRequest, ModelResponse, Provider,
    ProviderError, ProviderProfile, Run, RunId, RunState, RunStore, StreamCompletion,
    StreamMessageStatus, WorkspaceId,
};
use auqaflow_providers::{ProviderAdapterFactory, ProviderRegistry, ProviderRegistryError};
use auqaflow_storage::SqliteStore;
use serde_json::json;
use tokio::sync::{Notify, watch};
use tokio::time::timeout;

const STORE_ID: &str = "winfs-synthetic-store-identity-aq006-r2";

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path =
            std::env::temp_dir().join(format!("aq006-r2-{label}-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        for _ in 0..25 {
            if std::fs::remove_dir_all(&self.0).is_ok() || !self.0.exists() {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

struct FaultStore {
    inner: Arc<SqliteStore>,
    gate_begin: bool,
    begin_gated_once: AtomicBool,
    begin_entered: Arc<Notify>,
    begin_release: watch::Receiver<bool>,
    cancel_busy_after_commit_once: AtomicBool,
    client_cancel_gate_enabled: AtomicBool,
    client_cancel_entered: Arc<Notify>,
    client_cancel_release: watch::Receiver<bool>,
    recover_gate_enabled: AtomicBool,
    recover_entered: Arc<Notify>,
    recover_release: watch::Receiver<bool>,
}

macro_rules! delegate_run_store {
    ($($name:ident ( $($arg:ident : $ty:ty),* ) -> $ret:ty),+ $(,)?) => {
        $(
            fn $name(&self, $($arg: $ty),*) -> impl std::future::Future<Output = Result<$ret, auqaflow_core::StorageError>> + Send {
                self.inner.$name($($arg),*)
            }
        )+
    };
}

impl RunStore for FaultStore {
    delegate_run_store!(
        open_workspace(p: PathBuf, d: String, n: i64) -> auqaflow_core::Workspace,
        create_session(s: auqaflow_core::SessionId, w: WorkspaceId, t: String, n: i64) -> auqaflow_core::Session,
        list_sessions(w: Option<WorkspaceId>, l: u32) -> Vec<auqaflow_core::Session>,
        get_session_detail(s: auqaflow_core::SessionId, a: u32, b: u32, c: u32, d: u32) -> (auqaflow_core::Session, Vec<Run>, Vec<auqaflow_core::StoredMessage>),
        start_run_record(p: auqaflow_core::CreateRunParams) -> auqaflow_core::StartRunRecord,
        get_run_by_key(s: auqaflow_core::SessionId, k: &str) -> Option<Run>,
        start_stream_run_record(p: auqaflow_core::CreateStreamRunParams) -> auqaflow_core::StartRunRecord,
        append_stream_batch(r: RunId, o: u64, t: String, n: i64) -> auqaflow_core::StreamBatchCommit,
        finalize_stream_run(r: auqaflow_core::StreamFinalizeRequest) -> Run,
        get_stream_output_page(r: RunId, a: u64, m: usize) -> auqaflow_core::StreamOutputPage,
        record_progress(r: RunId, d: String, n: i64) -> Option<Run>,
        complete_run(r: RunId, t: String, n: i64) -> Option<Run>,
        fail_run(r: RunId, s: String, n: i64) -> Option<Run>,
        get_run_with_messages(r: RunId, a: u32, b: u32) -> (Run, Vec<auqaflow_core::StoredMessage>),
        list_events_page(r: RunId, a: u64, l: u32, m: usize) -> auqaflow_core::EventPage,
        import_profile(p: auqaflow_core::NewProfile, d: auqaflow_core::ProfileDuplicateMode, n: i64) -> auqaflow_core::ProfileImportStorageResult,
        list_profiles(l: u32) -> Vec<ProviderProfile>,
        get_profile(id: &str) -> Option<ProviderProfile>,
        update_profile(id: &str, v: auqaflow_core::ProfileUpdateValues, n: i64) -> auqaflow_core::ProfileUpdateStorageResult,
        delete_profile(id: &str) -> Option<ProviderProfile>,
        bind_profile_credential(id: &str, b: &str, r: &str, c: &str, n: i64) -> ProviderProfile,
        clear_profile_credential(id: &str, n: i64) -> ProviderProfile,
        record_vault_ref_pending_write(p: &str, r: &str, n: i64) -> (),
        mark_vault_ref_cleanup_pending(r: &str, n: i64) -> (),
        reconcile_vault_journal(n: i64, e: &[String]) -> Vec<auqaflow_core::VaultJournalEntry>,
        delete_vault_journal_entries(s: Vec<String>, n: i64) -> (),
        read_history_candidates(s: auqaflow_core::SessionId, l: u32) -> auqaflow_core::HistoryCandidatesSnapshot,
        read_history_pair_texts(s: auqaflow_core::SessionId, e: Vec<(String, u64, u64)>) -> Vec<auqaflow_core::HistoryPairText>,
        get_turn_context(r: RunId) -> Option<auqaflow_core::TurnContextRecord>,
        start_turn_run_record(p: auqaflow_core::CreateTurnRunParams) -> auqaflow_core::TurnRunRecord,
        list_chat_history(s: auqaflow_core::SessionId, o: u32, l: u32) -> auqaflow_core::ChatHistoryPage,
    );

    fn begin_run(
        &self,
        run_id: RunId,
        now_ms: i64,
    ) -> impl std::future::Future<Output = Result<Option<Run>, auqaflow_core::StorageError>> + Send
    {
        let inner = Arc::clone(&self.inner);
        let gate = self.gate_begin && !self.begin_gated_once.swap(true, Ordering::SeqCst);
        let entered = Arc::clone(&self.begin_entered);
        let mut release = self.begin_release.clone();
        async move {
            let result = inner.begin_run(run_id, now_ms).await?;
            if gate {
                entered.notify_one();
                while !*release.borrow_and_update() {
                    if release.changed().await.is_err() {
                        break;
                    }
                }
            }
            Ok(result)
        }
    }

    fn cancel_run(
        &self,
        run_id: RunId,
        reason: String,
        now_ms: i64,
    ) -> impl std::future::Future<Output = Result<Run, auqaflow_core::StorageError>> + Send {
        let inner = Arc::clone(&self.inner);
        let inject_busy = self
            .cancel_busy_after_commit_once
            .swap(false, Ordering::SeqCst);
        let gate_cancel = reason == "cancelled_by_client"
            && self.client_cancel_gate_enabled.load(Ordering::SeqCst);
        let entered = Arc::clone(&self.client_cancel_entered);
        let mut release = self.client_cancel_release.clone();
        async move {
            if gate_cancel {
                entered.notify_one();
                while !*release.borrow_and_update() {
                    if release.changed().await.is_err() {
                        break;
                    }
                }
            }
            let committed = inner.cancel_run(run_id, reason, now_ms).await?;
            if inject_busy {
                return Err(auqaflow_core::StorageError::Busy);
            }
            Ok(committed)
        }
    }

    fn recover_interrupted(
        &self,
        now_ms: i64,
    ) -> impl std::future::Future<Output = Result<u32, auqaflow_core::StorageError>> + Send {
        let inner = Arc::clone(&self.inner);
        let gate_recover = self.recover_gate_enabled.load(Ordering::SeqCst);
        let entered = Arc::clone(&self.recover_entered);
        let mut release = self.recover_release.clone();
        async move {
            if gate_recover {
                entered.notify_one();
                while !*release.borrow_and_update() {
                    if release.changed().await.is_err() {
                        break;
                    }
                }
            }
            inner.recover_interrupted(now_ms).await
        }
    }
}

#[derive(Clone, Copy)]
enum ProviderMode {
    HangUntilCancel,
    PanicAtStreamEntry,
    PanicInProducer,
    QuickStop,
}

struct SyntheticProvider {
    mode: ProviderMode,
    stream_calls: AtomicUsize,
    producer_started: Arc<Notify>,
    producer_dropped: Arc<AtomicBool>,
}

impl Provider for SyntheticProvider {
    fn complete(
        &self,
        _: &ModelRequest,
        _: Option<&auqaflow_core::Credential>,
    ) -> Result<ModelResponse, ProviderError> {
        Err(ProviderError::UnsupportedCapability("sync"))
    }

    fn stream(&self, request: ModelRequest) -> auqaflow_core::ProviderStream {
        assert_eq!(request.model, "bound-model");
        self.stream_calls.fetch_add(1, Ordering::SeqCst);
        match self.mode {
            ProviderMode::PanicAtStreamEntry => {
                panic!("synthetic-panic-payload-marker-7788")
            }
            ProviderMode::HangUntilCancel => {
                let started = Arc::clone(&self.producer_started);
                let dropped = Arc::clone(&self.producer_dropped);
                auqaflow_core::ProviderStream::spawn(4, move |_tx, cancel| async move {
                    started.notify_one();
                    struct Guard(Arc<AtomicBool>);
                    impl Drop for Guard {
                        fn drop(&mut self) {
                            self.0.store(true, Ordering::SeqCst);
                        }
                    }
                    let _guard = Guard(dropped);
                    cancel.cancelled().await;
                    Ok(StreamCompletion {
                        finish_reason: FinishReason::Cancelled,
                        usage: None,
                    })
                })
            }
            ProviderMode::PanicInProducer => {
                auqaflow_core::ProviderStream::spawn(4, move |tx, _c| async move {
                    tx.send_text("before-panic".to_owned()).await.ok();
                    panic!("producer-panic-payload-marker-9911");
                })
            }
            ProviderMode::QuickStop => {
                auqaflow_core::ProviderStream::spawn(4, move |tx, _c| async move {
                    tx.send_text("done-text".to_owned()).await.ok();
                    Ok(StreamCompletion {
                        finish_reason: FinishReason::Stop,
                        usage: None,
                    })
                })
            }
        }
    }

    fn capabilities(&self) -> ModelCapabilities {
        ModelCapabilities {
            streaming: true,
            usage: true,
            ..ModelCapabilities::default()
        }
    }
}

struct FixedFactory {
    provider: Arc<SyntheticProvider>,
}

impl ProviderAdapterFactory for FixedFactory {
    fn protocol(&self) -> auqaflow_core::ProtocolFamily {
        auqaflow_core::ProtocolFamily::Mock
    }

    fn is_implemented(&self) -> bool {
        true
    }

    fn capabilities(&self) -> ModelCapabilities {
        ModelCapabilities {
            streaming: true,
            usage: true,
            ..ModelCapabilities::default()
        }
    }

    fn build(
        &self,
        _: &BoundProfileCredential,
    ) -> Result<Arc<dyn Provider>, ProviderRegistryError> {
        Ok(Arc::clone(&self.provider) as Arc<dyn Provider>)
    }
}

struct TestCtx {
    _tmp: TempDir,
    raw_store: Arc<SqliteStore>,
    fault_store: Arc<FaultStore>,
    svc: Arc<RunService<FaultStore>>,
    input: StartProfileStreamInput,
    provider: Arc<SyntheticProvider>,
    producer_started: Arc<Notify>,
    producer_dropped: Arc<AtomicBool>,
    release_tx: watch::Sender<bool>,
    client_cancel_release_tx: watch::Sender<bool>,
    recover_release_tx: watch::Sender<bool>,
}

async fn build_ctx(
    label: &str,
    mode: ProviderMode,
    gate_begin: bool,
    cancel_busy_after_commit: bool,
) -> TestCtx {
    let tmp = TempDir::new(label);
    let raw_store = Arc::new(SqliteStore::open(tmp.0.join("store")).await.unwrap());
    let vault = Arc::new(InMemoryCredentialVault::new());
    let raw_profiles = Arc::new(ProfileService::new(
        Arc::clone(&raw_store),
        vault.clone(),
        STORE_ID.to_owned(),
    ));
    raw_profiles
        .import_json(
            &json!({
                "format": "auqaflow.profile/1",
                "id": "r2-profile",
                "protocol": "mock",
                "base_url": "http://127.0.0.1:19300",
                "model": "bound-model",
                "timeout_ms": 5000,
                "capabilities": { "streaming": true, "usage": true }
            })
            .to_string(),
            auqaflow_core::ProfileDuplicateMode::Reject,
        )
        .await
        .unwrap();
    let profile = raw_store.get_profile("r2-profile").await.unwrap().unwrap();

    let ws_root = tmp.0.join("ws");
    std::fs::create_dir_all(&ws_root).unwrap();
    let bootstrap = RunService::new(
        Arc::clone(&raw_store),
        Arc::new(auqaflow_providers::MockProvider::new()),
        raw_store.commit_watch(),
    );
    let ws = bootstrap.open_workspace(ws_root).await.unwrap();
    let session = bootstrap
        .create_session(ws.id, Some("s".to_owned()))
        .await
        .unwrap();

    let producer_started = Arc::new(Notify::new());
    let producer_dropped = Arc::new(AtomicBool::new(false));
    let provider = Arc::new(SyntheticProvider {
        mode,
        stream_calls: AtomicUsize::new(0),
        producer_started: Arc::clone(&producer_started),
        producer_dropped: Arc::clone(&producer_dropped),
    });
    let mut registry = ProviderRegistry::new();
    registry
        .register(Arc::new(FixedFactory {
            provider: Arc::clone(&provider),
        }))
        .unwrap();

    let begin_entered = Arc::new(Notify::new());
    let (release_tx, release_rx) = watch::channel(!gate_begin);
    let (client_cancel_release_tx, client_cancel_release_rx) = watch::channel(false);
    let (recover_release_tx, recover_release_rx) = watch::channel(false);
    let fault_store = Arc::new(FaultStore {
        inner: Arc::clone(&raw_store),
        gate_begin,
        begin_gated_once: AtomicBool::new(false),
        begin_entered: Arc::clone(&begin_entered),
        begin_release: release_rx,
        cancel_busy_after_commit_once: AtomicBool::new(cancel_busy_after_commit),
        client_cancel_gate_enabled: AtomicBool::new(false),
        client_cancel_entered: Arc::new(Notify::new()),
        client_cancel_release: client_cancel_release_rx,
        recover_gate_enabled: AtomicBool::new(false),
        recover_entered: Arc::new(Notify::new()),
        recover_release: recover_release_rx,
    });
    let profiles = Arc::new(ProfileService::new(
        Arc::clone(&fault_store),
        vault,
        STORE_ID.to_owned(),
    ));
    let svc = Arc::new(
        RunService::new(
            Arc::clone(&fault_store),
            Arc::new(auqaflow_providers::MockProvider::new()),
            raw_store.commit_watch(),
        )
        .with_profile_streaming(profiles, Arc::new(registry)),
    );

    let input = StartProfileStreamInput {
        session_id: session.id,
        request_key: format!("req-{label}"),
        prompt: "synthetic prompt".to_owned(),
        profile_id: profile.id,
        expected_base_url: profile.base_url,
        expected_profile_revision: profile.revision,
        expected_store_identity: STORE_ID.to_owned(),
        max_output_tokens: None,
    };

    TestCtx {
        _tmp: tmp,
        raw_store,
        fault_store,
        svc,
        input,
        provider,
        producer_started,
        producer_dropped,
        release_tx,
        client_cancel_release_tx,
        recover_release_tx,
    }
}

async fn wait_active_zero<S: RunStore + 'static>(svc: &RunService<S>) {
    timeout(Duration::from_secs(5), async {
        while svc.active_run_count() != 0 {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("active_run_count reaches zero within 5s");
}

async fn terminal_event_count<S: RunStore + 'static>(svc: &RunService<S>, run_id: &RunId) -> usize {
    let mut cursor = 0u64;
    let mut count = 0usize;
    loop {
        let page = svc
            .subscribe_events(run_id.clone(), cursor, Some(100), Some(0))
            .await
            .unwrap();
        for ev in &page.events {
            if ev.state.is_terminal() {
                count += 1;
            }
        }
        cursor = page.next_cursor;
        if !page.has_more {
            break;
        }
    }
    count
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropped_cancel_caller_still_stops_producer_and_commits_once() {
    let ctx = build_ctx(
        "dropped-cancel",
        ProviderMode::HangUntilCancel,
        false,
        false,
    )
    .await;
    let (run, _) = ctx
        .svc
        .start_profile_stream(ctx.input.clone())
        .await
        .unwrap();
    timeout(Duration::from_secs(5), ctx.producer_started.notified())
        .await
        .expect("producer started");
    assert_eq!(ctx.svc.active_run_count(), 1);

    let db_path = ctx._tmp.0.join("store").join("state.db");
    let external = rusqlite::Connection::open(&db_path).unwrap();
    external
        .execute_batch("PRAGMA busy_timeout = 5000; BEGIN IMMEDIATE;")
        .unwrap();

    let cancel_task = tokio::spawn({
        let svc = Arc::clone(&ctx.svc);
        let id = run.id.clone();
        async move { svc.cancel_run(id).await }
    });
    tokio::time::sleep(Duration::from_millis(250)).await;
    cancel_task.abort();
    let _ = cancel_task.await;

    external.execute_batch("ROLLBACK;").unwrap();
    drop(external);

    timeout(Duration::from_secs(3), async {
        while ctx.svc.active_run_count() != 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("producer stopped and worker exited within 3s after caller abort and lock release");

    let (done, _) = ctx
        .raw_store
        .get_run_with_messages(run.id.clone(), 0, 1)
        .await
        .unwrap();
    assert_eq!(done.state, RunState::Cancelled);
    assert_eq!(terminal_event_count(&ctx.svc, &run.id).await, 1);
    assert!(ctx.producer_dropped.load(Ordering::SeqCst));
    assert!(!ctx.svc.is_degraded());
    ctx.svc.shutdown_runs_checked().await.unwrap();
    ctx.raw_store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ambiguous_busy_after_commit_reconciles_and_signals_producer() {
    let ctx = build_ctx(
        "ambiguous-cancel",
        ProviderMode::HangUntilCancel,
        false,
        true,
    )
    .await;
    let (run, _) = ctx
        .svc
        .start_profile_stream(ctx.input.clone())
        .await
        .unwrap();
    timeout(Duration::from_secs(5), ctx.producer_started.notified())
        .await
        .expect("producer started");

    let cancelled = ctx.svc.cancel_run(run.id.clone()).await.unwrap();
    assert_eq!(cancelled.state, RunState::Cancelled);
    timeout(Duration::from_secs(2), async {
        while !ctx.producer_dropped.load(Ordering::SeqCst) || ctx.svc.active_run_count() != 0 {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("producer cancelled after ambiguous Busy result reconciliation");
    assert_eq!(terminal_event_count(&ctx.svc, &run.id).await, 1);
    ctx.svc.shutdown_runs_checked().await.unwrap();
    ctx.raw_store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_committed_during_gated_begin_never_starts_provider_stream() {
    let ctx = build_ctx("begin-gate-cancel", ProviderMode::QuickStop, true, false).await;
    let (run, _) = ctx
        .svc
        .start_profile_stream(ctx.input.clone())
        .await
        .unwrap();
    timeout(
        Duration::from_secs(5),
        ctx.fault_store.begin_entered.notified(),
    )
    .await
    .expect("begin_run committed and response gated");
    assert_eq!(ctx.provider.stream_calls.load(Ordering::SeqCst), 0);

    let cancelled = ctx.svc.cancel_run(run.id.clone()).await.unwrap();
    assert_eq!(cancelled.state, RunState::Cancelled);
    ctx.release_tx.send(true).unwrap();

    wait_active_zero(&ctx.svc).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        ctx.provider.stream_calls.load(Ordering::SeqCst),
        0,
        "cancel committed before dispatch must prevent Provider::stream entry"
    );
    let (done, _) = ctx
        .raw_store
        .get_run_with_messages(run.id.clone(), 0, 1)
        .await
        .unwrap();
    assert_eq!(done.state, RunState::Cancelled);
    assert_eq!(terminal_event_count(&ctx.svc, &run.id).await, 1);
    ctx.svc.shutdown_runs_checked().await.unwrap();
    ctx.raw_store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_begin_release_and_cancel_keeps_single_terminal_and_bounded_dispatch() {
    for i in 0..6 {
        let ctx = build_ctx(
            &format!("begin-race-{i}"),
            ProviderMode::HangUntilCancel,
            true,
            false,
        )
        .await;
        let (run, _) = ctx
            .svc
            .start_profile_stream(ctx.input.clone())
            .await
            .unwrap();
        timeout(
            Duration::from_secs(5),
            ctx.fault_store.begin_entered.notified(),
        )
        .await
        .unwrap();
        let cancel_fut = ctx.svc.cancel_run(run.id.clone());
        ctx.release_tx.send(true).unwrap();
        let _ = cancel_fut.await.unwrap();
        wait_active_zero(&ctx.svc).await;
        let (done, _) = ctx
            .raw_store
            .get_run_with_messages(run.id.clone(), 0, 1)
            .await
            .unwrap();
        assert!(done.state.is_terminal());
        assert_eq!(terminal_event_count(&ctx.svc, &run.id).await, 1);
        ctx.svc.shutdown_runs_checked().await.unwrap();
        ctx.raw_store.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn provider_stream_entry_panic_persists_failed_once_without_degraded_or_leak() {
    let ctx = build_ctx(
        "entry-panic",
        ProviderMode::PanicAtStreamEntry,
        false,
        false,
    )
    .await;
    let (run, _) = ctx
        .svc
        .start_profile_stream(ctx.input.clone())
        .await
        .unwrap();
    wait_active_zero(&ctx.svc).await;

    let (done, _) = ctx.svc.get_run(run.id.clone()).await.unwrap();
    assert_eq!(done.state, RunState::Failed);
    assert_eq!(done.stop_reason.as_deref(), Some("provider_worker_failed"));
    assert!(done.finish_reason.is_none());
    assert!(done.result_text.is_none());
    let page = ctx
        .svc
        .get_stream_output_page(run.id.clone(), None, None)
        .await
        .unwrap();
    assert_eq!(page.message_status, StreamMessageStatus::Partial);
    assert_eq!(terminal_event_count(&ctx.svc, &run.id).await, 1);
    assert!(!ctx.svc.is_degraded());

    let events = ctx
        .raw_store
        .list_events_page(run.id.clone(), 0, 100, 256 * 1024)
        .await
        .unwrap();
    for ev in &events.events {
        assert!(
            !ev.detail
                .as_deref()
                .unwrap_or_default()
                .contains("synthetic-panic-payload-marker-7788")
        );
        assert!(
            !ev.message_content
                .as_deref()
                .unwrap_or_default()
                .contains("synthetic-panic-payload-marker-7788")
        );
    }

    ctx.svc.shutdown_runs_checked().await.unwrap();
    let after = ctx.svc.get_run(run.id).await.unwrap().0;
    assert_eq!(after.state, RunState::Failed);
    ctx.raw_store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn producer_task_panic_still_persists_sanitized_failed_once() {
    let ctx = build_ctx(
        "producer-panic",
        ProviderMode::PanicInProducer,
        false,
        false,
    )
    .await;
    let (run, _) = ctx
        .svc
        .start_profile_stream(ctx.input.clone())
        .await
        .unwrap();
    wait_active_zero(&ctx.svc).await;

    let (done, _) = ctx.svc.get_run(run.id.clone()).await.unwrap();
    assert_eq!(done.state, RunState::Failed);
    assert_eq!(done.stop_reason.as_deref(), Some("provider_unavailable"));
    let page = ctx
        .svc
        .get_stream_output_page(run.id.clone(), None, None)
        .await
        .unwrap();
    assert_eq!(page.message_status, StreamMessageStatus::Partial);
    assert_eq!(page.text, "before-panic");
    assert_eq!(terminal_event_count(&ctx.svc, &run.id).await, 1);
    assert!(!ctx.svc.is_degraded());
    ctx.svc.shutdown_runs_checked().await.unwrap();
    ctx.raw_store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn normal_completion_and_cancel_race_have_single_terminal_and_no_orphan() {
    for i in 0..6 {
        let ctx = build_ctx(
            &format!("stop-cancel-race-{i}"),
            ProviderMode::QuickStop,
            false,
            false,
        )
        .await;
        let (run, _) = ctx
            .svc
            .start_profile_stream(ctx.input.clone())
            .await
            .unwrap();
        let _ = ctx.svc.cancel_run(run.id.clone()).await;
        wait_active_zero(&ctx.svc).await;
        let (done, _) = ctx.svc.get_run(run.id.clone()).await.unwrap();
        assert!(done.state.is_terminal());
        assert_eq!(terminal_event_count(&ctx.svc, &run.id).await, 1);
        assert!(!ctx.svc.is_degraded());
        ctx.svc.shutdown_runs_checked().await.unwrap();
        ctx.raw_store.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_admitted_before_gate_closure_blocks_shutdown_until_cancel_finishes() {
    let ctx = build_ctx("pre-shutdown-cancel", ProviderMode::QuickStop, false, false).await;
    let (run, _) = ctx
        .svc
        .start_profile_stream(ctx.input.clone())
        .await
        .unwrap();
    wait_active_zero(&ctx.svc).await;

    ctx.fault_store
        .client_cancel_gate_enabled
        .store(true, Ordering::SeqCst);
    let cancel_task = tokio::spawn({
        let svc = Arc::clone(&ctx.svc);
        let id = run.id.clone();
        async move { svc.cancel_run(id).await }
    });
    timeout(
        Duration::from_secs(5),
        ctx.fault_store.client_cancel_entered.notified(),
    )
    .await
    .expect("cancel admitted and entered gated persistence");

    let shutdown_task = tokio::spawn({
        let svc = Arc::clone(&ctx.svc);
        async move { svc.shutdown_runs_checked().await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !shutdown_task.is_finished(),
        "shutdown must wait for a cancel admitted before gate closure"
    );
    assert!(
        ctx.svc.has_pending_work(),
        "in-flight cancel keeps pending work"
    );

    ctx.client_cancel_release_tx.send(true).unwrap();
    let cancel_res = timeout(Duration::from_secs(5), cancel_task)
        .await
        .expect("cancel finishes after release")
        .unwrap()
        .unwrap();
    assert_eq!(cancel_res.state, RunState::Succeeded);
    timeout(Duration::from_secs(5), shutdown_task)
        .await
        .expect("shutdown drains after admitted cancel completes")
        .unwrap()
        .unwrap();
    assert!(!ctx.svc.has_pending_work());
    assert_eq!(terminal_event_count(&ctx.svc, &run.id).await, 1);
    ctx.raw_store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_arriving_in_final_recovery_is_rejected_without_new_persistence() {
    let ctx = build_ctx("late-cancel", ProviderMode::QuickStop, false, false).await;
    let (run, _) = ctx
        .svc
        .start_profile_stream(ctx.input.clone())
        .await
        .unwrap();
    wait_active_zero(&ctx.svc).await;
    let before = ctx.svc.get_run(run.id.clone()).await.unwrap().0;
    assert_eq!(before.state, RunState::Succeeded);

    ctx.fault_store
        .recover_gate_enabled
        .store(true, Ordering::SeqCst);
    ctx.fault_store
        .client_cancel_gate_enabled
        .store(true, Ordering::SeqCst);

    let shutdown_task = tokio::spawn({
        let svc = Arc::clone(&ctx.svc);
        async move { svc.shutdown_runs_checked().await }
    });
    timeout(
        Duration::from_secs(5),
        ctx.fault_store.recover_entered.notified(),
    )
    .await
    .expect("shutdown reached final recovery gate after initial drain");

    let cancel_task = tokio::spawn({
        let svc = Arc::clone(&ctx.svc);
        let id = run.id.clone();
        async move { svc.cancel_run(id).await }
    });
    let cancel_res = timeout(Duration::from_secs(2), cancel_task)
        .await
        .expect("late cancel returns immediately rather than queueing persistence")
        .unwrap();
    assert!(
        matches!(cancel_res, Err(ServiceError::ShuttingDown)),
        "cancel admitted after gate closure must be rejected: {cancel_res:?}"
    );
    assert!(
        !ctx.svc.has_pending_work(),
        "no cancellation task admitted after shutdown closed gate"
    );
    assert!(
        !shutdown_task.is_finished(),
        "shutdown remains in its final recovery gate, unaffected by late cancel"
    );

    ctx.recover_release_tx.send(true).unwrap();
    ctx.client_cancel_release_tx.send(true).unwrap();
    timeout(Duration::from_secs(5), shutdown_task)
        .await
        .expect("shutdown completes cleanly")
        .unwrap()
        .unwrap();

    let after = ctx.svc.get_run(run.id).await.unwrap().0;
    assert_eq!(after.state, RunState::Succeeded);
    assert!(!ctx.svc.has_pending_work());
    assert_eq!(terminal_event_count(&ctx.svc, &after.id).await, 1);
    ctx.raw_store.shutdown().await.unwrap();
}
