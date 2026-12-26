use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use auqaflow_application::{
    InMemoryCredentialVault, ProfileService, ProfileUpdatePatch, RunService, ServiceError,
    StartProfileStreamInput, StreamRunConfig,
};
use auqaflow_core::{
    BoundProfileCredential, FinishReason, ModelCapabilities, ModelRequest, ModelResponse,
    ProtocolFamily, Provider, ProviderError, ProviderProfile, Run, RunId, RunState, RunStore,
    StreamCompletion, TokenUsage,
};
use auqaflow_providers::{
    ProviderAdapterFactory, ProviderRegistry, ProviderRegistryError, responses_adapter_capabilities,
};
use auqaflow_storage::SqliteStore;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::time::timeout;

const STORE_ID: &str = "winfs-synthetic-store-identity-aq006";
const CANARY: &str = "sk-synthetic-aq006-app-canary-55aa88";

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path =
            std::env::temp_dir().join(format!("aq006-app-{label}-{}-{nanos}", std::process::id()));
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

struct Script {
    chunks: Vec<String>,
    chunk_delay_ms: u64,
    gate_after_chunks: Option<usize>,
    hang_before_chunks: bool,
    gate: Arc<Notify>,
    completion: Result<StreamCompletion, ProviderError>,
    stream_calls: AtomicUsize,
    producer_dropped: AtomicBool,
    requests: Mutex<Vec<ModelRequest>>,
}

impl Script {
    fn finish(finish: FinishReason, usage: Option<TokenUsage>) -> Arc<Self> {
        Arc::new(Self {
            chunks: vec!["partial-".to_owned(), "雪".to_owned()],
            chunk_delay_ms: 5,
            gate_after_chunks: None,
            hang_before_chunks: false,
            gate: Arc::new(Notify::new()),
            completion: Ok(StreamCompletion {
                finish_reason: finish,
                usage,
            }),
            stream_calls: AtomicUsize::new(0),
            producer_dropped: AtomicBool::new(false),
            requests: Mutex::new(Vec::new()),
        })
    }

    fn fail(error: ProviderError) -> Arc<Self> {
        Arc::new(Self {
            completion: Err(error),
            ..Self::empty_base()
        })
    }

    fn empty_base() -> Self {
        Self {
            chunks: vec!["partial-".to_owned(), "雪".to_owned()],
            chunk_delay_ms: 5,
            gate_after_chunks: None,
            hang_before_chunks: false,
            gate: Arc::new(Notify::new()),
            completion: Ok(StreamCompletion {
                finish_reason: FinishReason::Stop,
                usage: None,
            }),
            stream_calls: AtomicUsize::new(0),
            producer_dropped: AtomicBool::new(false),
            requests: Mutex::new(Vec::new()),
        }
    }

    fn lock_requests(&self) -> std::sync::MutexGuard<'_, Vec<ModelRequest>> {
        self.requests.lock().unwrap_or_else(|p| p.into_inner())
    }
}

struct ScriptProvider {
    script: Arc<Script>,
    usage_enabled: bool,
}

impl Provider for ScriptProvider {
    fn complete(
        &self,
        _: &ModelRequest,
        _: Option<&auqaflow_core::Credential>,
    ) -> Result<ModelResponse, ProviderError> {
        Err(ProviderError::UnsupportedCapability("sync"))
    }

    fn stream(&self, request: ModelRequest) -> auqaflow_core::ProviderStream {
        self.script.stream_calls.fetch_add(1, Ordering::SeqCst);
        self.script.lock_requests().push(request);
        let script = Arc::clone(&self.script);
        let usage_enabled = self.usage_enabled;
        auqaflow_core::ProviderStream::spawn(16, move |tx, cancel| async move {
            struct Guard(Arc<Script>);
            impl Drop for Guard {
                fn drop(&mut self) {
                    self.0.producer_dropped.store(true, Ordering::SeqCst);
                }
            }
            let _guard = Guard(script.clone());

            if script.hang_before_chunks {
                std::future::pending::<()>().await;
            }
            let mut sent = 0usize;
            for chunk in &script.chunks {
                if script.gate_after_chunks == Some(sent) {
                    tokio::select! {
                        _ = script.gate.notified() => {}
                        _ = cancel.cancelled() => {
                            return Ok(StreamCompletion { finish_reason: FinishReason::Cancelled, usage: None });
                        }
                    }
                }
                if sent > 0 && script.chunk_delay_ms > 0 {
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_millis(script.chunk_delay_ms)) => {}
                        _ = cancel.cancelled() => {
                            return Ok(StreamCompletion { finish_reason: FinishReason::Cancelled, usage: None });
                        }
                    }
                }
                tx.send_text(chunk.clone())
                    .await
                    .map_err(|_| ProviderError::Unavailable("consumer gone".to_owned()))?;
                sent += 1;
            }
            if script.gate_after_chunks == Some(sent) {
                tokio::select! {
                    _ = script.gate.notified() => {}
                    _ = cancel.cancelled() => {
                        return Ok(StreamCompletion { finish_reason: FinishReason::Cancelled, usage: None });
                    }
                }
            }
            match &script.completion {
                Ok(done) => {
                    let mut done = *done;
                    if !usage_enabled {
                        done.usage = None;
                    }
                    Ok(done)
                }
                Err(error) => Err(error.clone()),
            }
        })
    }

    fn capabilities(&self) -> ModelCapabilities {
        ModelCapabilities {
            streaming: true,
            usage: self.usage_enabled,
            ..ModelCapabilities::default()
        }
    }
}

struct ScriptFactory {
    script: Arc<Script>,
}

impl ProviderAdapterFactory for ScriptFactory {
    fn protocol(&self) -> ProtocolFamily {
        ProtocolFamily::Mock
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
        binding: &BoundProfileCredential,
    ) -> Result<Arc<dyn Provider>, ProviderRegistryError> {
        Ok(Arc::new(ScriptProvider {
            script: Arc::clone(&self.script),
            usage_enabled: binding.snapshot().capabilities().usage,
        }))
    }
}

struct Harness {
    tmp: TempDir,
    store: Arc<SqliteStore>,
    profiles: Arc<ProfileService<SqliteStore>>,
    session_id: auqaflow_core::SessionId,
}

async fn harness(label: &str) -> Harness {
    let tmp = TempDir::new(label);
    let store = Arc::new(SqliteStore::open(tmp.0.join("store")).await.unwrap());
    let profiles = Arc::new(ProfileService::new(
        Arc::clone(&store),
        Arc::new(InMemoryCredentialVault::new()),
        STORE_ID.to_owned(),
    ));
    let ws_root = tmp.0.join("ws");
    std::fs::create_dir_all(&ws_root).unwrap();
    let bootstrap = RunService::new(
        Arc::clone(&store),
        Arc::new(auqaflow_providers::MockProvider::new()),
        store.commit_watch(),
    );
    let ws = bootstrap.open_workspace(ws_root).await.unwrap();
    let session = bootstrap
        .create_session(ws.id, Some("s".to_owned()))
        .await
        .unwrap();
    Harness {
        tmp,
        store,
        profiles,
        session_id: session.id,
    }
}

fn service_with_registry(
    h: &Harness,
    registry: ProviderRegistry,
    config: Option<StreamRunConfig>,
) -> Arc<RunService<SqliteStore>> {
    let mut svc = RunService::new(
        Arc::clone(&h.store),
        Arc::new(auqaflow_providers::MockProvider::new()),
        h.store.commit_watch(),
    )
    .with_profile_streaming(Arc::clone(&h.profiles), Arc::new(registry));
    if let Some(cfg) = config {
        svc = svc.with_stream_run_config(cfg);
    }
    Arc::new(svc)
}

async fn import_profile<S: RunStore + 'static>(
    profiles: &ProfileService<S>,
    store: &S,
    id: &str,
    protocol: &str,
    base_url: &str,
    model: &str,
    overrides: Option<Value>,
) -> ProviderProfile {
    let mut doc = json!({
        "format": "auqaflow.profile/1",
        "id": id,
        "protocol": protocol,
        "base_url": base_url,
        "model": model,
        "timeout_ms": 5000,
        "capabilities": { "streaming": true, "usage": true }
    });
    if let Some(over) = overrides {
        let map = doc["capabilities"].as_object_mut().unwrap();
        for (k, v) in over.as_object().unwrap() {
            map.insert(k.clone(), v.clone());
        }
    }
    profiles
        .import_json(
            &doc.to_string(),
            auqaflow_core::ProfileDuplicateMode::Reject,
        )
        .await
        .unwrap();
    store.get_profile(id).await.unwrap().unwrap()
}

async fn input_for(
    h: &Harness,
    p: &ProviderProfile,
    key: &str,
    prompt: &str,
) -> StartProfileStreamInput {
    StartProfileStreamInput {
        session_id: h.session_id.clone(),
        request_key: key.to_owned(),
        prompt: prompt.to_owned(),
        profile_id: p.id.clone(),
        expected_base_url: p.base_url.clone(),
        expected_profile_revision: p.revision.clone(),
        expected_store_identity: STORE_ID.to_owned(),
        max_output_tokens: None,
    }
}

async fn wait_run_terminal<S: RunStore + 'static>(svc: &RunService<S>, run_id: &RunId) -> Run {
    timeout(Duration::from_secs(10), async {
        loop {
            let (run, _) = svc.get_run(run_id.clone()).await.unwrap();
            if run.state.is_terminal() {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("run reaches terminal state within 10s")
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
            if matches!(
                ev.kind.as_str(),
                "run.succeeded" | "run.failed" | "run.cancelled" | "run.interrupted"
            ) {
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

async fn read_all_output<S: RunStore + 'static>(svc: &RunService<S>, run_id: &RunId) -> String {
    let mut out = String::new();
    let mut after = 0u64;
    loop {
        let page = svc
            .get_stream_output_page(run_id.clone(), Some(after), Some(32 * 1024))
            .await
            .unwrap();
        out.push_str(&page.text);
        after = page.next_byte;
        if !page.has_more {
            break;
        }
    }
    out
}

fn registry_with_script(script: Arc<Script>) -> ProviderRegistry {
    let mut registry = ProviderRegistry::new();
    registry
        .register(Arc::new(ScriptFactory { script }))
        .unwrap();
    registry
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_starts_idempotency_after_profile_edit_delete_and_stale_rejection() {
    let h = harness("admission").await;
    let plan = Script::finish(
        FinishReason::Stop,
        Some(TokenUsage {
            input_tokens: 12,
            output_tokens: 7,
        }),
    );
    // Make deterministic output for assertion.
    let plan = Arc::new(Script {
        chunks: vec!["alpha-".to_owned(), "beta-".to_owned(), "雪".to_owned()],
        chunk_delay_ms: 5,
        ..clone_script_fields(&plan)
    });
    let svc = service_with_registry(&h, registry_with_script(plan.clone()), None);
    let profile = import_profile(
        &h.profiles,
        &h.store,
        "mock-stream",
        "mock",
        "http://127.0.0.1:19001",
        "bound-model-v1",
        None,
    )
    .await;

    let base_input = input_for(&h, &profile, "req-1", "synthetic prompt").await;
    let mut set = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let svc = Arc::clone(&svc);
        let input = base_input.clone();
        set.spawn(async move { svc.start_profile_stream(input).await });
    }
    let mut run_ids = std::collections::BTreeSet::new();
    let mut created_count = 0;
    while let Some(joined) = set.join_next().await {
        let (run, created) = joined.unwrap().unwrap();
        run_ids.insert(run.id.clone());
        if created {
            created_count += 1;
        }
    }
    assert_eq!(run_ids.len(), 1);
    assert_eq!(created_count, 1);
    let run_id = run_ids.into_iter().next().unwrap();

    let done = wait_run_terminal(&svc, &run_id).await;
    assert_eq!(done.state, RunState::Succeeded);
    assert_eq!(done.result_text.as_deref(), Some("alpha-beta-雪"));
    assert_eq!(done.input_tokens, Some(12));
    assert_eq!(done.output_tokens, Some(7));
    assert_eq!(read_all_output(&svc, &run_id).await, "alpha-beta-雪");
    assert_eq!(done.selection.as_ref().unwrap().model, "bound-model-v1");
    assert_eq!(plan.stream_calls.load(Ordering::SeqCst), 1);
    assert_eq!(terminal_event_count(&svc, &run_id).await, 1);

    let replay = svc.start_profile_stream(base_input.clone()).await.unwrap();
    assert!(!replay.1 && replay.0.id == run_id);

    let mut url_changed = base_input.clone();
    url_changed.request_key = "req-stale-url".to_owned();
    url_changed.expected_base_url = "http://127.0.0.1:19999/other".to_owned();
    assert!(matches!(
        svc.start_profile_stream(url_changed).await.unwrap_err(),
        ServiceError::Conflict(_)
    ));
    assert_eq!(plan.stream_calls.load(Ordering::SeqCst), 1);

    let mut p_changed = base_input.clone();
    p_changed.prompt = "changed".to_owned();
    let mut tok_changed = base_input.clone();
    tok_changed.max_output_tokens = Some(16);
    let mut rev_changed = base_input.clone();
    rev_changed.expected_profile_revision = "rev-other".to_owned();
    for changed in [p_changed, tok_changed, rev_changed] {
        assert_eq!(
            svc.start_profile_stream(changed).await.unwrap_err(),
            ServiceError::IdempotencyConflict
        );
    }

    h.profiles
        .update_profile(
            &profile.id,
            ProfileUpdatePatch {
                model: Some("bound-model-v2".to_owned()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let after_edit = svc.start_profile_stream(base_input.clone()).await.unwrap();
    assert!(!after_edit.1 && after_edit.0.id == run_id);
    assert_eq!(
        after_edit.0.selection.as_ref().unwrap().model,
        "bound-model-v1"
    );

    let stale_new = input_for(&h, &profile, "req-stale", "p").await;
    assert!(matches!(
        svc.start_profile_stream(stale_new).await.unwrap_err(),
        ServiceError::Conflict(_)
    ));

    h.profiles.delete_profile(&profile.id).await.unwrap();
    let after_delete = svc.start_profile_stream(base_input.clone()).await.unwrap();
    assert!(!after_delete.1 && after_delete.0.id == run_id);
    assert_eq!(plan.stream_calls.load(Ordering::SeqCst), 1);

    let off_profile = import_profile(
        &h.profiles,
        &h.store,
        "mock-off",
        "mock",
        "http://127.0.0.1:19002",
        "m",
        Some(json!({"streaming": false})),
    )
    .await;
    assert_eq!(
        svc.start_profile_stream(input_for(&h, &off_profile, "req-off", "p").await)
            .await
            .unwrap_err(),
        ServiceError::InvalidInput("profile streaming capability is disabled")
    );

    let mut wrong_store = input_for(&h, &off_profile, "req-ws", "p").await;
    wrong_store.expected_store_identity = "other-store".to_owned();
    assert_eq!(
        svc.start_profile_stream(wrong_store).await.unwrap_err(),
        ServiceError::StoreIdentityMismatch
    );

    let pending = import_profile(
        &h.profiles,
        &h.store,
        "openai-chat-pending",
        "openai-chat",
        "https://api.example.com",
        "m",
        None,
    )
    .await;
    assert!(matches!(
        svc.start_profile_stream(input_for(&h, &pending, "req-pend", "p").await)
            .await
            .unwrap_err(),
        ServiceError::InvalidInput(_)
    ));

    let responses_no_key = import_profile(
        &h.profiles,
        &h.store,
        "resp-no-key",
        "openai-responses",
        "http://127.0.0.1:19003/v1",
        "gpt-synthetic",
        None,
    )
    .await;
    let mut responses_reg = ProviderRegistry::new();
    responses_reg
        .register(Arc::new(
            auqaflow_providers::OpenAiResponsesAdapterFactory::new(),
        ))
        .unwrap();
    let svc_resp = service_with_registry(&h, responses_reg, None);
    assert_eq!(
        svc_resp
            .start_profile_stream(input_for(&h, &responses_no_key, "req-nk", "p").await)
            .await
            .unwrap_err(),
        ServiceError::InvalidInput("profile credential is not configured")
    );

    assert_eq!(plan.stream_calls.load(Ordering::SeqCst), 1);
    let svc_restart = service_with_registry(&h, registry_with_script(plan.clone()), None);
    let replay_after_service_restart = svc_restart.start_profile_stream(base_input).await.unwrap();
    assert!(!replay_after_service_restart.1 && replay_after_service_restart.0.id == run_id);
    assert_eq!(plan.stream_calls.load(Ordering::SeqCst), 1);

    svc.shutdown_runs_checked().await.unwrap();
    svc_restart.shutdown_runs_checked().await.unwrap();
    let _ = responses_adapter_capabilities;
}

fn clone_script_fields(s: &Script) -> Script {
    Script {
        chunks: s.chunks.clone(),
        chunk_delay_ms: s.chunk_delay_ms,
        gate_after_chunks: s.gate_after_chunks,
        hang_before_chunks: s.hang_before_chunks,
        gate: s.gate.clone(),
        completion: s.completion.clone(),
        stream_calls: AtomicUsize::new(0),
        producer_dropped: AtomicBool::new(false),
        requests: Mutex::new(Vec::new()),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_before_headers_and_after_partial_stops_producer_and_keeps_partial_text() {
    let h = harness("cancel").await;
    let plan_a = Arc::new(Script {
        chunks: vec![],
        hang_before_chunks: true,
        completion: Ok(StreamCompletion {
            finish_reason: FinishReason::Stop,
            usage: None,
        }),
        ..clone_script_fields(&Script::finish(FinishReason::Stop, None))
    });
    let fast_cfg = StreamRunConfig {
        max_output_bytes: 100_000,
        batch_max_bytes: 8,
        flush_interval: Duration::from_millis(10),
    };
    let svc_a = service_with_registry(
        &h,
        registry_with_script(plan_a.clone()),
        Some(fast_cfg.clone()),
    );
    let profile = import_profile(
        &h.profiles,
        &h.store,
        "mock-cancel",
        "mock",
        "http://127.0.0.1:19010",
        "m",
        None,
    )
    .await;
    let (run_a, _) = svc_a
        .start_profile_stream(input_for(&h, &profile, "cancel-a", "p").await)
        .await
        .unwrap();
    timeout(Duration::from_secs(5), async {
        while plan_a.stream_calls.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        svc_a.cancel_run(run_a.id.clone()).await.unwrap().state,
        RunState::Cancelled
    );
    let final_a = wait_run_terminal(&svc_a, &run_a.id).await;
    assert_eq!(final_a.state, RunState::Cancelled);
    timeout(Duration::from_secs(2), async {
        while !plan_a.producer_dropped.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("producer task dropped promptly on pre-headers cancel");
    assert_eq!(terminal_event_count(&svc_a, &run_a.id).await, 1);

    let plan_b = Arc::new(Script {
        chunks: vec!["ab".to_owned(), "雪🌊".to_owned()],
        chunk_delay_ms: 0,
        gate_after_chunks: Some(2),
        hang_before_chunks: false,
        gate: Arc::new(Notify::new()),
        completion: Ok(StreamCompletion {
            finish_reason: FinishReason::Stop,
            usage: Some(TokenUsage {
                input_tokens: 1,
                output_tokens: 1,
            }),
        }),
        stream_calls: AtomicUsize::new(0),
        producer_dropped: AtomicBool::new(false),
        requests: Mutex::new(Vec::new()),
    });
    let svc_b = service_with_registry(&h, registry_with_script(plan_b.clone()), Some(fast_cfg));
    let (run_b, _) = svc_b
        .start_profile_stream(input_for(&h, &profile, "cancel-b", "p").await)
        .await
        .unwrap();
    timeout(Duration::from_secs(5), async {
        loop {
            if read_all_output(&svc_b, &run_b.id).await == "ab雪🌊" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("incremental text persisted before server terminal");
    assert_eq!(
        svc_b.get_run(run_b.id.clone()).await.unwrap().0.state,
        RunState::Running
    );

    svc_b.cancel_run(run_b.id.clone()).await.unwrap();
    let final_b = wait_run_terminal(&svc_b, &run_b.id).await;
    assert_eq!(final_b.state, RunState::Cancelled);
    assert_eq!(final_b.finish_reason.as_deref(), Some("cancelled"));
    assert!(final_b.result_text.is_none());
    plan_b.gate.notify_waiters();
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(read_all_output(&svc_b, &run_b.id).await, "ab雪🌊");
    assert_eq!(terminal_event_count(&svc_b, &run_b.id).await, 1);

    svc_a.shutdown_runs_checked().await.unwrap();
    svc_b.shutdown_runs_checked().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_vs_completion_race_commits_exactly_one_terminal_and_disconnect_admission_finishes()
{
    let h = harness("race").await;
    for round in 0..8 {
        let plan = Script {
            chunks: vec!["x".to_owned(); 4],
            chunk_delay_ms: 5,
            ..clone_script_fields(&Script::finish(FinishReason::Stop, None))
        };
        let plan = Arc::new(plan);
        let svc = service_with_registry(&h, registry_with_script(plan), None);
        let profile = import_profile(
            &h.profiles,
            &h.store,
            &format!("race-p-{round}"),
            "mock",
            "http://127.0.0.1:19100",
            "m",
            None,
        )
        .await;
        let (run, _) = svc
            .start_profile_stream(input_for(&h, &profile, &format!("race-{round}"), "p").await)
            .await
            .unwrap();
        let cancel_svc = Arc::clone(&svc);
        let cancel_id = run.id.clone();
        let cancel_handle = tokio::spawn(async move { cancel_svc.cancel_run(cancel_id).await });
        let done = wait_run_terminal(&svc, &run.id).await;
        let _ = cancel_handle.await.unwrap();
        assert_eq!(terminal_event_count(&svc, &run.id).await, 1);
        assert!(matches!(
            done.state,
            RunState::Succeeded | RunState::Cancelled
        ));
        if done.state != RunState::Succeeded {
            assert!(done.result_text.is_none());
            assert_ne!(done.finish_reason.as_deref(), Some("stop"));
        }
        svc.shutdown_runs_checked().await.unwrap();
    }

    let h2 = harness("disc-admit").await;
    let plan = Script {
        chunks: vec!["dis".to_owned(), "connect-".to_owned(), "雪".to_owned()],
        chunk_delay_ms: 5,
        ..clone_script_fields(&Script::finish(FinishReason::Stop, None))
    };
    let plan = Arc::new(plan);
    let svc = service_with_registry(&h2, registry_with_script(plan.clone()), None);
    let profile = import_profile(
        &h2.profiles,
        &h2.store,
        "mock-disc",
        "mock",
        "http://127.0.0.1:19120",
        "m",
        None,
    )
    .await;

    let db_path = h2.tmp.0.join("store").join("state.db");
    let lock_conn = tokio::task::spawn_blocking(move || {
        let conn = rusqlite::Connection::open(db_path).unwrap();
        conn.busy_timeout(Duration::from_secs(3)).unwrap();
        conn.execute_batch("PRAGMA foreign_keys = ON; BEGIN IMMEDIATE;")
            .unwrap();
        conn
    })
    .await
    .unwrap();

    let svc_for_call = Arc::clone(&svc);
    let input = input_for(&h2, &profile, "disc-req", "hello").await;
    let waiter = tokio::spawn(async move { svc_for_call.start_profile_stream(input).await });
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        !waiter.is_finished(),
        "admission write blocked by external lock"
    );
    waiter.abort();
    drop(waiter);
    tokio::task::spawn_blocking(move || {
        lock_conn.execute_batch("ROLLBACK;").unwrap();
        drop(lock_conn);
    })
    .await
    .unwrap();

    let run_id = timeout(Duration::from_secs(5), async {
        loop {
            let runs = h2
                .store
                .get_session_detail(h2.session_id.clone(), 0, 32, 0, 32)
                .await
                .unwrap()
                .1;
            if let Some(r) = runs.into_iter().find(|r| r.request_key == "disc-req") {
                break r.id;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("run durably admitted even after caller disconnect");

    let done = wait_run_terminal(&svc, &run_id).await;
    assert_eq!(done.state, RunState::Succeeded);
    assert_eq!(read_all_output(&svc, &run_id).await, "disconnect-雪");
    assert_eq!(plan.stream_calls.load(Ordering::SeqCst), 1);
    svc.shutdown_runs_checked().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finish_reason_error_mappings_and_usage_absence() {
    let h = harness("mapping").await;
    let profile = import_profile(
        &h.profiles,
        &h.store,
        "mock-map",
        "mock",
        "http://127.0.0.1:19130",
        "m",
        None,
    )
    .await;
    let u = |i, o| {
        Some(TokenUsage {
            input_tokens: i,
            output_tokens: o,
        })
    };

    type Case = (
        &'static str,
        Arc<Script>,
        RunState,
        Option<&'static str>,
        Option<&'static str>,
    );
    let cases: Vec<Case> = vec![
        (
            "max-tokens",
            Script::finish(FinishReason::MaxTokens, u(3, 9)),
            RunState::Succeeded,
            Some("max_tokens"),
            Some("max_tokens"),
        ),
        (
            "incomplete",
            Script::finish(FinishReason::Incomplete, u(4, 5)),
            RunState::Failed,
            Some("incomplete"),
            Some("provider_incomplete"),
        ),
        (
            "timeout",
            Script::fail(ProviderError::Timeout),
            RunState::Failed,
            None,
            Some("provider_timeout"),
        ),
        (
            "auth",
            Script::fail(ProviderError::Authentication("bad".into())),
            RunState::Failed,
            None,
            Some("provider_authentication_failed"),
        ),
        (
            "rate",
            Script::fail(ProviderError::RateLimited),
            RunState::Failed,
            None,
            Some("provider_rate_limited"),
        ),
        (
            "transport",
            Script::fail(ProviderError::Unavailable("net".into())),
            RunState::Failed,
            None,
            Some("provider_unavailable"),
        ),
        (
            "cancelled-provider",
            Script::finish(FinishReason::Cancelled, None),
            RunState::Cancelled,
            Some("cancelled"),
            Some("provider_cancelled"),
        ),
    ];

    for (label, plan, expected_state, expected_finish, expected_reason) in cases {
        let svc = service_with_registry(&h, registry_with_script(plan), None);
        let (run, _) = svc
            .start_profile_stream(input_for(&h, &profile, &format!("key-{label}"), "prompt").await)
            .await
            .unwrap();
        let done = wait_run_terminal(&svc, &run.id).await;
        assert_eq!(done.state, expected_state, "{label}");
        assert_eq!(done.finish_reason.as_deref(), expected_finish, "{label}");
        assert_eq!(done.stop_reason.as_deref(), expected_reason, "{label}");
        assert_eq!(
            read_all_output(&svc, &run.id).await,
            "partial-雪",
            "{label}"
        );
        if expected_state == RunState::Succeeded && label != "max-tokens" {
            assert_eq!(done.result_text.as_deref(), Some("partial-雪"));
        } else {
            assert!(done.result_text.is_none(), "{label}");
        }
        if expected_state == RunState::Succeeded && label == "max-tokens" {
            assert_eq!((done.input_tokens, done.output_tokens), (Some(3), Some(9)));
            let page = svc
                .get_stream_output_page(run.id.clone(), None, None)
                .await
                .unwrap();
            assert_eq!(
                page.message_status,
                auqaflow_core::StreamMessageStatus::Partial
            );
            assert_eq!(page.text, "partial-雪");
        } else if label == "incomplete" {
            assert_eq!((done.input_tokens, done.output_tokens), (Some(4), Some(5)));
        } else {
            assert_eq!((done.input_tokens, done.output_tokens), (None, None));
        }
        assert_eq!(terminal_event_count(&svc, &run.id).await, 1);
        svc.shutdown_runs_checked().await.unwrap();
    }

    let no_usage_profile = import_profile(
        &h.profiles,
        &h.store,
        "mock-no-usage",
        "mock",
        "http://127.0.0.1:19131",
        "m",
        Some(json!({"usage": false})),
    )
    .await;
    let svc_no_u = service_with_registry(
        &h,
        registry_with_script(Script::finish(FinishReason::Stop, u(99, 99))),
        None,
    );
    let (run, _) = svc_no_u
        .start_profile_stream(input_for(&h, &no_usage_profile, "no-usage-k", "prompt").await)
        .await
        .unwrap();
    let done = wait_run_terminal(&svc_no_u, &run.id).await;
    assert_eq!(done.state, RunState::Succeeded);
    assert_eq!((done.input_tokens, done.output_tokens), (None, None));
    svc_no_u.shutdown_runs_checked().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explicit_output_limit_and_controlled_storage_fault_preserve_partial_once() {
    let h = harness("limits").await;
    let profile = import_profile(
        &h.profiles,
        &h.store,
        "mock-limit",
        "mock",
        "http://127.0.0.1:19140",
        "m",
        None,
    )
    .await;
    let full_text = "0123456789abcdef".repeat(8);
    let plan = Arc::new(Script {
        chunks: vec![full_text.clone()],
        chunk_delay_ms: 0,
        ..clone_script_fields(&Script::finish(FinishReason::Stop, None))
    });
    // Single 128-byte delta -> char-boundary slice to 40 byte limit.
    let svc = service_with_registry(
        &h,
        registry_with_script(plan.clone()),
        Some(StreamRunConfig {
            max_output_bytes: 40,
            batch_max_bytes: 8,
            flush_interval: Duration::from_millis(5),
        }),
    );
    let (run, _) = svc
        .start_profile_stream(input_for(&h, &profile, "limit-key", "prompt").await)
        .await
        .unwrap();
    let done = wait_run_terminal(&svc, &run.id).await;
    assert_eq!(done.state, RunState::Failed);
    assert_eq!(done.stop_reason.as_deref(), Some("run_output_limit"));
    assert_eq!(done.finish_reason.as_deref(), Some("output_limit"));
    assert_eq!(read_all_output(&svc, &run.id).await, &full_text[..40]);
    assert_eq!(terminal_event_count(&svc, &run.id).await, 1);
    svc.shutdown_runs_checked().await.unwrap();

    let h2 = harness("storage-fault").await;
    let profile2 = import_profile(
        &h2.profiles,
        &h2.store,
        "mock-fault",
        "mock",
        "http://127.0.0.1:19141",
        "m",
        None,
    )
    .await;
    let fault_plan = Arc::new(Script {
        chunks: vec![
            "first".to_owned(),
            "-second".to_owned(),
            "-third".to_owned(),
        ],
        chunk_delay_ms: 120,
        ..clone_script_fields(&Script::finish(FinishReason::Stop, None))
    });
    let svc2 = service_with_registry(
        &h2,
        registry_with_script(fault_plan.clone()),
        Some(StreamRunConfig {
            max_output_bytes: 100_000,
            batch_max_bytes: 64,
            flush_interval: Duration::from_millis(10),
        }),
    );
    let db_path = h2.tmp.0.join("store").join("state.db");
    let setup_conn = rusqlite::Connection::open(&db_path).unwrap();
    setup_conn
        .execute_batch(
            "PRAGMA foreign_keys = ON;
             CREATE TRIGGER fail_late_segments BEFORE INSERT ON run_stream_segments
             WHEN NEW.byte_offset > 0 BEGIN SELECT RAISE(ABORT, 'synthetic stream fault'); END;",
        )
        .unwrap();
    drop(setup_conn);

    let (run2, _) = svc2
        .start_profile_stream(input_for(&h2, &profile2, "fault-key", "prompt").await)
        .await
        .unwrap();
    let done2 = wait_run_terminal(&svc2, &run2.id).await;
    assert_eq!(done2.state, RunState::Failed);
    assert_eq!(
        done2.stop_reason.as_deref(),
        Some("storage_progress_failed")
    );
    assert_eq!(read_all_output(&svc2, &run2.id).await, "first");
    assert_eq!(terminal_event_count(&svc2, &run2.id).await, 1);
    assert!(
        !svc2.is_degraded(),
        "handled storage fault persists clean terminal"
    );
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(read_all_output(&svc2, &run2.id).await, "first");
    svc2.shutdown_runs_checked().await.unwrap();
}

struct CapturedHttp {
    method: String,
    target: String,
    authorization: Option<String>,
    body: Vec<u8>,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn responses_loopback_fixture_streams_incrementally_with_bound_model_endpoint() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let captured = Arc::new(Mutex::new(Vec::<CapturedHttp>::new()));
    let first_delta_sent = Arc::new(Notify::new());
    let release_terminal = Arc::new(Notify::new());

    let cap_for_server = Arc::clone(&captured);
    let first_notify = Arc::clone(&first_delta_sent);
    let release_gate = Arc::clone(&release_terminal);
    let server_task = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let captured = cap_for_server.clone();
            let first_notify = first_notify.clone();
            let release = release_gate.clone();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                let head_end = loop {
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos + 4;
                    }
                    if socket.read(&mut chunk).await.unwrap_or(0) == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..]);
                };
                let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
                let content_len = head
                    .lines()
                    .find_map(|line| {
                        let (k, v) = line.split_once(':')?;
                        if k.eq_ignore_ascii_case("content-length") {
                            v.trim().parse::<usize>().ok()
                        } else {
                            None
                        }
                    })
                    .unwrap_or(0);
                while buf.len() < head_end + content_len {
                    if socket.read(&mut chunk).await.unwrap_or(0) == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..]);
                }
                let request_line = head.lines().next().unwrap_or_default().to_owned();
                let mut parts = request_line.split_whitespace();
                let method = parts.next().unwrap_or_default().to_owned();
                let target = parts.next().unwrap_or_default().to_owned();
                let authorization = head.lines().find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.eq_ignore_ascii_case("authorization")
                        .then(|| v.trim().to_owned())
                });
                captured.lock().unwrap().push(CapturedHttp {
                    method,
                    target,
                    authorization,
                    body: buf[head_end..head_end + content_len].to_vec(),
                });

                let head_bytes = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
                if socket.write_all(head_bytes).await.is_err() {
                    return;
                }
                let send_sse = |payload: Value| -> Vec<u8> {
                    let text = format!("data: {payload}\n\n");
                    format!("{:x}\r\n{}\r\n", text.len(), text).into_bytes()
                };
                let first = send_sse(json!({
                    "type": "response.output_text.delta", "item_id": "msg_1",
                    "output_index": 0, "content_index": 0, "delta": "雪宝 "
                }));
                if socket.write_all(&first).await.is_err() || socket.flush().await.is_err() {
                    return;
                }
                first_notify.notify_one();
                release.notified().await;

                let second_delta = send_sse(
                    json!({"type": "response.output_text.delta", "item_id": "msg_1", "output_index": 0, "content_index": 0, "delta": "世界"}),
                );
                if socket.write_all(&second_delta).await.is_err() {
                    return;
                }
                let tail_text = "data: {\"type\":\"response.output_text.done\",\"item_id\":\"msg_1\",\"output_index\":0,\"content_index\":0,\"text\":\"雪宝 世界\"}\n\n";
                let tail_json = json!({
                    "type": "response.completed",
                    "response": {
                        "status": "completed",
                        "output": [{"id": "msg_1", "type": "message", "role": "assistant", "status": "completed", "content": [{"type": "output_text", "text": "雪宝 世界"}]}],
                        "usage": {"input_tokens": 9, "output_tokens": 4}
                    }
                });
                let tail_done = format!("data: {tail_json}\n\ndata: [DONE]\n\n");
                let combined = format!("{tail_text}{tail_done}");
                let chunk = format!("{:x}\r\n{}\r\n0\r\n\r\n", combined.len(), combined);
                let _ = socket.write_all(chunk.as_bytes()).await;
                let _ = socket.flush().await;
                let _ = socket.shutdown().await;
            });
        }
    });

    let h = harness("resp-fixture").await;
    let profile = import_profile(
        &h.profiles,
        &h.store,
        "resp-bound",
        "openai-responses",
        &format!("http://{addr}/tenant/v1/"),
        "bound-fixture-model",
        None,
    )
    .await;
    h.profiles
        .set_credential(&profile.id, CANARY)
        .await
        .unwrap();
    let profile = h.store.get_profile(&profile.id).await.unwrap().unwrap();

    let svc = service_with_registry(&h, ProviderRegistry::builtin(), None);
    let mut input = input_for(&h, &profile, "resp-req-1", "synthetic hello").await;
    input.max_output_tokens = Some(128);
    let (run, created) = svc.start_profile_stream(input.clone()).await.unwrap();
    assert!(created);

    timeout(Duration::from_secs(5), async {
        first_delta_sent.notified().await;
        loop {
            let text = read_all_output(&svc, &run.id).await;
            if text.contains("雪宝 ") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("incremental text persisted before terminal record from HTTP fixture");

    assert_eq!(
        svc.get_run(run.id.clone()).await.unwrap().0.state,
        RunState::Running
    );
    h.profiles
        .update_profile(
            &profile.id,
            ProfileUpdatePatch {
                model: Some("edited-model-later".to_owned()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    release_terminal.notify_waiters();

    let done = wait_run_terminal(&svc, &run.id).await;
    assert_eq!(done.state, RunState::Succeeded, "run detail: {done:?}");
    assert_eq!(done.result_text.as_deref(), Some("雪宝 世界"));
    assert_eq!(done.input_tokens, Some(9));
    assert_eq!(done.output_tokens, Some(4));
    let sel = done.selection.as_ref().unwrap();
    assert_eq!(sel.model, "bound-fixture-model");
    assert_eq!(sel.base_url, format!("http://{addr}/tenant/v1"));

    {
        let reqs = captured.lock().unwrap();
        assert_eq!(reqs.len(), 1, "only one model HTTP request");
        assert_eq!(reqs[0].method, "POST");
        assert_eq!(reqs[0].target, "/tenant/v1/responses");
        assert_eq!(
            reqs[0].authorization.as_deref(),
            Some(format!("Bearer {CANARY}").as_str())
        );
        let body: Value = serde_json::from_slice(&reqs[0].body).unwrap();
        assert_eq!(body["model"], json!("bound-fixture-model"));
        assert_eq!(body["max_output_tokens"], json!(128));
        assert_eq!(body["input"][0]["content"], json!("synthetic hello"));
    }

    let replay = svc.start_profile_stream(input).await.unwrap();
    assert!(!replay.1 && replay.0.id == run.id);
    assert_eq!(captured.lock().unwrap().len(), 1);

    assert!(!format!("{done:?}").contains(CANARY));
    assert_eq!(terminal_event_count(&svc, &run.id).await, 1);
    svc.shutdown_runs_checked().await.unwrap();
    server_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transient_sqlite_busy_during_stream_batches_reconciles_without_duplicates() {
    let h = harness("busy-stream").await;
    let plan = Arc::new(Script {
        chunks: vec![
            "batch-alpha-".to_owned(),
            "batch-beta-".to_owned(),
            "雪尾".to_owned(),
        ],
        chunk_delay_ms: 30,
        ..clone_script_fields(&Script::finish(FinishReason::Stop, None))
    });
    let svc = service_with_registry(
        &h,
        registry_with_script(plan.clone()),
        Some(StreamRunConfig {
            max_output_bytes: 100_000,
            batch_max_bytes: 8,
            flush_interval: Duration::from_millis(10),
        }),
    );
    let profile = import_profile(
        &h.profiles,
        &h.store,
        "mock-busy",
        "mock",
        "http://127.0.0.1:19160",
        "m",
        None,
    )
    .await;

    let db_path = h.tmp.0.join("store").join("state.db");
    let lock_conn = tokio::task::spawn_blocking(move || {
        let conn = rusqlite::Connection::open(db_path).unwrap();
        conn.busy_timeout(Duration::from_secs(4)).unwrap();
        conn.execute_batch("PRAGMA foreign_keys = ON; BEGIN IMMEDIATE;")
            .unwrap();
        conn
    })
    .await
    .unwrap();

    let svc_for_start = Arc::clone(&svc);
    let input = input_for(&h, &profile, "busy-key", "prompt").await;
    let start_handle = tokio::spawn(async move { svc_for_start.start_profile_stream(input).await });
    tokio::time::sleep(Duration::from_millis(120)).await;
    tokio::task::spawn_blocking(move || {
        lock_conn.execute_batch("COMMIT;").unwrap();
        drop(lock_conn);
    })
    .await
    .unwrap();

    let (run, created) = timeout(Duration::from_secs(10), start_handle)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(created);
    let done = wait_run_terminal(&svc, &run.id).await;
    assert_eq!(done.state, RunState::Succeeded);
    assert_eq!(
        read_all_output(&svc, &run.id).await,
        "batch-alpha-batch-beta-雪尾"
    );
    assert_eq!(
        done.result_text.as_deref(),
        Some("batch-alpha-batch-beta-雪尾")
    );
    assert_eq!(plan.stream_calls.load(Ordering::SeqCst), 1);
    assert_eq!(terminal_event_count(&svc, &run.id).await, 1);
    svc.shutdown_runs_checked().await.unwrap();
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

struct CancelGateStore {
    inner: Arc<SqliteStore>,
    cancel_open: tokio::sync::watch::Receiver<bool>,
    cancel_attempts: AtomicUsize,
}

impl RunStore for CancelGateStore {
    delegate_run_store!(
        open_workspace(p: PathBuf, d: String, n: i64) -> auqaflow_core::Workspace,
        create_session(s: auqaflow_core::SessionId, w: auqaflow_core::WorkspaceId, t: String, n: i64) -> auqaflow_core::Session,
        list_sessions(w: Option<auqaflow_core::WorkspaceId>, l: u32) -> Vec<auqaflow_core::Session>,
        get_session_detail(s: auqaflow_core::SessionId, a: u32, b: u32, c: u32, d: u32) -> (auqaflow_core::Session, Vec<Run>, Vec<auqaflow_core::StoredMessage>),
        start_run_record(p: auqaflow_core::CreateRunParams) -> auqaflow_core::StartRunRecord,
        get_run_by_key(s: auqaflow_core::SessionId, k: &str) -> Option<Run>,
        start_stream_run_record(p: auqaflow_core::CreateStreamRunParams) -> auqaflow_core::StartRunRecord,
        append_stream_batch(r: RunId, o: u64, t: String, n: i64) -> auqaflow_core::StreamBatchCommit,
        finalize_stream_run(r: auqaflow_core::StreamFinalizeRequest) -> Run,
        get_stream_output_page(r: RunId, a: u64, m: usize) -> auqaflow_core::StreamOutputPage,
        begin_run(r: RunId, n: i64) -> Option<Run>,
        record_progress(r: RunId, d: String, n: i64) -> Option<Run>,
        complete_run(r: RunId, t: String, n: i64) -> Option<Run>,
        fail_run(r: RunId, s: String, n: i64) -> Option<Run>,
        recover_interrupted(n: i64) -> u32,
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

    fn cancel_run(
        &self,
        run_id: RunId,
        reason: String,
        now_ms: i64,
    ) -> impl std::future::Future<Output = Result<Run, auqaflow_core::StorageError>> + Send {
        let inner = Arc::clone(&self.inner);
        let mut rx = self.cancel_open.clone();
        self.cancel_attempts.fetch_add(1, Ordering::SeqCst);
        async move {
            while !*rx.borrow_and_update() {
                if rx.changed().await.is_err() {
                    break;
                }
            }
            inner.cancel_run(run_id, reason, now_ms).await
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn active_worker_cancel_persistence_drain_keeps_run_supervised_across_graces() {
    let h = harness("active-drain-gate").await;
    let profile = import_profile(
        &h.profiles,
        &h.store,
        "mock-active-drain",
        "mock",
        "http://127.0.0.1:19150",
        "m",
        None,
    )
    .await;

    let (open_tx, open_rx) = tokio::sync::watch::channel(false);
    let wrapped = Arc::new(CancelGateStore {
        inner: Arc::clone(&h.store),
        cancel_open: open_rx,
        cancel_attempts: AtomicUsize::new(0),
    });
    let profiles = Arc::new(ProfileService::new(
        Arc::clone(&wrapped),
        Arc::new(InMemoryCredentialVault::new()),
        STORE_ID.to_owned(),
    ));
    let plan = Arc::new(Script {
        chunks: vec!["active-prefix".to_owned(), "late".to_owned()],
        gate_after_chunks: Some(1),
        ..clone_script_fields(&Script::finish(FinishReason::Stop, None))
    });
    let svc = Arc::new(
        RunService::new(
            Arc::clone(&wrapped),
            Arc::new(auqaflow_providers::MockProvider::new()),
            h.store.commit_watch(),
        )
        .with_profile_streaming(profiles, Arc::new(registry_with_script(plan.clone())))
        .with_shutdown_grace(Duration::from_millis(100)),
    );

    let input = StartProfileStreamInput {
        session_id: h.session_id.clone(),
        request_key: "active-drain-key".to_owned(),
        prompt: "prompt".to_owned(),
        profile_id: profile.id.clone(),
        expected_base_url: profile.base_url.clone(),
        expected_profile_revision: profile.revision.clone(),
        expected_store_identity: STORE_ID.to_owned(),
        max_output_tokens: None,
    };
    let (run, _) = svc.start_profile_stream(input).await.unwrap();

    timeout(Duration::from_secs(5), async {
        loop {
            let page = svc
                .get_stream_output_page(run.id.clone(), None, None)
                .await
                .unwrap();
            if page.text == "active-prefix" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("prefix committed before shutdown");

    let drain_svc = Arc::clone(&svc);
    let drain_task = tokio::spawn(async move { drain_svc.shutdown_runs_checked().await });

    tokio::time::sleep(Duration::from_millis(450)).await;
    assert!(
        !drain_task.is_finished(),
        "shutdown must not give up or release active worker across grace intervals"
    );
    assert!(wrapped.cancel_attempts.load(Ordering::SeqCst) >= 1);
    assert_eq!(
        svc.active_run_count(),
        1,
        "worker still alive while cancel blocked"
    );
    assert!(matches!(
        SqliteStore::open(h.tmp.0.join("store")).await,
        Err(auqaflow_core::StorageError::StoreLocked)
    ));

    open_tx.send(true).unwrap();
    timeout(Duration::from_secs(10), drain_task)
        .await
        .expect("drain finishes once cancel persistence gate opens")
        .unwrap()
        .unwrap();

    let done = wait_run_terminal(&svc, &run.id).await;
    assert_eq!(done.state, RunState::Cancelled);
    assert_eq!(read_all_output(&svc, &run.id).await, "active-prefix");
    assert_eq!(terminal_event_count(&svc, &run.id).await, 1);
    assert_eq!(svc.active_run_count(), 0);
    assert!(!svc.is_degraded());
    h.store.shutdown().await.unwrap();
}

#[tokio::test]
async fn single_huge_delta_near_cap_splits_into_bounded_replayable_segments() {
    let h = harness("huge-cap-batches").await;
    let profile = import_profile(
        &h.profiles,
        &h.store,
        "mock-huge-cap",
        "mock",
        "http://127.0.0.1:19151",
        "m",
        None,
    )
    .await;

    let pattern = "雪\"\\\u{1}\t🌊abcd";
    let mut huge = String::new();
    while huge.len() < 200_000 {
        huge.push_str(pattern);
    }
    let limit = 50_007usize;
    let mut end = limit;
    while !huge.is_char_boundary(end) {
        end -= 1;
    }
    let expected = huge[..end].to_owned();

    let plan = Arc::new(Script {
        chunks: vec![huge.clone()],
        chunk_delay_ms: 0,
        ..clone_script_fields(&Script::finish(FinishReason::Stop, None))
    });
    let svc = service_with_registry(
        &h,
        registry_with_script(plan),
        Some(StreamRunConfig {
            max_output_bytes: limit,
            batch_max_bytes: 1024,
            flush_interval: Duration::from_millis(5),
        }),
    );
    let input = StartProfileStreamInput {
        session_id: h.session_id.clone(),
        request_key: "huge-cap-key".to_owned(),
        prompt: "prompt".to_owned(),
        profile_id: profile.id.clone(),
        expected_base_url: profile.base_url.clone(),
        expected_profile_revision: profile.revision.clone(),
        expected_store_identity: STORE_ID.to_owned(),
        max_output_tokens: None,
    };
    let (run, _) = svc.start_profile_stream(input).await.unwrap();
    let done = wait_run_terminal(&svc, &run.id).await;
    assert_eq!(done.state, RunState::Failed);
    assert_eq!(done.finish_reason.as_deref(), Some("output_limit"));
    assert_eq!(done.output_bytes, expected.len() as u64);
    assert_eq!(read_all_output(&svc, &run.id).await, expected);

    let mut cursor = 0u64;
    let mut rebuilt = String::new();
    let mut expected_offset = 0u64;
    let mut seqs = Vec::new();
    loop {
        let page = svc
            .subscribe_events(run.id.clone(), cursor, Some(1), Some(0))
            .await
            .unwrap();
        assert_eq!(page.events.len(), 1);
        for ev in &page.events {
            seqs.push(ev.seq);
            if let Some(off) = ev.byte_offset {
                assert_eq!(off, expected_offset);
                if let Some(content) = &ev.message_content {
                    assert!(content.len() <= auqaflow_core::MAX_STREAM_SEGMENT_BYTES);
                    assert!(ev.state == RunState::Running || ev.message_content.is_some());
                    rebuilt.push_str(content);
                    expected_offset += content.len() as u64;
                }
            }
        }
        cursor = page.next_cursor;
        if !page.has_more {
            break;
        }
    }
    seqs.sort_unstable();
    assert!(
        seqs.windows(2).all(|w| w[1] == w[0] + 1),
        "seq strictly increasing"
    );
    assert_eq!(rebuilt, expected);
    assert_eq!(expected_offset, expected.len() as u64);
    assert_eq!(terminal_event_count(&svc, &run.id).await, 1);
    svc.shutdown_runs_checked().await.unwrap();
    h.store.shutdown().await.unwrap();
}

struct VirtualGateFactory {
    entered: Arc<Notify>,
    gate: Arc<std::sync::Mutex<bool>>,
    cv: Arc<std::sync::Condvar>,
    stream_calls: Arc<AtomicUsize>,
}

struct VirtualCountingProvider {
    stream_calls: Arc<AtomicUsize>,
}

impl Provider for VirtualCountingProvider {
    fn complete(
        &self,
        _: &ModelRequest,
        _: Option<&auqaflow_core::Credential>,
    ) -> Result<ModelResponse, ProviderError> {
        Err(ProviderError::UnsupportedCapability("sync"))
    }

    fn stream(&self, _: ModelRequest) -> auqaflow_core::ProviderStream {
        self.stream_calls.fetch_add(1, Ordering::SeqCst);
        auqaflow_core::ProviderStream::immediate_error(ProviderError::Unavailable(
            "must not dispatch".to_owned(),
        ))
    }

    fn capabilities(&self) -> ModelCapabilities {
        ModelCapabilities {
            streaming: true,
            ..ModelCapabilities::default()
        }
    }
}

impl ProviderAdapterFactory for VirtualGateFactory {
    fn protocol(&self) -> ProtocolFamily {
        ProtocolFamily::Mock
    }

    fn is_implemented(&self) -> bool {
        true
    }

    fn capabilities(&self) -> ModelCapabilities {
        ModelCapabilities {
            streaming: true,
            ..ModelCapabilities::default()
        }
    }

    fn build(
        &self,
        _: &BoundProfileCredential,
    ) -> Result<Arc<dyn Provider>, ProviderRegistryError> {
        self.entered.notify_one();
        let mut open = self.gate.lock().unwrap();
        while !*open {
            open = self.cv.wait(open).unwrap();
        }
        Ok(Arc::new(VirtualCountingProvider {
            stream_calls: Arc::clone(&self.stream_calls),
        }))
    }
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn in_flight_factory_gate_past_30s_default_grace_keeps_store_and_never_dispatches() {
    let tmp = TempDir::new("inflight-virtual-30s");
    let data_dir = tmp.0.join("store");
    let store = Arc::new(SqliteStore::open(data_dir.clone()).await.unwrap());
    let vault: Arc<dyn auqaflow_core::CredentialStore> = Arc::new(InMemoryCredentialVault::new());
    let profiles = Arc::new(ProfileService::new(
        Arc::clone(&store),
        vault,
        STORE_ID.to_owned(),
    ));
    let profile = import_profile(
        &profiles,
        &store,
        "virtual-gate-mock",
        "mock",
        "http://127.0.0.1:19152",
        "m",
        None,
    )
    .await;

    let ws_root = tmp.0.join("ws");
    std::fs::create_dir_all(&ws_root).unwrap();
    let bootstrap = RunService::new(
        Arc::clone(&store),
        Arc::new(auqaflow_providers::MockProvider::new()),
        store.commit_watch(),
    );
    let ws = bootstrap.open_workspace(ws_root).await.unwrap();
    let session = bootstrap
        .create_session(ws.id, Some("s".to_owned()))
        .await
        .unwrap();

    let entered = Arc::new(Notify::new());
    let gate = Arc::new(std::sync::Mutex::new(false));
    let cv = Arc::new(std::sync::Condvar::new());
    let stream_calls = Arc::new(AtomicUsize::new(0));
    let mut registry = ProviderRegistry::new();
    registry
        .register(Arc::new(VirtualGateFactory {
            entered: Arc::clone(&entered),
            gate: Arc::clone(&gate),
            cv: Arc::clone(&cv),
            stream_calls: Arc::clone(&stream_calls),
        }))
        .unwrap();

    // Default shutdown_grace = 30 s; deliberately not overridden.
    let svc = Arc::new(
        RunService::new(
            Arc::clone(&store),
            Arc::new(auqaflow_providers::MockProvider::new()),
            store.commit_watch(),
        )
        .with_profile_streaming(profiles, Arc::new(registry)),
    );

    let input = StartProfileStreamInput {
        session_id: session.id.clone(),
        request_key: "virtual-30s-key".to_owned(),
        prompt: "prompt".to_owned(),
        profile_id: profile.id.clone(),
        expected_base_url: profile.base_url.clone(),
        expected_profile_revision: profile.revision.clone(),
        expected_store_identity: STORE_ID.to_owned(),
        max_output_tokens: None,
    };
    let start_task = tokio::spawn({
        let svc = Arc::clone(&svc);
        async move { svc.start_profile_stream(input).await }
    });
    entered.notified().await;

    let drain_task = tokio::spawn({
        let svc = Arc::clone(&svc);
        async move { svc.shutdown_runs_checked().await }
    });
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }

    // Cross the previous 30-second give-up deadline twice on the virtual clock.
    tokio::time::advance(Duration::from_secs(31)).await;
    assert!(
        !drain_task.is_finished(),
        "must not give up at 30s start deadline"
    );
    tokio::time::advance(Duration::from_secs(35)).await;
    assert!(
        !drain_task.is_finished(),
        "must not give up after 66s virtual time"
    );
    assert_eq!(svc.in_flight_start_count(), 1);
    assert!(matches!(
        SqliteStore::open(data_dir.clone()).await,
        Err(auqaflow_core::StorageError::StoreLocked)
    ));
    assert_eq!(stream_calls.load(Ordering::SeqCst), 0);

    {
        let mut open = gate.lock().unwrap();
        *open = true;
        cv.notify_all();
    }

    let start_res = start_task.await.unwrap();
    assert!(matches!(start_res, Err(ServiceError::ShuttingDown)));
    drain_task.await.unwrap().unwrap();
    assert_eq!(stream_calls.load(Ordering::SeqCst), 0);
    assert_eq!(svc.in_flight_start_count(), 0);
    assert!(
        store
            .get_run_by_key(session.id.clone(), "virtual-30s-key")
            .await
            .unwrap()
            .is_none()
    );
    store.shutdown().await.unwrap();
}
