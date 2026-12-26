use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use auqaflow_application::{
    ConversationPreviewInput, ConversationPreviewOutcome, ConversationTurnInput,
    HistoryConsentInput, InMemoryCredentialVault, ProfileService, ProfileUpdatePatch, RunService,
    ServiceError, StartProfileStreamInput, StreamRunConfig,
};
use auqaflow_core::{
    BoundProfileCredential, FinishReason, ModelCapabilities, ModelRequest, ModelResponse, Provider,
    ProviderError, ProviderProfile, Role, Run, RunId, RunState, RunStore, SessionId,
    StreamCompletion, StreamMessageStatus, TokenUsage,
};
use auqaflow_providers::{ProviderAdapterFactory, ProviderRegistry, ProviderRegistryError};
use auqaflow_storage::SqliteStore;
use serde_json::json;
use tokio::sync::{Notify, watch};
use tokio::task::JoinSet;
use tokio::time::timeout;

const STORE_ID: &str = "winfs-synthetic-store-identity-aq007";

struct TempDir(PathBuf);
impl TempDir {
    fn new(label: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path =
            std::env::temp_dir().join(format!("aq007-app-{label}-{}-{nanos}", std::process::id()));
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

enum ChatPlan {
    Reply {
        text: String,
        finish: FinishReason,
        usage: Option<TokenUsage>,
    },
    Gated {
        first: String,
        second: String,
    },
}

struct ChatProvider {
    plans: Mutex<VecDeque<ChatPlan>>,
    requests: Mutex<Vec<ModelRequest>>,
    stream_calls: AtomicUsize,
    entered: Arc<Notify>,
    release_all: Arc<Notify>,
    gated_waiting: Arc<AtomicUsize>,
}

impl ChatProvider {
    fn push(&self, plan: ChatPlan) {
        self.plans
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push_back(plan);
    }

    fn request_count(&self) -> usize {
        self.stream_calls.load(Ordering::SeqCst)
    }

    fn last_request(&self) -> ModelRequest {
        self.requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .last()
            .cloned()
            .expect("provider request recorded")
    }
}

impl Provider for ChatProvider {
    fn complete(
        &self,
        _: &ModelRequest,
        _: Option<&auqaflow_core::Credential>,
    ) -> Result<ModelResponse, ProviderError> {
        Err(ProviderError::UnsupportedCapability("sync"))
    }

    fn stream(&self, request: ModelRequest) -> auqaflow_core::ProviderStream {
        self.stream_calls.fetch_add(1, Ordering::SeqCst);
        self.requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request);
        let plan = self
            .plans
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front()
            .unwrap_or(ChatPlan::Reply {
                text: "default-reply".to_owned(),
                finish: FinishReason::Stop,
                usage: Some(TokenUsage {
                    input_tokens: 3,
                    output_tokens: 4,
                }),
            });
        let entered = Arc::clone(&self.entered);
        let release_all = Arc::clone(&self.release_all);
        let gated_waiting = Arc::clone(&self.gated_waiting);
        auqaflow_core::ProviderStream::spawn(16, move |tx, cancel| async move {
            match plan {
                ChatPlan::Reply {
                    text,
                    finish,
                    usage,
                } => {
                    let mut mid = text.len() / 2;
                    while mid > 0 && !text.is_char_boundary(mid) {
                        mid -= 1;
                    }
                    for part in [&text[..mid], &text[mid..]] {
                        if !part.is_empty() {
                            tx.send_text(part.to_owned())
                                .await
                                .map_err(|_| ProviderError::Unavailable("gone".to_owned()))?;
                        }
                    }
                    Ok(StreamCompletion {
                        finish_reason: finish,
                        usage,
                    })
                }
                ChatPlan::Gated { first, second } => {
                    tx.send_text(first)
                        .await
                        .map_err(|_| ProviderError::Unavailable("gone".to_owned()))?;
                    entered.notify_one();
                    gated_waiting.fetch_add(1, Ordering::SeqCst);
                    tokio::select! {
                        _ = release_all.notified() => {
                            tx.send_text(second).await.map_err(|_| ProviderError::Unavailable("gone".to_owned()))?;
                            Ok(StreamCompletion {
                                finish_reason: FinishReason::Stop,
                                usage: Some(TokenUsage { input_tokens: 4, output_tokens: 5 }),
                            })
                        }
                        _ = cancel.cancelled() => Ok(StreamCompletion {
                            finish_reason: FinishReason::Cancelled,
                            usage: None,
                        }),
                    }
                }
            }
        })
    }

    fn capabilities(&self) -> ModelCapabilities {
        ModelCapabilities {
            streaming: true,
            usage: true,
            ..ModelCapabilities::default()
        }
    }
}

struct ChatFactory {
    provider: Arc<ChatProvider>,
}

impl ProviderAdapterFactory for ChatFactory {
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
        Ok(self.provider.clone())
    }
}

struct BaseFixture {
    store: Arc<SqliteStore>,
    tmp: TempDir,
    ws_id: auqaflow_core::WorkspaceId,
    session_id: SessionId,
    provider: Arc<ChatProvider>,
}

async fn base_fixture(label: &str) -> BaseFixture {
    let tmp = TempDir::new(label);
    let store = Arc::new(SqliteStore::open(tmp.0.join("data")).await.unwrap());
    let ws_dir = tmp.0.join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();
    let bootstrap = RunService::new(
        Arc::clone(&store),
        Arc::new(auqaflow_providers::MockProvider::new()),
        store.commit_watch(),
    );
    let ws = bootstrap.open_workspace(ws_dir).await.unwrap();
    let session = bootstrap
        .create_session(ws.id.clone(), Some("chat".to_owned()))
        .await
        .unwrap();
    let provider = Arc::new(ChatProvider {
        plans: Mutex::new(VecDeque::new()),
        requests: Mutex::new(Vec::new()),
        stream_calls: AtomicUsize::new(0),
        entered: Arc::new(Notify::new()),
        release_all: Arc::new(Notify::new()),
        gated_waiting: Arc::new(AtomicUsize::new(0)),
    });
    BaseFixture {
        store,
        tmp,
        ws_id: ws.id,
        session_id: session.id,
        provider,
    }
}

struct Harness {
    svc: Arc<RunService<SqliteStore>>,
    profiles: Arc<ProfileService<SqliteStore>>,
    store: Arc<SqliteStore>,
    provider: Arc<ChatProvider>,
    session_id: SessionId,
    ws_id: auqaflow_core::WorkspaceId,
    _tmp: TempDir,
}

async fn harness(label: &str) -> Harness {
    let f = base_fixture(label).await;
    let profiles = Arc::new(ProfileService::new(
        Arc::clone(&f.store),
        Arc::new(InMemoryCredentialVault::new()),
        STORE_ID.to_owned(),
    ));
    let mut registry = ProviderRegistry::new();
    registry
        .register(Arc::new(ChatFactory {
            provider: Arc::clone(&f.provider),
        }))
        .unwrap();
    let svc = Arc::new(
        RunService::new(
            Arc::clone(&f.store),
            Arc::new(auqaflow_providers::MockProvider::new()),
            f.store.commit_watch(),
        )
        .with_profile_streaming(profiles.clone(), Arc::new(registry))
        .with_stream_run_config(StreamRunConfig {
            max_output_bytes: 1024 * 1024,
            batch_max_bytes: 1024,
            flush_interval: Duration::from_millis(10),
        }),
    );
    Harness {
        svc,
        profiles,
        store: f.store,
        provider: f.provider,
        session_id: f.session_id,
        ws_id: f.ws_id,
        _tmp: f.tmp,
    }
}

async fn import_profile<S: RunStore + 'static>(
    profiles: &ProfileService<S>,
    store: &S,
    id: &str,
    model: &str,
    base_url: &str,
) -> ProviderProfile {
    profiles
        .import_json(
            &json!({
                "format": "auqaflow.profile/1",
                "id": id,
                "protocol": "mock",
                "base_url": base_url,
                "model": model,
                "timeout_ms": 10000,
                "capabilities": { "streaming": true, "usage": true }
            })
            .to_string(),
            auqaflow_core::ProfileDuplicateMode::Reject,
        )
        .await
        .unwrap();
    store.get_profile(id).await.unwrap().unwrap()
}

fn turn_input(
    profile: &ProviderProfile,
    session_id: &SessionId,
    key: &str,
    prompt: &str,
) -> ConversationTurnInput {
    ConversationTurnInput {
        session_id: session_id.clone(),
        request_key: key.to_owned(),
        prompt: prompt.to_owned(),
        profile_id: profile.id.clone(),
        expected_base_url: profile.base_url.clone(),
        expected_profile_revision: profile.revision.clone(),
        expected_store_identity: STORE_ID.to_owned(),
        max_output_tokens: None,
        max_context_bytes: None,
        max_context_turns: None,
        max_estimated_tokens: None,
        expected_context_hash: None,
        expected_history_watermark: None,
        history_consent: None,
    }
}

fn preview_input(
    profile: &ProviderProfile,
    session_id: &SessionId,
    prompt: &str,
) -> ConversationPreviewInput {
    ConversationPreviewInput {
        session_id: session_id.clone(),
        prompt: prompt.to_owned(),
        profile_id: profile.id.clone(),
        expected_base_url: profile.base_url.clone(),
        expected_profile_revision: profile.revision.clone(),
        expected_store_identity: STORE_ID.to_owned(),
        max_context_bytes: None,
        max_context_turns: None,
        max_estimated_tokens: None,
    }
}

fn consent_from_preview(
    pv: &ConversationPreviewOutcome,
    session_id: &SessionId,
) -> HistoryConsentInput {
    HistoryConsentInput {
        confirm_share: true,
        context_hash: pv.context.context_hash.clone(),
        history_watermark: pv.context.history_watermark.clone(),
        session_id: session_id.as_str().to_owned(),
        target_profile_id: pv.profile_id.clone(),
        target_profile_revision: pv.profile_revision.clone(),
        target_protocol: pv.protocol.clone(),
        target_base_url: pv.base_url.clone(),
        target_model: pv.model.clone(),
        store_identity: STORE_ID.to_owned(),
    }
}

fn reason_map(items: &[auqaflow_core::OmittedReasonCount]) -> BTreeMap<String, u32> {
    items.iter().map(|c| (c.reason.clone(), c.count)).collect()
}

async fn wait_terminal<S: RunStore + 'static>(svc: &RunService<S>, run_id: &RunId) -> Run {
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
    .expect("run reaches terminal within 10s")
}

async fn read_output<S: RunStore + 'static>(svc: &RunService<S>, run_id: &RunId) -> String {
    let mut out = String::new();
    let mut after = 0u64;
    loop {
        let page = svc
            .get_stream_output_page(run_id.clone(), Some(after), Some(32768))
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

async fn release_gated_when(provider: &ChatProvider, gw_target: usize) {
    timeout(Duration::from_secs(5), async {
        while provider.gated_waiting.load(Ordering::SeqCst) < gw_target {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("expected gated producers reached waiting state");
    provider.release_all.notify_waiters();
}

async fn terminal_events<S: RunStore + 'static>(svc: &RunService<S>, run_id: &RunId) -> usize {
    let mut cursor = 0u64;
    let mut n = 0usize;
    loop {
        let page = svc
            .subscribe_events(run_id.clone(), cursor, Some(100), Some(0))
            .await
            .unwrap();
        n += page.events.iter().filter(|e| e.state.is_terminal()).count();
        cursor = page.next_cursor;
        if !page.has_more {
            break;
        }
    }
    n
}

fn msg(role: Role, content: impl Into<String>) -> auqaflow_core::Message {
    auqaflow_core::Message::new(role, content)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_turns_full_segmented_context_and_exact_replay_after_later_turns_and_profile_lifecycle()
{
    let h = harness("two-turns").await;
    let profile = import_profile(
        &h.profiles,
        &h.store,
        "p-main",
        "m-one",
        "http://127.0.0.1:19410",
    )
    .await;

    let reply1 = "答-雪🌊\"\\".repeat(6000);
    assert!(reply1.len() > 32 * 1024);
    h.provider.push(ChatPlan::Reply {
        text: reply1.clone(),
        finish: FinishReason::Stop,
        usage: Some(TokenUsage {
            input_tokens: 11,
            output_tokens: 22,
        }),
    });
    let t1_in = turn_input(&profile, &h.session_id, "turn-1", "p1-prompt");
    let out1 = h.svc.start_conversation_turn(t1_in.clone()).await.unwrap();
    assert!(out1.created);
    let meta1_original = out1.context.meta.clone();
    assert_eq!(meta1_original.session_total_runs, 0);
    assert!(meta1_original.included_run_ids.is_empty());

    let done1 = wait_terminal(&h.svc, &out1.run.id).await;
    assert_eq!(done1.state, RunState::Succeeded);
    assert!(
        done1.result_text.is_none(),
        ">32 KiB reply not stored inline"
    );
    assert_eq!(done1.input_tokens, Some(11));
    assert_eq!(done1.output_tokens, Some(22));
    assert_eq!(read_output(&h.svc, &out1.run.id).await, reply1);
    let page1 = h
        .svc
        .get_stream_output_page(out1.run.id.clone(), None, None)
        .await
        .unwrap();

    // Preview turn 2 and pass its exact context/watermark preconditions.
    let pv2 = h
        .svc
        .preview_conversation_turn(preview_input(&profile, &h.session_id, "p2-prompt"))
        .await
        .unwrap();
    assert_eq!(
        pv2.context.included_run_ids,
        vec![out1.run.id.as_str().to_owned()]
    );
    assert!(!pv2.requires_consent && !pv2.destination_changed);
    let mut t2_in = turn_input(&profile, &h.session_id, "turn-2", "p2-prompt");
    t2_in.expected_context_hash = Some(pv2.context.context_hash.clone());
    t2_in.expected_history_watermark = Some(pv2.context.history_watermark.clone());
    let out2 = h.svc.start_conversation_turn(t2_in).await.unwrap();
    let done2 = wait_terminal(&h.svc, &out2.run.id).await;
    assert_eq!(done2.state, RunState::Succeeded);
    assert_eq!(
        out2.context.meta.included_run_ids,
        vec![out1.run.id.as_str().to_owned()]
    );
    assert_eq!(out2.context.meta.included_message_ids.len(), 2);
    assert_eq!(out2.context.meta.included_message_ids[1], page1.message_id);
    assert_eq!(out2.context.meta.session_total_runs, 1);
    assert_eq!(out2.context.meta.omitted_total, 0);

    let req2 = h.provider.requests.lock().unwrap().get(1).cloned().unwrap();
    assert_eq!(req2.model, "m-one");
    assert_eq!(
        req2.messages,
        vec![
            msg(Role::User, "p1-prompt"),
            msg(Role::Assistant, reply1.clone()),
            msg(Role::User, "p2-prompt"),
        ]
    );
    assert_eq!(h.provider.request_count(), 2);

    // Turn 3 partial cancelled.
    h.provider.push(ChatPlan::Gated {
        first: "partial-三".to_owned(),
        second: "never".to_owned(),
    });
    let out3 = h
        .svc
        .start_conversation_turn(turn_input(&profile, &h.session_id, "turn-3", "p3"))
        .await
        .unwrap();
    timeout(Duration::from_secs(5), async {
        loop {
            if read_output(&h.svc, &out3.run.id).await == "partial-三" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    h.svc.cancel_run(out3.run.id.clone()).await.unwrap();
    let done3 = wait_terminal(&h.svc, &out3.run.id).await;
    assert_eq!(done3.state, RunState::Cancelled);
    assert_eq!(read_output(&h.svc, &out3.run.id).await, "partial-三");

    // Edit profile model -> exact turn-1 retry returns original run & original admitted context.
    h.profiles
        .update_profile(
            &profile.id,
            ProfileUpdatePatch {
                model: Some("m-edited".to_owned()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let calls_before_replay = h.provider.request_count();
    let replay1 = h.svc.start_conversation_turn(t1_in.clone()).await.unwrap();
    assert!(!replay1.created);
    assert_eq!(replay1.run.id, out1.run.id);
    assert_eq!(
        replay1.context.meta, meta1_original,
        "original admitted context metadata returned verbatim"
    );
    assert_eq!(
        h.provider.request_count(),
        calls_before_replay,
        "replay never re-dispatches"
    );

    // Delete profile -> exact replay still succeeds before profile/vault lookup.
    h.profiles.delete_profile(&profile.id).await.unwrap();
    let replay2 = h.svc.start_conversation_turn(t1_in.clone()).await.unwrap();
    assert!(!replay2.created && replay2.run.id == out1.run.id);
    assert_eq!(replay2.context.meta, meta1_original);

    // Same key conflicting prompt -> IdempotencyConflict even after profile deletion.
    let mut conflict = t1_in.clone();
    conflict.prompt = "changed prompt".to_owned();
    assert_eq!(
        h.svc.start_conversation_turn(conflict).await.unwrap_err(),
        ServiceError::IdempotencyConflict
    );
    assert_eq!(h.provider.request_count(), calls_before_replay);
    assert_eq!(terminal_events(&h.svc, &out1.run.id).await, 1);
    h.svc.shutdown_runs_checked().await.unwrap();
    h.store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_partial_max_token_cancelled_and_legacy_mock_labeled_and_excluded() {
    let h = harness("mixed").await;
    let p = import_profile(
        &h.profiles,
        &h.store,
        "p-mix",
        "m-mix",
        "http://127.0.0.1:19420",
    )
    .await;

    h.provider.push(ChatPlan::Reply {
        text: "完整答复-雪".to_owned(),
        finish: FinishReason::Stop,
        usage: Some(TokenUsage {
            input_tokens: 5,
            output_tokens: 6,
        }),
    });
    let t1 = h
        .svc
        .start_conversation_turn(turn_input(&p, &h.session_id, "k-complete", "问一"))
        .await
        .unwrap();
    wait_terminal(&h.svc, &t1.run.id).await;

    h.provider.push(ChatPlan::Reply {
        text: "达到token上限的部分".to_owned(),
        finish: FinishReason::MaxTokens,
        usage: Some(TokenUsage {
            input_tokens: 7,
            output_tokens: 9,
        }),
    });
    let t2 = h
        .svc
        .start_conversation_turn(turn_input(&p, &h.session_id, "k-max", "问二"))
        .await
        .unwrap();
    let done2 = wait_terminal(&h.svc, &t2.run.id).await;
    assert_eq!(done2.finish_reason.as_deref(), Some("max_tokens"));
    assert_eq!(
        (done2.input_tokens, done2.output_tokens),
        (Some(7), Some(9))
    );
    assert_eq!(read_output(&h.svc, &t2.run.id).await, "达到token上限的部分");
    let page2 = h
        .svc
        .get_stream_output_page(t2.run.id.clone(), None, None)
        .await
        .unwrap();
    assert_eq!(page2.message_status, StreamMessageStatus::Partial);

    h.provider.push(ChatPlan::Gated {
        first: "半截输出-可保留".to_owned(),
        second: "late".to_owned(),
    });
    let t3 = h
        .svc
        .start_conversation_turn(turn_input(&p, &h.session_id, "k-cancel", "问三"))
        .await
        .unwrap();
    timeout(Duration::from_secs(5), async {
        loop {
            if read_output(&h.svc, &t3.run.id).await == "半截输出-可保留" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    h.svc.cancel_run(t3.run.id.clone()).await.unwrap();
    assert_eq!(
        wait_terminal(&h.svc, &t3.run.id).await.state,
        RunState::Cancelled
    );
    assert_eq!(read_output(&h.svc, &t3.run.id).await, "半截输出-可保留");

    let (legacy, _) = h
        .svc
        .start_run(auqaflow_application::StartRunInput {
            session_id: h.session_id.clone(),
            request_key: "legacy-mock-run".to_owned(),
            prompt: "legacy prompt".to_owned(),
            steps: Some(1),
            step_delay_ms: Some(1),
        })
        .await
        .unwrap();
    assert_eq!(
        wait_terminal(&h.svc, &legacy.id).await.state,
        RunState::Succeeded
    );

    // History inspection shows statuses/usage and original contexts via bounded page.
    let hist = h
        .svc
        .get_chat_history(h.session_id.clone(), None, None)
        .await
        .unwrap();
    assert_eq!(hist.items.len(), 4);
    assert_eq!(
        hist.items[1].message_status,
        Some(StreamMessageStatus::Partial)
    );
    assert!(hist.items[1].context.is_some());
    assert_eq!(
        hist.items[3].message_status, None,
        "legacy run has no stream row"
    );
    assert!(hist.items[3].context.is_none());

    h.provider.push(ChatPlan::Reply {
        text: "四答".to_owned(),
        finish: FinishReason::Stop,
        usage: None,
    });
    let t4 = h
        .svc
        .start_conversation_turn(turn_input(&p, &h.session_id, "k-next", "新问四"))
        .await
        .unwrap();
    wait_terminal(&h.svc, &t4.run.id).await;
    let req = h.provider.last_request();
    assert_eq!(
        req.messages,
        vec![
            msg(Role::User, "问一"),
            msg(Role::Assistant, "完整答复-雪"),
            msg(Role::User, "新问四"),
        ],
        "incomplete and legacy mock pairs excluded; complete pair included"
    );
    let meta = &t4.context.meta;
    assert_eq!(meta.included_run_ids, vec![t1.run.id.as_str().to_owned()]);
    assert_eq!(
        meta.included_run_ids.len() as u64 + meta.omitted_total,
        meta.session_total_runs
    );
    let counts = reason_map(&meta.omitted_by_reason);
    assert_eq!(counts.get("max_tokens").copied(), Some(1));
    assert_eq!(counts.get("cancelled").copied(), Some(1));
    assert_eq!(counts.get("legacy_mock").copied(), Some(1));
    assert_eq!(
        counts.values().map(|v| u64::from(*v)).sum::<u64>(),
        meta.omitted_total
    );

    // Legacy 1.3 stream_start runs with complete Stop also count as profile-backed completed turns.
    let out_13 = h
        .svc
        .start_profile_stream(StartProfileStreamInput {
            session_id: h.session_id.clone(),
            request_key: "aq006-style-turn".to_owned(),
            prompt: "1.3 prompt".to_owned(),
            profile_id: p.id.clone(),
            expected_base_url: p.base_url.clone(),
            expected_profile_revision: p.revision.clone(),
            expected_store_identity: STORE_ID.to_owned(),
            max_output_tokens: None,
        })
        .await
        .unwrap()
        .0;
    wait_terminal(&h.svc, &out_13.id).await;
    assert_eq!(
        h.svc
            .get_chat_history(h.session_id.clone(), Some(0), Some(10))
            .await
            .unwrap()
            .items
            .len(),
        6
    );

    h.svc.shutdown_runs_checked().await.unwrap();
    h.store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn destination_change_requires_bound_consent_and_stale_approvals_fail_closed() {
    let h = harness("consent").await;
    let pa = import_profile(
        &h.profiles,
        &h.store,
        "p-a",
        "model-a",
        "http://127.0.0.1:19421",
    )
    .await;
    let pb = import_profile(
        &h.profiles,
        &h.store,
        "p-b",
        "model-b",
        "http://127.0.0.1:19422",
    )
    .await;

    h.provider.push(ChatPlan::Reply {
        text: "A的完整答复".to_owned(),
        finish: FinishReason::Stop,
        usage: Some(TokenUsage {
            input_tokens: 2,
            output_tokens: 3,
        }),
    });
    let t1 = h
        .svc
        .start_conversation_turn(turn_input(&pa, &h.session_id, "a-turn-1", "A的第一问"))
        .await
        .unwrap();
    wait_terminal(&h.svc, &t1.run.id).await;

    let pv_b = h
        .svc
        .preview_conversation_turn(preview_input(&pb, &h.session_id, "B的问题"))
        .await
        .unwrap();
    assert!(pv_b.destination_changed && pv_b.requires_consent);
    assert_eq!(pv_b.model, "model-b");
    assert_eq!(pv_b.prior_destinations.len(), 1);
    assert_eq!(pv_b.prior_destinations[0].model, "model-a");

    // 1. No consent -> HistoryConsentRequired with exact target/watermark data, zero dispatch, zero run row.
    let mut b_no = turn_input(&pb, &h.session_id, "b-no-consent", "B的问题");
    let err = h
        .svc
        .start_conversation_turn(b_no.clone())
        .await
        .unwrap_err();
    match err {
        ServiceError::HistoryConsentRequired { details } => {
            assert_eq!(details.context_hash, pv_b.context.context_hash);
            assert_eq!(details.target_model, "model-b");
            assert_eq!(details.target_base_url, pb.base_url);
        }
        other => panic!("expected HistoryConsentRequired, got {other:?}"),
    }
    assert_eq!(h.provider.request_count(), 1);
    assert!(
        h.store
            .get_run_by_key(h.session_id.clone(), "b-no-consent")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(h.svc.active_run_count(), 0);

    // 2. Invalid consent variants all rejected before vault/dispatch.
    let base_consent = consent_from_preview(&pv_b, &h.session_id);
    for (i, bad) in [
        HistoryConsentInput {
            confirm_share: false,
            ..base_consent.clone()
        },
        HistoryConsentInput {
            context_hash: "0".repeat(64),
            ..base_consent.clone()
        },
        HistoryConsentInput {
            target_model: "wrong-model".to_owned(),
            ..base_consent.clone()
        },
        HistoryConsentInput {
            target_profile_revision: "old-rev".to_owned(),
            ..base_consent.clone()
        },
        HistoryConsentInput {
            target_profile_id: "other-profile".to_owned(),
            ..base_consent.clone()
        },
        HistoryConsentInput {
            history_watermark: "1".repeat(64),
            ..base_consent.clone()
        },
        HistoryConsentInput {
            session_id: "ses_other_session".to_owned(),
            ..base_consent.clone()
        },
        HistoryConsentInput {
            store_identity: "other-store".to_owned(),
            ..base_consent.clone()
        },
    ]
    .into_iter()
    .enumerate()
    {
        let mut input = b_no.clone();
        input.request_key = format!("b-bad-consent-{i}");
        input.history_consent = Some(bad);
        assert!(matches!(
            h.svc.start_conversation_turn(input).await.unwrap_err(),
            ServiceError::HistoryConsentRequired { .. } | ServiceError::Conflict(_)
        ));
        assert_eq!(h.provider.request_count(), 1);
    }

    // 3. Stale context/hash/watermark/profile/store preconditions fail closed with no request and no row.
    let mut stale_hash = b_no.clone();
    stale_hash.request_key = "b-stale-hash".to_owned();
    stale_hash.expected_context_hash = Some("f".repeat(64));
    assert!(matches!(
        h.svc
            .start_conversation_turn(stale_hash.clone())
            .await
            .unwrap_err(),
        ServiceError::Conflict(_)
    ));
    assert!(
        h.store
            .get_run_by_key(h.session_id.clone(), "b-stale-hash")
            .await
            .unwrap()
            .is_none()
    );

    let mut stale_wm = b_no.clone();
    stale_wm.request_key = "b-stale-wm".to_owned();
    stale_wm.expected_history_watermark = Some("f".repeat(64));
    assert!(matches!(
        h.svc.start_conversation_turn(stale_wm).await.unwrap_err(),
        ServiceError::Conflict(_)
    ));

    let mut stale_rev = b_no.clone();
    stale_rev.request_key = "b-stale-rev".to_owned();
    stale_rev.expected_profile_revision = "stale-rev".to_owned();
    assert!(matches!(
        h.svc.start_conversation_turn(stale_rev).await.unwrap_err(),
        ServiceError::Conflict(_)
    ));

    let mut bad_store = b_no.clone();
    bad_store.request_key = "b-bad-store".to_owned();
    bad_store.expected_store_identity = "wrong-store".to_owned();
    assert_eq!(
        h.svc.start_conversation_turn(bad_store).await.unwrap_err(),
        ServiceError::StoreIdentityMismatch
    );
    assert_eq!(h.provider.request_count(), 1);

    // 4. Preview again, then change eligible history (another complete A turn) -> old consent becomes stale.
    let old_preview = h
        .svc
        .preview_conversation_turn(preview_input(&pb, &h.session_id, "B的问题"))
        .await
        .unwrap();
    let old_consent = consent_from_preview(&old_preview, &h.session_id);
    h.provider.push(ChatPlan::Reply {
        text: "A的第二轮完整答复".to_owned(),
        finish: FinishReason::Stop,
        usage: None,
    });
    let t2a = h
        .svc
        .start_conversation_turn(turn_input(&pa, &h.session_id, "a-turn-2", "A的第二问"))
        .await
        .unwrap();
    wait_terminal(&h.svc, &t2a.run.id).await;

    b_no.history_consent = Some(old_consent);
    assert!(matches!(
        h.svc
            .start_conversation_turn(b_no.clone())
            .await
            .unwrap_err(),
        ServiceError::HistoryConsentRequired { .. } | ServiceError::Conflict(_)
    ));
    assert_eq!(
        h.provider.request_count(),
        2,
        "stale consent dispatched nothing"
    );

    // 5. Fresh preview + bound consent allows exact consented pairs on B.
    let fresh_pv = h
        .svc
        .preview_conversation_turn(preview_input(&pb, &h.session_id, "B的问题"))
        .await
        .unwrap();
    assert_eq!(fresh_pv.context.included_run_ids.len(), 2);
    let mut b_ok = turn_input(&pb, &h.session_id, "b-consented-turn", "B的问题");
    b_ok.expected_context_hash = Some(fresh_pv.context.context_hash.clone());
    b_ok.expected_history_watermark = Some(fresh_pv.context.history_watermark.clone());
    b_ok.history_consent = Some(consent_from_preview(&fresh_pv, &h.session_id));
    h.provider.push(ChatPlan::Reply {
        text: "B的答复".to_owned(),
        finish: FinishReason::Stop,
        usage: None,
    });
    let out_b = h.svc.start_conversation_turn(b_ok).await.unwrap();
    wait_terminal(&h.svc, &out_b.run.id).await;
    assert_eq!(h.provider.request_count(), 3);
    let req_b = h.provider.last_request();
    assert_eq!(req_b.model, "model-b");
    assert_eq!(
        req_b.messages,
        vec![
            msg(Role::User, "A的第一问"),
            msg(Role::Assistant, "A的完整答复"),
            msg(Role::User, "A的第二问"),
            msg(Role::Assistant, "A的第二轮完整答复"),
            msg(Role::User, "B的问题"),
        ]
    );

    h.svc.shutdown_runs_checked().await.unwrap();
    h.store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn context_budget_keeps_chronological_suffix_and_rejects_prompt_over_budget() {
    let h = harness("budget").await;
    let p = import_profile(
        &h.profiles,
        &h.store,
        "p-bud",
        "m-bud",
        "http://127.0.0.1:19423",
    )
    .await;

    h.provider.push(ChatPlan::Reply {
        text: "r1".to_owned(),
        finish: FinishReason::Stop,
        usage: None,
    });
    let t1 = h
        .svc
        .start_conversation_turn(turn_input(&p, &h.session_id, "b1", "s1"))
        .await
        .unwrap();
    wait_terminal(&h.svc, &t1.run.id).await;

    h.provider.push(ChatPlan::Reply {
        text: "H".repeat(6000),
        finish: FinishReason::Stop,
        usage: None,
    });
    let t2 = h
        .svc
        .start_conversation_turn(turn_input(&p, &h.session_id, "b2", "s2-huge"))
        .await
        .unwrap();
    wait_terminal(&h.svc, &t2.run.id).await;

    h.provider.push(ChatPlan::Reply {
        text: "r3".to_owned(),
        finish: FinishReason::Stop,
        usage: None,
    });
    let t3 = h
        .svc
        .start_conversation_turn(turn_input(&p, &h.session_id, "b3", "s3"))
        .await
        .unwrap();
    wait_terminal(&h.svc, &t3.run.id).await;

    // Oversized middle pair breaks the suffix: t3 (newest) is kept, older t1 is excluded too.
    let mut t4_in = turn_input(&p, &h.session_id, "b4", "p4");
    t4_in.max_context_bytes = Some(2048);
    h.provider.push(ChatPlan::Reply {
        text: "r4".to_owned(),
        finish: FinishReason::Stop,
        usage: None,
    });
    let t4 = h.svc.start_conversation_turn(t4_in).await.unwrap();
    wait_terminal(&h.svc, &t4.run.id).await;
    assert_eq!(
        t4.context.meta.included_run_ids,
        vec![t3.run.id.as_str().to_owned()]
    );
    assert_eq!(
        h.provider.last_request().messages,
        vec![
            msg(Role::User, "s3"),
            msg(Role::Assistant, "r3"),
            msg(Role::User, "p4"),
        ]
    );
    let counts4 = reason_map(&t4.context.meta.omitted_by_reason);
    assert_eq!(counts4.get("budget_bytes").copied(), Some(2));
    assert!(t4.context.meta.total_input_bytes <= 2048);

    // Turn-count budget = 1 keeps only newest complete pair (turn 4) and labels budget_turns.
    let mut t5_in = turn_input(&p, &h.session_id, "b5", "p5");
    t5_in.max_context_turns = Some(1);
    t5_in.max_context_bytes = Some(65536);
    t5_in.max_estimated_tokens = Some(16384);
    h.provider.push(ChatPlan::Reply {
        text: "r5".to_owned(),
        finish: FinishReason::Stop,
        usage: None,
    });
    let t5 = h.svc.start_conversation_turn(t5_in).await.unwrap();
    wait_terminal(&h.svc, &t5.run.id).await;
    assert_eq!(
        t5.context.meta.included_run_ids,
        vec![t4.run.id.as_str().to_owned()]
    );
    assert!(
        reason_map(&t5.context.meta.omitted_by_reason)
            .get("budget_turns")
            .copied()
            .unwrap_or(0)
            >= 1
    );

    let calls = h.provider.request_count();
    let mut over_prompt = turn_input(&p, &h.session_id, "over-prompt", &"x".repeat(1500));
    over_prompt.max_context_bytes = Some(1024);
    assert!(matches!(
        h.svc
            .start_conversation_turn(over_prompt)
            .await
            .unwrap_err(),
        ServiceError::InvalidInput(_)
    ));
    assert_eq!(h.provider.request_count(), calls);
    assert!(
        h.store
            .get_run_by_key(h.session_id.clone(), "over-prompt")
            .await
            .unwrap()
            .is_none()
    );

    for bad_bytes in [Some(10u64), Some(600_000u64)] {
        let mut bad = turn_input(&p, &h.session_id, "bad-budget", "prompt");
        bad.max_context_bytes = bad_bytes;
        assert!(matches!(
            h.svc.start_conversation_turn(bad).await.unwrap_err(),
            ServiceError::InvalidInput(_)
        ));
    }
    let mut bad_turns = turn_input(&p, &h.session_id, "bad-turns", "prompt");
    bad_turns.max_context_turns = Some(129);
    assert!(matches!(
        h.svc.start_conversation_turn(bad_turns).await.unwrap_err(),
        ServiceError::InvalidInput(_)
    ));
    assert_eq!(h.provider.request_count(), calls);

    h.svc.shutdown_runs_checked().await.unwrap();
    h.store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_identical_distinct_sessions_and_legacy_one_turn_interaction() {
    let h = harness("races").await;
    let p = import_profile(
        &h.profiles,
        &h.store,
        "p-race",
        "m-race",
        "http://127.0.0.1:19424",
    )
    .await;

    // 1. Eight identical starts -> one created run, one dispatch, identical context metadata.
    h.provider.push(ChatPlan::Reply {
        text: "race-ans".to_owned(),
        finish: FinishReason::Stop,
        usage: None,
    });
    let base_input = turn_input(&p, &h.session_id, "ident-race", "same prompt");
    let mut js = JoinSet::new();
    for _ in 0..8 {
        let svc = Arc::clone(&h.svc);
        let inp = base_input.clone();
        js.spawn(async move { svc.start_conversation_turn(inp).await });
    }
    let mut results = Vec::new();
    while let Some(r) = js.join_next().await {
        results.push(r.unwrap().unwrap());
    }
    assert_eq!(results.iter().filter(|r| r.created).count(), 1);
    assert!(results.iter().all(|r| r.run.id == results[0].run.id));
    assert!(results.iter().all(|r| r.context == results[0].context));
    assert_eq!(
        h.provider.request_count(),
        1,
        "concurrent identical starts dispatch once"
    );
    assert_eq!(
        wait_terminal(&h.svc, &results[0].run.id).await.state,
        RunState::Succeeded
    );

    // 2. Two distinct starts in same session with active gated predecessor -> one admitted, one Conflict.
    let gw_race_base = h.provider.gated_waiting.load(Ordering::SeqCst);
    h.provider.push(ChatPlan::Gated {
        first: "hold".to_owned(),
        second: "-end".to_owned(),
    });
    let mut js2 = JoinSet::new();
    for (k, label) in [("dist-a", "pa"), ("dist-b", "pb")] {
        let svc = Arc::clone(&h.svc);
        let inp = turn_input(&p, &h.session_id, k, label);
        js2.spawn(async move {
            (
                inp.request_key.clone(),
                svc.start_conversation_turn(inp).await,
            )
        });
    }
    let mut race_out = Vec::new();
    while let Some(r) = js2.join_next().await {
        race_out.push(r.unwrap());
    }
    assert_eq!(race_out.iter().filter(|(_, r)| r.is_ok()).count(), 1);
    assert_eq!(
        race_out
            .iter()
            .filter(|(_, r)| matches!(r, Err(ServiceError::Conflict(_))))
            .count(),
        1
    );
    assert_eq!(
        h.provider.request_count(),
        2,
        "one new model request for two distinct racing turns"
    );
    let failed_key = race_out.iter().find(|(_, r)| r.is_err()).unwrap().0.clone();
    assert!(
        h.store
            .get_run_by_key(h.session_id.clone(), &failed_key)
            .await
            .unwrap()
            .is_none(),
        "rejected racing turn leaves no orphan row"
    );

    // Release gated stream so it completes cleanly.
    release_gated_when(&h.provider, gw_race_base + 1).await;
    timeout(Duration::from_secs(5), async {
        while h.svc.active_run_count() != 0 {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();

    // 3. Independent sessions execute concurrently (both streams active before release).
    let s2 = h
        .svc
        .create_session(h.ws_id.clone(), Some("s2".to_owned()))
        .await
        .unwrap();
    let s3 = h
        .svc
        .create_session(h.ws_id.clone(), Some("s3".to_owned()))
        .await
        .unwrap();
    h.provider.push(ChatPlan::Gated {
        first: "s2-start".to_owned(),
        second: "s2-end".to_owned(),
    });
    h.provider.push(ChatPlan::Gated {
        first: "s3-start".to_owned(),
        second: "s3-end".to_owned(),
    });
    let gw_parallel_base = h.provider.gated_waiting.load(Ordering::SeqCst);
    let calls_before_parallel = h.provider.request_count();
    let svc_a = Arc::clone(&h.svc);
    let inp_a = turn_input(&p, &s2.id, "parallel-s2", "s2 prompt");
    let svc_b = Arc::clone(&h.svc);
    let inp_b = turn_input(&p, &s3.id, "parallel-s3", "s3 prompt");
    let (ra, rb) = tokio::join!(
        tokio::spawn(async move { svc_a.start_conversation_turn(inp_a).await }),
        tokio::spawn(async move { svc_b.start_conversation_turn(inp_b).await })
    );
    let ra = ra.unwrap().unwrap();
    let rb = rb.unwrap().unwrap();
    assert!(ra.created && rb.created);
    timeout(Duration::from_secs(5), async {
        while h.provider.request_count() < calls_before_parallel + 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("both independent sessions started provider streams concurrently");
    release_gated_when(&h.provider, gw_parallel_base + 2).await;
    assert_eq!(
        wait_terminal(&h.svc, &ra.run.id).await.state,
        RunState::Succeeded
    );
    assert_eq!(
        wait_terminal(&h.svc, &rb.run.id).await.state,
        RunState::Succeeded
    );

    // 4. Concurrent legacy one-turn run blocks new chat admission until legacy finishes; then legacy excluded.
    let (legacy_run, _) = h
        .svc
        .start_run(auqaflow_application::StartRunInput {
            session_id: s2.id.clone(),
            request_key: "legacy-active".to_owned(),
            prompt: "legacy active prompt".to_owned(),
            steps: Some(20),
            step_delay_ms: Some(50),
        })
        .await
        .unwrap();
    let chat_during_legacy = h
        .svc
        .start_conversation_turn(turn_input(
            &p,
            &s2.id,
            "during-legacy",
            "chat during legacy",
        ))
        .await;
    assert!(matches!(chat_during_legacy, Err(ServiceError::Conflict(_))));
    h.svc.cancel_run(legacy_run.id.clone()).await.unwrap();
    assert_eq!(
        wait_terminal(&h.svc, &legacy_run.id).await.state,
        RunState::Cancelled
    );

    h.provider.push(ChatPlan::Reply {
        text: "after-legacy".to_owned(),
        finish: FinishReason::Stop,
        usage: None,
    });
    let after_legacy = h
        .svc
        .start_conversation_turn(turn_input(&p, &s2.id, "after-legacy", "chat after legacy"))
        .await
        .unwrap();
    wait_terminal(&h.svc, &after_legacy.run.id).await;
    assert!(
        reason_map(&after_legacy.context.meta.omitted_by_reason)
            .get("legacy_mock")
            .copied()
            .unwrap_or(0)
            >= 1
    );

    h.svc.shutdown_runs_checked().await.unwrap();
    h.store.shutdown().await.unwrap();
}

struct FaultChatStore {
    inner: Arc<SqliteStore>,
    gate_after_commit: AtomicBool,
    gate_once: AtomicBool,
    committed_entered: Arc<Notify>,
    release_rx: watch::Receiver<bool>,
    busy_after_commit_once: AtomicBool,
    fail_pair_texts_once: AtomicBool,
    fail_context_once: AtomicBool,
    fail_context_always: AtomicBool,
    busy_commit_then_fail_lookup_once: AtomicBool,
    fail_next_lookup: Arc<AtomicBool>,
}

macro_rules! delegate_store {
    ($($name:ident ( $($arg:ident : $ty:ty),* ) -> $ret:ty),+ $(,)?) => {
        $(
            fn $name(&self, $($arg: $ty),*) -> impl std::future::Future<Output = Result<$ret, auqaflow_core::StorageError>> + Send {
                self.inner.$name($($arg),*)
            }
        )+
    };
}

impl RunStore for FaultChatStore {
    delegate_store!(
        open_workspace(p: PathBuf, d: String, n: i64) -> auqaflow_core::Workspace,
        create_session(s: SessionId, w: auqaflow_core::WorkspaceId, t: String, n: i64) -> auqaflow_core::Session,
        list_sessions(w: Option<auqaflow_core::WorkspaceId>, l: u32) -> Vec<auqaflow_core::Session>,
        get_session_detail(s: SessionId, a: u32, b: u32, c: u32, d: u32) -> (auqaflow_core::Session, Vec<Run>, Vec<auqaflow_core::StoredMessage>),
        start_run_record(p: auqaflow_core::CreateRunParams) -> auqaflow_core::StartRunRecord,
        start_stream_run_record(p: auqaflow_core::CreateStreamRunParams) -> auqaflow_core::StartRunRecord,
        append_stream_batch(r: RunId, o: u64, t: String, n: i64) -> auqaflow_core::StreamBatchCommit,
        finalize_stream_run(r: auqaflow_core::StreamFinalizeRequest) -> Run,
        get_stream_output_page(r: RunId, a: u64, m: usize) -> auqaflow_core::StreamOutputPage,
        begin_run(r: RunId, n: i64) -> Option<Run>,
        record_progress(r: RunId, d: String, n: i64) -> Option<Run>,
        complete_run(r: RunId, t: String, n: i64) -> Option<Run>,
        fail_run(r: RunId, s: String, n: i64) -> Option<Run>,
        cancel_run(r: RunId, s: String, n: i64) -> Run,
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
        read_history_candidates(s: SessionId, l: u32) -> auqaflow_core::HistoryCandidatesSnapshot,
        list_chat_history(s: SessionId, o: u32, l: u32) -> auqaflow_core::ChatHistoryPage,
    );

    fn get_run_by_key(
        &self,
        session_id: SessionId,
        key: &str,
    ) -> impl std::future::Future<Output = Result<Option<Run>, auqaflow_core::StorageError>> + Send
    {
        let inner = Arc::clone(&self.inner);
        let fail = self.fail_next_lookup.swap(false, Ordering::SeqCst);
        let key = key.to_owned();
        async move {
            if fail {
                return Err(auqaflow_core::StorageError::Backend(
                    "injected lookup failure after commit".to_owned(),
                ));
            }
            inner.get_run_by_key(session_id, &key).await
        }
    }

    fn get_turn_context(
        &self,
        run_id: RunId,
    ) -> impl std::future::Future<
        Output = Result<Option<auqaflow_core::TurnContextRecord>, auqaflow_core::StorageError>,
    > + Send {
        let inner = Arc::clone(&self.inner);
        let always = self.fail_context_always.load(Ordering::SeqCst);
        let once = self.fail_context_once.swap(false, Ordering::SeqCst);
        async move {
            if always {
                return Err(auqaflow_core::StorageError::Backend(
                    "injected permanent context read failure".to_owned(),
                ));
            }
            if once {
                return Err(auqaflow_core::StorageError::Busy);
            }
            inner.get_turn_context(run_id).await
        }
    }

    fn read_history_pair_texts(
        &self,
        session_id: SessionId,
        expected: Vec<(String, u64, u64)>,
    ) -> impl std::future::Future<
        Output = Result<Vec<auqaflow_core::HistoryPairText>, auqaflow_core::StorageError>,
    > + Send {
        let inner = Arc::clone(&self.inner);
        let fail = self.fail_pair_texts_once.swap(false, Ordering::SeqCst);
        async move {
            if fail {
                return Err(auqaflow_core::StorageError::HistoryChanged);
            }
            inner.read_history_pair_texts(session_id, expected).await
        }
    }

    fn start_turn_run_record(
        &self,
        params: auqaflow_core::CreateTurnRunParams,
    ) -> impl std::future::Future<
        Output = Result<auqaflow_core::TurnRunRecord, auqaflow_core::StorageError>,
    > + Send {
        let inner = Arc::clone(&self.inner);
        let gate = self.gate_after_commit.load(Ordering::SeqCst)
            && !self.gate_once.swap(true, Ordering::SeqCst);
        let entered = Arc::clone(&self.committed_entered);
        let mut release = self.release_rx.clone();
        let inject_busy = self.busy_after_commit_once.swap(false, Ordering::SeqCst);
        let inject_combo = self
            .busy_commit_then_fail_lookup_once
            .swap(false, Ordering::SeqCst);
        let fail_next_lookup = Arc::clone(&self.fail_next_lookup);
        async move {
            let record = inner.start_turn_run_record(params).await?;
            if gate {
                entered.notify_one();
                while !*release.borrow_and_update() {
                    if release.changed().await.is_err() {
                        break;
                    }
                }
            }
            if inject_busy || inject_combo {
                if inject_combo {
                    fail_next_lookup.store(true, Ordering::SeqCst);
                }
                return Err(auqaflow_core::StorageError::Busy);
            }
            Ok(record)
        }
    }
}

struct FaultHarness {
    raw_store: Arc<SqliteStore>,
    fault: Arc<FaultChatStore>,
    svc: Arc<RunService<FaultChatStore>>,
    provider: Arc<ChatProvider>,
    session_id: SessionId,
    release_tx: watch::Sender<bool>,
    _tmp: TempDir,
}

async fn fault_harness(label: &str) -> FaultHarness {
    let f = base_fixture(label).await;
    let (release_tx, release_rx) = watch::channel(false);
    let wrapped = Arc::new(FaultChatStore {
        inner: Arc::clone(&f.store),
        gate_after_commit: AtomicBool::new(false),
        gate_once: AtomicBool::new(false),
        committed_entered: Arc::new(Notify::new()),
        release_rx,
        busy_after_commit_once: AtomicBool::new(false),
        fail_pair_texts_once: AtomicBool::new(false),
        fail_context_once: AtomicBool::new(false),
        fail_context_always: AtomicBool::new(false),
        busy_commit_then_fail_lookup_once: AtomicBool::new(false),
        fail_next_lookup: Arc::new(AtomicBool::new(false)),
    });
    let profiles = Arc::new(ProfileService::new(
        Arc::clone(&wrapped),
        Arc::new(InMemoryCredentialVault::new()),
        STORE_ID.to_owned(),
    ));
    import_profile(
        &profiles,
        &wrapped,
        "p-fault",
        "m-fault",
        "http://127.0.0.1:19425",
    )
    .await;
    let mut registry = ProviderRegistry::new();
    registry
        .register(Arc::new(ChatFactory {
            provider: Arc::clone(&f.provider),
        }))
        .unwrap();
    let svc = Arc::new(
        RunService::new(
            Arc::clone(&wrapped),
            Arc::new(auqaflow_providers::MockProvider::new()),
            f.store.commit_watch(),
        )
        .with_profile_streaming(profiles, Arc::new(registry)),
    );
    FaultHarness {
        raw_store: f.store,
        fault: wrapped,
        svc,
        provider: f.provider,
        session_id: f.session_id,
        release_tx,
        _tmp: f.tmp,
    }
}

async fn store_terminal_count<S: RunStore + 'static>(store: &Arc<S>, run_id: &RunId) -> usize {
    let mut cursor = 0u64;
    let mut n = 0usize;
    loop {
        let page = store
            .list_events_page(run_id.clone(), cursor, 100, 256 * 1024)
            .await
            .unwrap();
        n += page.events.iter().filter(|e| e.state.is_terminal()).count();
        cursor = page.next_cursor;
        if !page.has_more {
            break;
        }
    }
    n
}

async fn wait_store_terminal<S: RunStore + 'static>(store: &Arc<S>, run_id: &RunId) -> Run {
    timeout(Duration::from_secs(10), async {
        loop {
            let (run, _) = store
                .get_run_with_messages(run_id.clone(), 0, 1)
                .await
                .unwrap();
            if run.state.is_terminal() {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("store run reaches terminal")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn context_and_admission_faults_and_dropped_caller_release_reservation_cleanly() {
    let h = fault_harness("fault-matrix").await;
    let p = h.raw_store.get_profile("p-fault").await.unwrap().unwrap();

    // (a) Dropped initiating caller while admission response is gated after commit.
    h.fault.gate_after_commit.store(true, Ordering::SeqCst);
    let input_a = turn_input(&p, &h.session_id, "drop-key", "dropped caller prompt");
    let caller = tokio::spawn({
        let svc = Arc::clone(&h.svc);
        let input_a = input_a.clone();
        async move { svc.start_conversation_turn(input_a).await }
    });
    timeout(Duration::from_secs(5), h.fault.committed_entered.notified())
        .await
        .expect("admission committed in store and response gated");
    caller.abort();
    let _ = caller.await;
    h.release_tx.send(true).unwrap();

    let run_a = timeout(Duration::from_secs(5), async {
        loop {
            if let Some(r) = h
                .raw_store
                .get_run_by_key(h.session_id.clone(), "drop-key")
                .await
                .unwrap()
            {
                break r;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();
    let done_a = wait_store_terminal(&h.raw_store, &run_a.id).await;
    assert_eq!(
        done_a.state,
        RunState::Succeeded,
        "admitted run survives dropped initiating caller"
    );
    assert!(
        h.raw_store
            .get_turn_context(run_a.id.clone())
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(store_terminal_count(&h.raw_store, &run_a.id).await, 1);
    assert_eq!(h.provider.request_count(), 1);

    // (b) Ambiguous Busy AFTER inner commit: reconcile via request_key and dispatch once.
    h.fault.busy_after_commit_once.store(true, Ordering::SeqCst);
    let input_b = turn_input(
        &p,
        &h.session_id,
        "busy-commit-key",
        "ambiguous commit prompt",
    );
    let out_b = h.svc.start_conversation_turn(input_b).await.unwrap();
    assert!(
        out_b.created,
        "reconciled candidate row is treated as creator"
    );
    let done_b = wait_terminal(&h.svc, &out_b.run.id).await;
    assert_eq!(done_b.state, RunState::Succeeded);
    assert_eq!(
        h.provider.request_count(),
        2,
        "ambiguous commit retry did not double-dispatch"
    );
    assert_eq!(store_terminal_count(&h.raw_store, &out_b.run.id).await, 1);
    assert!(
        h.raw_store
            .get_turn_context(out_b.run.id.clone())
            .await
            .unwrap()
            .is_some()
    );

    // (c) Context pair-text read fault before admission: fails closed with no row, no dispatch, and stripe releases.
    let calls_before_fault = h.provider.request_count();
    h.fault.fail_pair_texts_once.store(true, Ordering::SeqCst);
    let input_c = turn_input(&p, &h.session_id, "ctx-fault-key", "context fault prompt");
    let err = h
        .svc
        .start_conversation_turn(input_c.clone())
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        ServiceError::Conflict(_) | ServiceError::Unavailable
    ));
    assert_eq!(
        h.provider.request_count(),
        calls_before_fault,
        "context read fault never dispatched model request"
    );
    assert!(
        h.raw_store
            .get_run_by_key(h.session_id.clone(), "ctx-fault-key")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(h.svc.active_run_count(), 0);

    // Immediate retry with identical key/input succeeds (no stuck reservation).
    let out_c = h.svc.start_conversation_turn(input_c).await.unwrap();
    assert!(out_c.created);
    assert_eq!(
        wait_terminal(&h.svc, &out_c.run.id).await.state,
        RunState::Succeeded
    );
    assert_eq!(h.provider.request_count(), calls_before_fault + 1);

    h.svc.shutdown_runs_checked().await.unwrap();
    h.raw_store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reviewer_ambiguous_commit_and_context_read_busy_cannot_orphan_admitted_turn() {
    let h = fault_harness("combo-admission-context").await;
    let p = h.raw_store.get_profile("p-fault").await.unwrap().unwrap();

    // Reviewer combined fault: real commit -> Busy returned from start_turn_run_record,
    // plus a one-shot Busy from get_turn_context before delegating later calls.
    h.fault.busy_after_commit_once.store(true, Ordering::SeqCst);
    h.fault.fail_context_once.store(true, Ordering::SeqCst);
    let input = turn_input(&p, &h.session_id, "combo-busy-key", "combined fault prompt");
    let out = h.svc.start_conversation_turn(input.clone()).await.unwrap();
    assert!(out.created);
    let done = wait_terminal(&h.svc, &out.run.id).await;
    assert_eq!(done.state, RunState::Succeeded);
    assert_eq!(h.provider.request_count(), 1);
    assert_eq!(store_terminal_count(&h.raw_store, &out.run.id).await, 1);
    timeout(Duration::from_secs(5), async {
        while h.svc.active_run_count() != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(!h.svc.is_degraded());

    let retry = h.svc.start_conversation_turn(input).await.unwrap();
    assert!(!retry.created && retry.run.id == out.run.id);
    assert_eq!(retry.context, out.context);
    assert_eq!(h.provider.request_count(), 1);
    assert_eq!(store_terminal_count(&h.raw_store, &out.run.id).await, 1);

    // Permanent/unavailable context read fault: candidate's atomic immutable context keeps it
    // supervised; exact replay during fault fails without redispatch and succeeds after recovery.
    h.fault.busy_after_commit_once.store(true, Ordering::SeqCst);
    h.fault.fail_context_always.store(true, Ordering::SeqCst);
    let perm_in = turn_input(
        &p,
        &h.session_id,
        "perm-context-key",
        "permanent context prompt",
    );
    let perm_out = h
        .svc
        .start_conversation_turn(perm_in.clone())
        .await
        .unwrap();
    assert!(perm_out.created);
    assert_eq!(
        wait_terminal(&h.svc, &perm_out.run.id).await.state,
        RunState::Succeeded
    );
    assert_eq!(h.provider.request_count(), 2);
    assert_eq!(
        store_terminal_count(&h.raw_store, &perm_out.run.id).await,
        1
    );
    let during_fault = h.svc.start_conversation_turn(perm_in.clone()).await;
    assert_eq!(during_fault.unwrap_err(), ServiceError::Unavailable);
    assert_eq!(h.provider.request_count(), 2);
    assert_eq!(h.svc.active_run_count(), 0);
    h.fault.fail_context_always.store(false, Ordering::SeqCst);
    let perm_retry = h.svc.start_conversation_turn(perm_in).await.unwrap();
    assert!(!perm_retry.created && perm_retry.run.id == perm_out.run.id);
    assert_eq!(h.provider.request_count(), 2);
    assert_eq!(
        store_terminal_count(&h.raw_store, &perm_out.run.id).await,
        1
    );

    h.svc.shutdown_runs_checked().await.unwrap();
    h.raw_store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn consent_for_profile_b_cannot_authorize_profile_c_with_same_endpoint_and_model() {
    let h = harness("profile-bound-consent").await;
    let pa = import_profile(
        &h.profiles,
        &h.store,
        "prof-a",
        "model-a",
        "http://127.0.0.1:19501",
    )
    .await;
    let pb = import_profile(
        &h.profiles,
        &h.store,
        "prof-b",
        "model-shared",
        "http://127.0.0.1:19502",
    )
    .await;
    let pc = import_profile(
        &h.profiles,
        &h.store,
        "prof-c",
        "model-shared",
        "http://127.0.0.1:19502",
    )
    .await;

    h.provider.push(ChatPlan::Reply {
        text: "A synthetic reply".to_owned(),
        finish: FinishReason::Stop,
        usage: None,
    });
    let t1 = h
        .svc
        .start_conversation_turn(turn_input(&pa, &h.session_id, "pa-1", "A synthetic prompt"))
        .await
        .unwrap();
    wait_terminal(&h.svc, &t1.run.id).await;
    assert_eq!(h.provider.request_count(), 1);

    let pv_b = h
        .svc
        .preview_conversation_turn(preview_input(&pb, &h.session_id, "shared transfer prompt"))
        .await
        .unwrap();
    assert!(pv_b.requires_consent);
    let consent_b = consent_from_preview(&pv_b, &h.session_id);

    let mut to_c = turn_input(&pc, &h.session_id, "pc-review-pc", "shared transfer prompt");
    to_c.expected_context_hash = Some(pv_b.context.context_hash.clone());
    to_c.expected_history_watermark = Some(pv_b.context.history_watermark.clone());
    to_c.history_consent = Some(consent_b);
    assert!(matches!(
        h.svc.start_conversation_turn(to_c).await.unwrap_err(),
        ServiceError::HistoryConsentRequired { .. }
    ));
    assert_eq!(
        h.provider.request_count(),
        1,
        "profile C dispatched nothing"
    );
    assert!(
        h.store
            .get_run_by_key(h.session_id.clone(), "pc-review-pc")
            .await
            .unwrap()
            .is_none()
    );

    // Profile B revision changes after preview: old consent revision rejected even with current
    // expected_profile_revision supplied; stale expected_profile_revision conflicts too.
    let pv_b_rev = h
        .svc
        .preview_conversation_turn(preview_input(&pb, &h.session_id, "revision prompt"))
        .await
        .unwrap();
    let consent_b_rev = consent_from_preview(&pv_b_rev, &h.session_id);
    h.profiles
        .update_profile(
            &pb.id,
            ProfileUpdatePatch {
                timeout_ms: Some(12345),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let updated_b = h.store.get_profile(&pb.id).await.unwrap().unwrap();
    assert_ne!(updated_b.revision, pb.revision);
    let mut with_old_consent = turn_input(
        &updated_b,
        &h.session_id,
        "b-old-rev-consent",
        "revision prompt",
    );
    with_old_consent.history_consent = Some(consent_b_rev.clone());
    assert!(matches!(
        h.svc
            .start_conversation_turn(with_old_consent)
            .await
            .unwrap_err(),
        ServiceError::HistoryConsentRequired { .. } | ServiceError::Conflict(_)
    ));

    let mut stale_expected = turn_input(
        &pb,
        &h.session_id,
        "b-stale-expected-rev",
        "revision prompt",
    );
    stale_expected.history_consent = Some(consent_b_rev);
    assert!(matches!(
        h.svc
            .start_conversation_turn(stale_expected)
            .await
            .unwrap_err(),
        ServiceError::Conflict(_)
    ));
    assert_eq!(h.provider.request_count(), 1);

    // Session mismatch isolated: two empty sessions with same prompt have identical context_hash
    // and history_watermark, differing only in bound session_id.
    let s2 = h
        .svc
        .create_session(h.ws_id.clone(), Some("second".to_owned()))
        .await
        .unwrap();
    let s3 = h
        .svc
        .create_session(h.ws_id.clone(), Some("third".to_owned()))
        .await
        .unwrap();
    let pv_s2 = h
        .svc
        .preview_conversation_turn(preview_input(&pc, &s2.id, "empty session prompt"))
        .await
        .unwrap();
    let pv_s3 = h
        .svc
        .preview_conversation_turn(preview_input(&pc, &s3.id, "empty session prompt"))
        .await
        .unwrap();
    assert_eq!(pv_s2.context.context_hash, pv_s3.context.context_hash);
    assert_eq!(
        pv_s2.context.history_watermark,
        pv_s3.context.history_watermark
    );
    let mut other_session_input = turn_input(&pc, &s3.id, "s3-mismatch", "empty session prompt");
    other_session_input.history_consent = Some(consent_from_preview(&pv_s2, &s2.id));
    // Consent supplied while destination_changed is false is also validated and rejected on
    // session mismatch.
    assert_eq!(
        h.svc
            .start_conversation_turn(other_session_input)
            .await
            .unwrap_err(),
        ServiceError::Conflict(
            "supplied history consent is stale or does not match destination, session or profile revision"
        )
    );
    assert_eq!(h.provider.request_count(), 1);

    h.svc.shutdown_runs_checked().await.unwrap();
    h.store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn context_budget_newest_oversized_excludes_older_from_provider_input_and_token_boundary() {
    let h = harness("reviewer-suffix").await;
    let p = import_profile(
        &h.profiles,
        &h.store,
        "p-suffix",
        "m-suffix",
        "http://127.0.0.1:19510",
    )
    .await;

    h.provider.push(ChatPlan::Reply {
        text: "short-answer".to_owned(),
        finish: FinishReason::Stop,
        usage: None,
    });
    let t1 = h
        .svc
        .start_conversation_turn(turn_input(&p, &h.session_id, "suffix-1", "old prompt"))
        .await
        .unwrap();
    wait_terminal(&h.svc, &t1.run.id).await;

    h.provider.push(ChatPlan::Reply {
        text: "x".repeat(6000),
        finish: FinishReason::Stop,
        usage: None,
    });
    let t2 = h
        .svc
        .start_conversation_turn(turn_input(&p, &h.session_id, "suffix-2", "latest prompt"))
        .await
        .unwrap();
    wait_terminal(&h.svc, &t2.run.id).await;

    let mut t3_in = turn_input(&p, &h.session_id, "suffix-3", "continue the latest turn");
    t3_in.max_context_bytes = Some(1024);
    h.provider.push(ChatPlan::Reply {
        text: "ok-3".to_owned(),
        finish: FinishReason::Stop,
        usage: None,
    });
    let t3 = h.svc.start_conversation_turn(t3_in).await.unwrap();
    wait_terminal(&h.svc, &t3.run.id).await;
    assert!(t3.context.meta.included_run_ids.is_empty());
    assert_eq!(
        h.provider.last_request().messages,
        vec![msg(Role::User, "continue the latest turn")]
    );
    let counts = reason_map(&t3.context.meta.omitted_by_reason);
    assert_eq!(counts.get("budget_bytes").copied(), Some(2));

    // Estimated-token boundary on actual provider input within the >=256 token budget floor:
    // newest pair prompt 480B (120 tok) + reply 540B (135 tok) = 255 tok, plus "boundary" (8B, 2 tok).
    let tok_prompt = "p".repeat(480);
    let tok_reply = "a".repeat(540);
    h.provider.push(ChatPlan::Reply {
        text: tok_reply.clone(),
        finish: FinishReason::Stop,
        usage: None,
    });
    let t_pair = h
        .svc
        .start_conversation_turn(turn_input(
            &p,
            &h.session_id,
            "suffix-tok-pair",
            &tok_prompt,
        ))
        .await
        .unwrap();
    wait_terminal(&h.svc, &t_pair.run.id).await;

    let newest_pair_tokens = auqaflow_core::estimate_tokens(tok_prompt.len() as u64)
        + auqaflow_core::estimate_tokens(tok_reply.len() as u64)
        + auqaflow_core::estimate_tokens("boundary".len() as u64);
    assert_eq!(newest_pair_tokens, 257);
    let mut exact_tok = turn_input(&p, &h.session_id, "suffix-tok-exact", "boundary");
    exact_tok.max_estimated_tokens = Some(newest_pair_tokens);
    h.provider.push(ChatPlan::Reply {
        text: "ok-tok".to_owned(),
        finish: FinishReason::Stop,
        usage: None,
    });
    let exact_out = h.svc.start_conversation_turn(exact_tok).await.unwrap();
    wait_terminal(&h.svc, &exact_out.run.id).await;
    assert_eq!(
        exact_out.context.meta.included_run_ids,
        vec![t_pair.run.id.as_str().to_owned()]
    );
    assert_eq!(
        h.provider.last_request().messages,
        vec![
            msg(Role::User, tok_prompt.clone()),
            msg(Role::Assistant, tok_reply.clone()),
            msg(Role::User, "boundary"),
        ]
    );

    // One token short in a separate clean session: older/newer suffix selection yields empty history.
    let s_tok2 = h
        .svc
        .create_session(h.ws_id.clone(), Some("tok2".to_owned()))
        .await
        .unwrap();
    h.provider.push(ChatPlan::Reply {
        text: tok_reply.clone(),
        finish: FinishReason::Stop,
        usage: None,
    });
    let pair2 = h
        .svc
        .start_conversation_turn(turn_input(&p, &s_tok2.id, "suffix-tok-pair2", &tok_prompt))
        .await
        .unwrap();
    wait_terminal(&h.svc, &pair2.run.id).await;
    let mut minus_one = turn_input(&p, &s_tok2.id, "suffix-tok-minus", "boundary");
    minus_one.max_estimated_tokens = Some(newest_pair_tokens - 1);
    h.provider.push(ChatPlan::Reply {
        text: "ok-tok2".to_owned(),
        finish: FinishReason::Stop,
        usage: None,
    });
    let minus_out = h.svc.start_conversation_turn(minus_one).await.unwrap();
    wait_terminal(&h.svc, &minus_out.run.id).await;
    assert!(minus_out.context.meta.included_run_ids.is_empty());
    assert_eq!(
        h.provider.last_request().messages,
        vec![msg(Role::User, "boundary")]
    );
    let _ = t1;

    h.svc.shutdown_runs_checked().await.unwrap();
    h.store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reviewer_degraded_admission_must_wake_daemon_and_close_admission() {
    let h = fault_harness("degraded-admission-recovery").await;
    let p = h.raw_store.get_profile("p-fault").await.unwrap().unwrap();
    let ws_id = h
        .raw_store
        .get_session_detail(h.session_id.clone(), 0, 1, 0, 1)
        .await
        .unwrap()
        .0
        .workspace_id;
    let s2 = h
        .svc
        .create_session(ws_id, Some("competing session".to_owned()))
        .await
        .unwrap();

    let mut observer_active_rx = h.svc.active_runs_watch();
    observer_active_rx.borrow_and_update();
    let mut sup_active_rx = h.svc.active_runs_watch();
    let mut sup_lifecycle_rx = h.svc.lifecycle_recovery_watch();
    let svc_sup = Arc::clone(&h.svc);

    // Equivalent daemon supervisor selecting on active/lifecycle watches, with an open client
    // connection held alive in this scope (so idle timeout cannot be what wakes it).
    let (_open_client_tx, open_client_rx) = watch::channel(0u8);
    let supervisor = tokio::spawn(async move {
        tokio::select! {
            _ = sup_active_rx.changed() => {}
            _ = sup_lifecycle_rx.changed() => {}
        }
        assert!(
            svc_sup.is_degraded(),
            "woken by lifecycle degradation notification"
        );
        svc_sup.shutdown_runs_checked().await.unwrap();
    });

    // Commit succeeds, Busy returned, then the first get_run_by_key reconciliation read fails
    // with non-retryable StorageError::Backend (later reads delegate normally).
    h.fault
        .busy_commit_then_fail_lookup_once
        .store(true, Ordering::SeqCst);
    let first = h
        .svc
        .start_conversation_turn(turn_input(
            &p,
            &h.session_id,
            "unconfirmed-key",
            "unconfirmed commit prompt",
        ))
        .await;
    assert_eq!(first.unwrap_err(), ServiceError::Unavailable);
    assert!(h.svc.is_degraded());

    // Even with zero active workers, active_runs_watch subscribers are notified within 250 ms.
    assert!(
        timeout(Duration::from_millis(250), observer_active_rx.changed())
            .await
            .is_ok(),
        "active_runs_watch notified on degraded transition"
    );

    // Admission is atomically closed: a competing fresh start in another session is rejected
    // and dispatches nothing even while the original client connection stays open.
    let competing = h
        .svc
        .start_conversation_turn(turn_input(
            &p,
            &s2.id,
            "competing-key",
            "competing session prompt",
        ))
        .await;
    assert!(
        matches!(
            competing,
            Err(ServiceError::ShuttingDown) | Err(ServiceError::Unavailable)
        ),
        "competing start rejected after degraded close: {competing:?}"
    );
    assert_eq!(h.provider.request_count(), 0);

    timeout(Duration::from_secs(10), supervisor)
        .await
        .expect("supervisor wakes and completes controlled drain without open client blocking")
        .unwrap();
    drop(open_client_rx);

    let run = h
        .raw_store
        .get_run_by_key(h.session_id.clone(), "unconfirmed-key")
        .await
        .unwrap()
        .expect("candidate row was committed");
    assert_eq!(run.state, RunState::Interrupted);
    assert_eq!(store_terminal_count(&h.raw_store, &run.id).await, 1);
    assert!(h.svc.active_run_count() == 0 && !h.svc.has_pending_work());
    assert_eq!(
        h.raw_store
            .get_run_by_key(s2.id.clone(), "competing-key")
            .await
            .unwrap(),
        None
    );
    assert_eq!(h.provider.request_count(), 0);

    h.raw_store.shutdown().await.unwrap();
}
