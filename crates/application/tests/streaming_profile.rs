#[path = "../../providers/tests/common/mod.rs"]
mod common;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use auqaflow_application::{
    InMemoryCredentialVault, ProfileService, ProfileUpdatePatch, ServiceError,
};
use auqaflow_core::{
    FinishReason, Message, ModelRequest, ProfileDuplicateMode, ProtocolFamily, StreamEvent,
};
use auqaflow_providers::ProviderRegistry;
use auqaflow_storage::SqliteStore;
use common::{FixtureServer, completed_text, delta, sse_lf};
use serde_json::json;
use tokio::time::timeout;

const CANARY: &str = "sk-synthetic-aq005-app-bound-canary-5c92d18e";

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "auqaflow-aq005-stream-{label}-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn openai_responses_doc(id: &str, base_url: &str, model: &str, timeout_ms: u64) -> String {
    format!(
        r#"{{"format":"auqaflow.profile/1","id":"{id}","protocol":"openai-responses","base_url":"{base_url}","model":"{model}","timeout_ms":{timeout_ms}}}"#
    )
}

async fn collect_stream_text(
    mut stream: auqaflow_core::ProviderStream,
) -> (String, Option<auqaflow_core::StreamCompletion>) {
    let mut text = String::new();
    let mut completion = None;
    while let Some(item) = timeout(Duration::from_secs(5), stream.next())
        .await
        .unwrap()
    {
        match item.unwrap() {
            StreamEvent::TextDelta(part) => text.push_str(&part),
            StreamEvent::Finished(done) => {
                assert!(completion.is_none(), "multiple terminal completions");
                completion = Some(done);
            }
        }
    }
    (text, completion)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn application_profile_vault_pair_streams_via_registry_before_terminal() {
    let first_sent = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let first_flag = first_sent.clone();
    let release_wait = release.clone();
    let server = FixtureServer::start(move |_i, mut conn, _req| {
        let first_flag = first_flag.clone();
        let release_wait = release_wait.clone();
        async move {
            if !conn.start_chunked_sse().await {
                return;
            }
            if !conn.send_chunk(sse_lf(delta("第一")).as_bytes()).await {
                return;
            }
            first_flag.notify_one();
            release_wait.notified().await;
            let tail = format!(
                "{}{}",
                sse_lf(delta("第二")),
                sse_lf(completed_text("第一第二", 13, 5))
            );
            if conn.send_chunk(tail.as_bytes()).await {
                let _ = conn.finish_chunks().await;
            }
        }
    })
    .await;

    let tmp = TempDir::new("live-pair");
    let store = Arc::new(SqliteStore::open(tmp.0.join("data")).await.unwrap());
    let vault = Arc::new(InMemoryCredentialVault::new());
    let service = ProfileService::new(
        store.clone(),
        vault,
        "synthetic-store-aq005-stream".to_owned(),
    );

    let base_url = format!("{}/tenant/v1", server.base_url());
    let imported = service
        .import_json(
            &openai_responses_doc("responses-local", &base_url, "profile-model-x", 5_000),
            ProfileDuplicateMode::Reject,
        )
        .await
        .unwrap();
    assert!(imported.profile.adapter_implemented);
    assert_eq!(imported.profile.protocol, ProtocolFamily::OpenAiResponses);
    service
        .set_credential("responses-local", CANARY)
        .await
        .unwrap();

    let snapshot = service.validated_snapshot("responses-local").await.unwrap();
    let binding = service
        .resolve_snapshot_credential(&snapshot)
        .await
        .unwrap();
    assert_eq!(
        binding.credential().map(|c| c.expose_secret()),
        Some(CANARY)
    );

    let registry = ProviderRegistry::builtin();
    let provider = registry.build_for_binding(&binding).unwrap();
    let mut stream = provider.stream(ModelRequest {
        model: "untrusted-caller-model".to_owned(),
        messages: vec![Message::user("synthetic question")],
        max_output_tokens: Some(99),
    });

    let first = timeout(Duration::from_secs(2), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(first, StreamEvent::TextDelta("第一".to_owned()));
    first_sent.notified().await;

    release.notify_one();
    let mut text = String::from("第一");
    let mut completion = None;
    while let Some(item) = next(&mut stream).await {
        match item.unwrap() {
            StreamEvent::TextDelta(part) => text.push_str(&part),
            StreamEvent::Finished(done) => completion = Some(done),
        }
    }
    assert_eq!(text, "第一第二");
    let completion = completion.unwrap();
    assert_eq!(completion.finish_reason, FinishReason::Stop);
    assert_eq!(
        completion.usage,
        Some(auqaflow_core::TokenUsage {
            input_tokens: 13,
            output_tokens: 5,
        })
    );

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "POST");
    assert_eq!(requests[0].target, "/tenant/v1/responses");
    assert_eq!(
        requests[0].header("authorization"),
        Some(format!("Bearer {CANARY}").as_str())
    );
    let body = requests[0].json_body();
    assert_eq!(body["model"], json!("profile-model-x"));
    assert_eq!(body["max_output_tokens"], json!(99));

    assert!(!format!("{binding:?}").contains(CANARY));
    service.shutdown_vault_ops().await.unwrap();
    store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stale_model_endpoint_and_capability_snapshots_cannot_pair_wrong_selection() {
    let server_a = FixtureServer::start(|_i, mut conn, _req| async move {
        let body = format!(
            "{}{}",
            sse_lf(delta("from-A")),
            sse_lf(completed_text("from-A", 1, 1))
        );
        if conn.start_chunked_sse().await {
            let _ = conn.send_chunk(body.as_bytes()).await;
            let _ = conn.finish_chunks().await;
        }
    })
    .await;
    let server_b = FixtureServer::start(|_i, mut conn, _req| async move {
        let body = format!(
            "{}{}",
            sse_lf(delta("from-B")),
            sse_lf(completed_text("from-B", 2, 1))
        );
        if conn.start_chunked_sse().await {
            let _ = conn.send_chunk(body.as_bytes()).await;
            let _ = conn.finish_chunks().await;
        }
    })
    .await;

    let tmp = TempDir::new("stale");
    let store = Arc::new(SqliteStore::open(tmp.0.join("data")).await.unwrap());
    let vault = Arc::new(InMemoryCredentialVault::new());
    let service = ProfileService::new(
        store.clone(),
        vault,
        "synthetic-store-aq005-stale".to_owned(),
    );

    service
        .import_json(
            &openai_responses_doc("p", &server_a.base_url(), "model-1", 5_000),
            ProfileDuplicateMode::Reject,
        )
        .await
        .unwrap();
    service.set_credential("p", "secret-key-one").await.unwrap();

    let snap_initial = service.validated_snapshot("p").await.unwrap();
    service
        .update_profile(
            "p",
            ProfileUpdatePatch {
                model: Some("model-2".to_owned()),
                ..ProfileUpdatePatch::default()
            },
        )
        .await
        .unwrap();
    let stale_model_err = service
        .resolve_snapshot_credential(&snap_initial)
        .await
        .unwrap_err();
    assert!(matches!(stale_model_err, ServiceError::Conflict(_)));

    let binding_model2 = service.acquire_bound_profile("p").await.unwrap();
    let provider = ProviderRegistry::builtin()
        .build_for_binding(&binding_model2)
        .unwrap();
    let (text, done) = collect_stream_text(provider.stream(ModelRequest {
        model: "model-2".to_owned(),
        messages: vec![Message::user("hi")],
        max_output_tokens: None,
    }))
    .await;
    assert_eq!(text, "from-A");
    assert!(done.is_some());
    assert_eq!(
        server_a.requests().last().unwrap().json_body()["model"],
        json!("model-2")
    );

    let snap_model2 = service.validated_snapshot("p").await.unwrap();
    service
        .update_profile(
            "p",
            ProfileUpdatePatch {
                capability_overrides: Some(auqaflow_core::ModelCapabilityOverrides {
                    usage: Some(false),
                    ..auqaflow_core::ModelCapabilityOverrides::default()
                }),
                ..ProfileUpdatePatch::default()
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        service
            .resolve_snapshot_credential(&snap_model2)
            .await
            .unwrap_err(),
        ServiceError::Conflict(_)
    ));

    let snap_endpoint_a = service.validated_snapshot("p").await.unwrap();
    service
        .update_profile(
            "p",
            ProfileUpdatePatch {
                base_url: Some(server_b.base_url()),
                model: Some("model-3".to_owned()),
                ..ProfileUpdatePatch::default()
            },
        )
        .await
        .unwrap();
    service
        .set_credential("p", "secret-key-two-at-B")
        .await
        .unwrap();

    let err = service
        .resolve_snapshot_credential(&snap_endpoint_a)
        .await
        .unwrap_err();
    assert!(matches!(err, ServiceError::Conflict(_)));
    assert!(!format!("{err} {err:?}").contains("secret-key-two-at-B"));
    assert!(!format!("{err} {err:?}").contains("secret-key-one"));

    let count_a_before = server_a.requests().len();
    let fresh_b = service.acquire_bound_profile("p").await.unwrap();
    assert_eq!(fresh_b.snapshot().base_url(), server_b.base_url());
    let provider_b = ProviderRegistry::builtin()
        .build_for_binding(&fresh_b)
        .unwrap();
    let (text_b, _) = collect_stream_text(provider_b.stream(ModelRequest {
        model: "model-3".to_owned(),
        messages: vec![Message::user("hi")],
        max_output_tokens: None,
    }))
    .await;
    assert_eq!(text_b, "from-B");
    assert_eq!(server_a.requests().len(), count_a_before);
    let requests_b = server_b.requests();
    assert_eq!(requests_b.len(), 1);
    assert_eq!(
        requests_b[0].header("authorization"),
        Some("Bearer secret-key-two-at-B")
    );
    assert_eq!(requests_b[0].json_body()["model"], json!("model-3"));

    service.shutdown_vault_ops().await.unwrap();
    store.shutdown().await.unwrap();
}

async fn next(
    stream: &mut auqaflow_core::ProviderStream,
) -> Option<Result<StreamEvent, auqaflow_core::ProviderError>> {
    timeout(Duration::from_secs(3), stream.next())
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn application_bound_mock_honors_streaming_override_without_changing_sync_complete() {
    let tmp = TempDir::new("mock-stream-off");
    let store = Arc::new(SqliteStore::open(tmp.0.join("data")).await.unwrap());
    let vault = Arc::new(InMemoryCredentialVault::new());
    let service = ProfileService::new(
        store.clone(),
        vault,
        "synthetic-store-aq005-mock-off".to_owned(),
    );
    let imported = service
        .import_json(
            r#"{"format":"auqaflow.profile/1","id":"mock-off","protocol":"mock","base_url":"http://127.0.0.1:8080/mock","model":"mock-model","timeout_ms":5000,"capabilities":{"streaming":false}}"#,
            ProfileDuplicateMode::Reject,
        )
        .await
        .unwrap();
    assert!(!imported.profile.capabilities.streaming);
    assert!(imported.profile.capabilities.usage);

    let binding = service.acquire_bound_profile("mock-off").await.unwrap();
    assert!(!binding.snapshot().capabilities().streaming);
    let provider = ProviderRegistry::builtin()
        .build_for_binding(&binding)
        .unwrap();
    assert!(!provider.capabilities().streaming);

    let mut stream = provider.stream(ModelRequest {
        model: "mock-model".to_owned(),
        messages: vec![Message::user("hello")],
        max_output_tokens: None,
    });
    assert_eq!(
        stream.next().await,
        Some(Err(auqaflow_core::ProviderError::UnsupportedCapability(
            "streaming"
        )))
    );
    assert!(stream.next().await.is_none());

    let sync = provider
        .complete(
            &ModelRequest {
                model: "mock-model".to_owned(),
                messages: vec![Message::user("hello")],
                max_output_tokens: None,
            },
            None,
        )
        .unwrap();
    assert_eq!(sync.message.content, "mock: hello");

    service.shutdown_vault_ops().await.unwrap();
    store.shutdown().await.unwrap();
}
