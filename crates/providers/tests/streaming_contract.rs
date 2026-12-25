mod common;

use std::sync::Arc;
use std::time::Duration;

use auqaflow_core::{
    FinishReason, Message, ModelCapabilities, ModelRequest, ProtocolFamily, Provider,
    ProviderError, StreamEvent, TokenUsage,
};
use auqaflow_providers::{MockProvider, ProviderRegistry};
use common::{FixtureServer, binding_for, completed_text, delta, sse_json, sse_lf};

struct Collected {
    text: String,
    completions: Vec<auqaflow_core::StreamCompletion>,
    errors: Vec<ProviderError>,
    after_terminal_items: usize,
}

async fn collect_stream(mut stream: auqaflow_core::ProviderStream) -> Collected {
    let mut result = Collected {
        text: String::new(),
        completions: Vec::new(),
        errors: Vec::new(),
        after_terminal_items: 0,
    };
    let mut saw_terminal = false;
    while let Some(item) = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("stream item timed out")
    {
        if saw_terminal {
            result.after_terminal_items += 1;
        }
        match item {
            Ok(StreamEvent::TextDelta(part)) => result.text.push_str(&part),
            Ok(StreamEvent::Finished(completion)) => {
                saw_terminal = true;
                result.completions.push(completion);
            }
            Err(error) => {
                saw_terminal = true;
                result.errors.push(error);
            }
        }
    }
    result
}

fn request(prompt: &str) -> ModelRequest {
    ModelRequest {
        model: "model-from-caller".to_owned(),
        messages: vec![Message::user(prompt)],
        max_output_tokens: Some(128),
    }
}

async fn responses_provider_for(sse_body: String) -> (FixtureServer, Arc<dyn Provider>) {
    let server = FixtureServer::start(move |_i, mut conn, _req| {
        let body = sse_body.clone();
        async move {
            if conn.start_chunked_sse().await {
                let _ = conn.send_chunk(body.as_bytes()).await;
                let _ = conn.finish_chunks().await;
            }
        }
    })
    .await;
    let registry = ProviderRegistry::builtin();
    let binding = binding_for(
        ProtocolFamily::OpenAiResponses,
        &format!("{}/v1", server.base_url()),
        "bound-responses-model",
        5_000,
        Some("sk-synthetic-contract-key-001"),
    );
    let provider = registry.build_for_binding(&binding).unwrap();
    (server, provider)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registry_streams_deterministic_mock_and_responses_through_one_contract() {
    let registry = ProviderRegistry::builtin();
    let mock_binding = binding_for(
        ProtocolFamily::Mock,
        "http://127.0.0.1:8080/mock",
        "manual-model",
        5_000,
        None,
    );
    let mock = registry.build_for_binding(&mock_binding).unwrap();
    let mock_out = collect_stream(mock.stream(request("hello stream"))).await;
    assert_eq!(mock_out.text, "mock: hello stream");
    assert_eq!(mock_out.completions.len(), 1);
    assert_eq!(mock_out.completions[0].finish_reason, FinishReason::Stop);
    assert!(mock_out.completions[0].usage.is_some());
    assert!(mock_out.errors.is_empty());
    assert_eq!(mock_out.after_terminal_items, 0);

    let sse = format!(
        "{}{}{}{}",
        sse_lf(
            serde_json::json!({"type": "response.created", "response": {"status": "in_progress"}})
        ),
        sse_json(delta("contract ")),
        sse_json(delta("text 雪")),
        sse_json(completed_text("contract text 雪", 11, 4)),
    );
    let (_server, responses) = responses_provider_for(sse).await;
    let responses_out = collect_stream(responses.stream(request("ignored prompt"))).await;
    assert_eq!(responses_out.text, "contract text 雪");
    assert_eq!(responses_out.completions.len(), 1);
    assert_eq!(
        responses_out.completions[0].finish_reason,
        FinishReason::Stop
    );
    assert_eq!(
        responses_out.completions[0].usage,
        Some(TokenUsage {
            input_tokens: 11,
            output_tokens: 4,
        })
    );
    assert!(responses_out.errors.is_empty());
    assert_eq!(responses_out.after_terminal_items, 0);

    for provider in [&mock, &responses] {
        let caps = provider.capabilities();
        assert!(caps.streaming && caps.usage);
        assert!(!caps.tool_use && !caps.model_discovery);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_stream_error_and_cancellation_contracts_hold_for_both_providers() {
    let mock_fail = MockProvider::failing(ProviderError::RateLimited);
    let mut failed_stream = mock_fail.stream(request("hi"));
    assert_eq!(
        failed_stream.next().await,
        Some(Err(ProviderError::RateLimited))
    );
    assert!(failed_stream.next().await.is_none());

    let (_server, truncated) = responses_provider_for(sse_json(delta("partial"))).await;
    let mut partial = truncated.stream(request("hi"));
    assert_eq!(
        partial.next().await.unwrap().unwrap(),
        StreamEvent::TextDelta("partial".to_owned())
    );
    assert!(matches!(
        partial.next().await.unwrap(),
        Err(ProviderError::InvalidResponse(_))
    ));
    assert!(partial.next().await.is_none());

    let registry = ProviderRegistry::builtin();
    let slow_mock = Arc::new(MockProvider::new().with_stream_options(1, Duration::from_millis(40)));
    let mut stream_a = slow_mock.stream(request("a longer prompt"));
    let first_a = stream_a.next().await.unwrap().unwrap();
    assert!(matches!(first_a, StreamEvent::TextDelta(_)));
    stream_a.cancel();
    let terminal_a = stream_a.next().await.unwrap().unwrap();
    assert_eq!(
        terminal_a,
        StreamEvent::Finished(auqaflow_core::StreamCompletion {
            finish_reason: FinishReason::Cancelled,
            usage: None,
        })
    );
    assert!(stream_a.next().await.is_none());

    let registry_responses = registry
        .build_for_binding(&binding_for(
            ProtocolFamily::Mock,
            "http://127.0.0.1:8080/mock",
            "m",
            5_000,
            None,
        ))
        .unwrap();
    assert!(registry_responses.capabilities().streaming);
    assert_eq!(
        registry.require_capabilities(ProtocolFamily::Mock, ModelCapabilities::default()),
        Ok(())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn select_cancelled_next_waiters_preserve_terminal_and_producer_cannot_emit_terminal_deltas()
{
    let gate = std::sync::Arc::new(tokio::sync::Notify::new());
    let gate_for_task = gate.clone();
    let mut stream = auqaflow_core::ProviderStream::spawn(4, move |tx, _cancel| async move {
        gate_for_task.notified().await;
        tx.send_text("queued").await.unwrap();
        tx.send_text("after").await.unwrap();
        Ok(auqaflow_core::StreamCompletion {
            finish_reason: FinishReason::Stop,
            usage: None,
        })
    });

    for _ in 0..3 {
        tokio::select! {
            _ = stream.next() => panic!("next resolved before producer gate opened"),
            _ = tokio::time::sleep(Duration::from_millis(15)) => {}
        }
    }
    gate.notify_one();

    let mut text = String::new();
    let mut terminals = 0;
    while let Some(item) = stream.next().await {
        match item.unwrap() {
            StreamEvent::TextDelta(part) => text.push_str(&part),
            StreamEvent::Finished(completion) => {
                assert_eq!(completion.finish_reason, FinishReason::Stop);
                terminals += 1;
            }
        }
    }
    assert_eq!(text, "queuedafter");
    assert_eq!(terminals, 1);
    assert!(stream.next().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mock_bound_capability_overrides_match_responses_rules_and_keep_sync_complete() {
    let registry = ProviderRegistry::builtin();
    assert!(ProtocolFamily::Mock.default_capabilities().streaming);
    assert!(ProtocolFamily::Mock.default_capabilities().usage);
    assert!(
        registry
            .adapter_capabilities(ProtocolFamily::Mock)
            .unwrap()
            .streaming
    );

    let default_binding = binding_for(
        ProtocolFamily::Mock,
        "http://127.0.0.1:8080/mock",
        "manual-model",
        5_000,
        None,
    );
    let default_mock = registry.build_for_binding(&default_binding).unwrap();
    assert!(default_mock.capabilities().streaming);
    let default_out = collect_stream(default_mock.stream(request("default"))).await;
    assert_eq!(default_out.text, "mock: default");
    assert_eq!(default_out.completions.len(), 1);
    assert!(default_out.completions[0].usage.is_some());

    let disabled_binding = auqaflow_core::BoundProfileCredential::new(
        auqaflow_core::ProviderProfile {
            id: "mock-stream-off".to_owned(),
            protocol: ProtocolFamily::Mock,
            base_url: "http://127.0.0.1:8080/mock".to_owned(),
            model: "manual-model".to_owned(),
            timeout_ms: 5_000,
            capability_overrides: auqaflow_core::ModelCapabilityOverrides {
                streaming: Some(false),
                usage: Some(false),
                ..auqaflow_core::ModelCapabilityOverrides::default()
            },
            credential_ref: None,
            credential_base_url: None,
            revision: "rev".to_owned(),
            created_at_ms: 1,
            updated_at_ms: 1,
        }
        .snapshot(),
        None,
    );
    assert!(!disabled_binding.snapshot().capabilities().streaming);
    let disabled = registry.build_for_binding(&disabled_binding).unwrap();
    assert!(!disabled.capabilities().streaming);
    assert!(!disabled.capabilities().usage);
    let mut disabled_stream = disabled.stream(request("never emitted"));
    assert_eq!(
        disabled_stream.next().await,
        Some(Err(ProviderError::UnsupportedCapability("streaming")))
    );
    assert!(disabled_stream.next().await.is_none());

    let legacy_sync = disabled
        .complete(&request("still works"), None)
        .expect("legacy synchronous mock complete must keep working");
    assert_eq!(legacy_sync.message.content, "mock: still works");

    let usage_off_binding = auqaflow_core::BoundProfileCredential::new(
        auqaflow_core::ProviderProfile {
            id: "mock-usage-off".to_owned(),
            protocol: ProtocolFamily::Mock,
            base_url: "http://127.0.0.1:8080/mock".to_owned(),
            model: "manual-model".to_owned(),
            timeout_ms: 5_000,
            capability_overrides: auqaflow_core::ModelCapabilityOverrides {
                usage: Some(false),
                ..auqaflow_core::ModelCapabilityOverrides::default()
            },
            credential_ref: None,
            credential_base_url: None,
            revision: "rev2".to_owned(),
            created_at_ms: 1,
            updated_at_ms: 1,
        }
        .snapshot(),
        None,
    );
    let usage_off = registry.build_for_binding(&usage_off_binding).unwrap();
    let out = collect_stream(usage_off.stream(request("hi"))).await;
    assert_eq!(out.text, "mock: hi");
    assert_eq!(out.completions.len(), 1);
    assert_eq!(out.completions[0].usage, None);
}
