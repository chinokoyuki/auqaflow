mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use auqaflow_core::{
    FinishReason, Message, ModelCapabilities, ModelCapabilityOverrides, ModelRequest,
    ProtocolFamily, ProviderError, ProviderProfile, StreamEvent,
};
use auqaflow_providers::{
    MAX_REQUEST_BODY_BYTES, MAX_SSE_RECORD_BYTES, MAX_STREAM_OUTPUT_BYTES, ProviderRegistry,
    ProviderRegistryError,
};
use common::{
    FixtureServer, binding_for, completed_output, completed_text, delta, message_output, sse_json,
    sse_lf,
};
use serde_json::json;
use tokio::time::{Instant, timeout};

const CANARY: &str = "sk-synthetic-aq005-canary-7f3a9c21";

fn simple_request(prompt: &str) -> ModelRequest {
    ModelRequest {
        model: "caller-model-should-be-ignored".to_owned(),
        messages: vec![Message::system("sys"), Message::user(prompt)],
        max_output_tokens: Some(256),
    }
}

fn assert_no_canary(text: &str) {
    assert!(!text.contains(CANARY), "canary leaked in: {text}");
}

async fn next_event(
    stream: &mut auqaflow_core::ProviderStream,
) -> Option<Result<StreamEvent, ProviderError>> {
    timeout(Duration::from_secs(3), stream.next())
        .await
        .expect("stream.next timed out")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fixture_stream_delivers_deltas_before_terminal_and_uses_bound_request_fields() {
    let first_sent = Arc::new(tokio::sync::Notify::new());
    let release_terminal = Arc::new(tokio::sync::Notify::new());
    let first_for_server = first_sent.clone();
    let release_for_server = release_terminal.clone();

    let server = FixtureServer::start(move |_i, mut conn, _req| {
        let first_sent = first_for_server.clone();
        let release = release_for_server.clone();
        async move {
            if !conn.start_chunked_sse().await {
                return;
            }
            if !conn.send_chunk(sse_json(delta("Hello, ")).as_bytes()).await {
                return;
            }
            first_sent.notify_one();
            release.notified().await;
            let tail = format!(
                ": keepalive comment\r\n{}{}{}",
                sse_lf(delta("世界")),
                common::done_text("Hello, 世界"),
                sse_json(completed_text("Hello, 世界", 17, 9))
            );
            if conn.send_chunk(tail.as_bytes()).await {
                let _ = conn.finish_chunks().await;
            }
        }
    })
    .await;

    let registry = ProviderRegistry::builtin();
    registry
        .require_capabilities(
            ProtocolFamily::OpenAiResponses,
            ModelCapabilities {
                streaming: true,
                usage: true,
                ..ModelCapabilities::default()
            },
        )
        .unwrap();
    assert_eq!(
        registry.require_capabilities(
            ProtocolFamily::OpenAiResponses,
            ModelCapabilities {
                tool_use: true,
                ..ModelCapabilities::default()
            },
        ),
        Err(ProviderRegistryError::UnsupportedCapability("tool_use"))
    );

    let binding = binding_for(
        ProtocolFamily::OpenAiResponses,
        &format!("{}/tenant/v1/", server.base_url()),
        "bound-selected-model",
        5_000,
        Some(CANARY),
    );
    let concrete = auqaflow_providers::OpenAiResponsesProvider::from_binding(&binding).unwrap();
    assert!(!format!("{concrete:?}").contains(CANARY));
    let provider = registry.build_for_binding(&binding).unwrap();

    let mut stream = provider.stream(simple_request("synthetic prompt body"));
    let first = next_event(&mut stream).await.unwrap().unwrap();
    assert_eq!(first, StreamEvent::TextDelta("Hello, ".to_owned()));

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    let req = &requests[0];
    assert_eq!(req.method, "POST");
    assert_eq!(req.target, "/tenant/v1/responses");
    assert_eq!(
        req.header("authorization"),
        Some(format!("Bearer {CANARY}").as_str())
    );
    assert_eq!(req.header("accept"), Some("text/event-stream"));
    let body = req.json_body();
    assert_eq!(body["model"], json!("bound-selected-model"));
    assert_eq!(body["stream"], json!(true));
    assert_eq!(body["store"], json!(false));
    assert_eq!(body["max_output_tokens"], json!(256));
    assert_eq!(body["input"][0]["role"], json!("system"));
    assert_eq!(body["input"][1]["content"], json!("synthetic prompt body"));

    release_terminal.notify_one();
    let second = next_event(&mut stream).await.unwrap().unwrap();
    assert_eq!(second, StreamEvent::TextDelta("世界".to_owned()));
    let terminal = next_event(&mut stream).await.unwrap().unwrap();
    assert_eq!(
        terminal,
        StreamEvent::Finished(auqaflow_core::StreamCompletion {
            finish_reason: FinishReason::Stop,
            usage: Some(auqaflow_core::TokenUsage {
                input_tokens: 17,
                output_tokens: 9,
            }),
        })
    );
    assert!(next_event(&mut stream).await.is_none());
    assert!(next_event(&mut stream).await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_byte_by_byte_fragmentation_and_done_marker_without_eof_succeed() {
    let server = FixtureServer::start(move |_i, mut conn, _req| async move {
        if !conn.start_chunked_sse().await {
            return;
        }
        let body = format!(
            ": ping\r\n{}{}{}{}",
            sse_lf(delta("逐")),
            sse_lf(delta("字🌊")),
            common::done_text("逐字🌊"),
            sse_lf(completed_text("逐字🌊", 8, 3)),
        );
        for byte in body.as_bytes() {
            if !conn.send_chunk(&[*byte]).await {
                return;
            }
            tokio::task::yield_now().await;
        }
        if !conn.send_chunk(b"data: [DONE]\r\n\r\n").await {
            return;
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    })
    .await;

    let provider = ProviderRegistry::builtin()
        .build_for_binding(&binding_for(
            ProtocolFamily::OpenAiResponses,
            &server.base_url(),
            "m",
            10_000,
            Some(CANARY),
        ))
        .unwrap();
    let mut stream = provider.stream(simple_request("split"));
    let mut text = String::new();
    let mut completions = 0;
    while let Some(item) = timeout(Duration::from_secs(3), stream.next())
        .await
        .unwrap()
    {
        match item.unwrap() {
            StreamEvent::TextDelta(part) => text.push_str(&part),
            StreamEvent::Finished(completion) => {
                completions += 1;
                assert_eq!(completion.finish_reason, FinishReason::Stop);
            }
        }
    }
    assert_eq!(text, "逐字🌊");
    assert_eq!(completions, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn malformed_truncated_missing_terminal_and_duplicate_cases_fail_once() {
    let completed = sse_lf(completed_output(vec![], 4, 2));
    let good_delta = sse_lf(delta("kept"));
    let cases = vec![
        ("malformed-json", format!("{good_delta}data: {{broken\n\n")),
        ("missing-type", "data: {\"delta\":\"x\"}\n\n".to_owned()),
        (
            "truncated-line",
            "data: {\"type\":\"response.output".to_owned(),
        ),
        (
            "missing-blank-line",
            "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n"
                .to_owned(),
        ),
        ("missing-terminal", good_delta.clone()),
        ("empty-body", String::new()),
        ("done-only", "data: [DONE]\n\n".to_owned()),
        ("duplicate-completed", format!("{completed}{completed}")),
        (
            "conflicting-terminal",
            format!(
                "{completed}{}",
                sse_lf(
                    json!({"type":"response.failed","response":{"status":"failed","error":{"code":"server_error"}}})
                )
            ),
        ),
        (
            "contradictory-status",
            sse_lf(json!({"type":"response.completed","response":{"status":"in_progress"}})),
        ),
        (
            "delta-after-terminal",
            format!("{completed}{}", sse_lf(delta("late"))),
        ),
    ];

    for (name, body) in cases {
        let server = FixtureServer::start(move |_i, mut conn, _req| {
            let body = body.clone();
            async move {
                if conn.start_chunked_sse().await {
                    if !body.is_empty() {
                        let _ = conn.send_chunk(body.as_bytes()).await;
                    }
                    let _ = conn.finish_chunks().await;
                }
            }
        })
        .await;
        let provider = ProviderRegistry::builtin()
            .build_for_binding(&binding_for(
                ProtocolFamily::OpenAiResponses,
                &server.base_url(),
                "m",
                5_000,
                Some(CANARY),
            ))
            .unwrap();
        let mut stream = provider.stream(simple_request("x"));
        let mut text = String::new();
        let mut finished = 0;
        let mut errors = 0;
        while let Some(item) = next_event(&mut stream).await {
            match item {
                Ok(StreamEvent::TextDelta(part)) => text.push_str(&part),
                Ok(StreamEvent::Finished(_)) => finished += 1,
                Err(e) => {
                    errors += 1;
                    assert!(
                        matches!(e, ProviderError::InvalidResponse(_)),
                        "{name}: {e:?}"
                    );
                    assert_no_canary(&format!("{e} {e:?}"));
                }
            }
        }
        assert_eq!(finished, 0, "{name} must not report success");
        assert_eq!(errors, 1, "{name} must emit one error terminal");
        if matches!(name, "malformed-json" | "missing-terminal") {
            assert_eq!(text, "kept");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn incomplete_terminal_reasons_usage_absence_and_unknown_events_are_explicit() {
    let incomplete_max = format!(
        "{}{}",
        sse_lf(delta("partial-out")),
        sse_lf(json!({
            "type": "response.incomplete",
            "response": {
                "status": "incomplete",
                "incomplete_details": {"reason": "max_output_tokens"},
                "output": [message_output("msg_synthetic", "partial-out")],
                "usage": {"input_tokens": 21, "output_tokens": 20}
            }
        }))
    );
    let unknown_prefix = format!(
        "{}{}{}",
        sse_json(json!({"type":"response.created","response":{"status":"in_progress"}})),
        sse_json(json!({"type":"vendor.future.event","arbitrary":{"nested":true}})),
        sse_json(json!({"type":"response.reasoning_summary_text.delta","delta":"hidden thought"})),
    );
    let server = FixtureServer::start(move |_i, mut conn, _req| {
        let body = format!("{unknown_prefix}{}", incomplete_max);
        async move {
            if conn.start_chunked_sse().await {
                let _ = conn.send_chunk(body.as_bytes()).await;
                let _ = conn.finish_chunks().await;
            }
        }
    })
    .await;
    let provider = ProviderRegistry::builtin()
        .build_for_binding(&binding_for(
            ProtocolFamily::OpenAiResponses,
            &server.base_url(),
            "m",
            5_000,
            Some(CANARY),
        ))
        .unwrap();
    let mut stream = provider.stream(simple_request("p"));
    let mut text = String::new();
    let mut completion = None;
    while let Some(item) = next_event(&mut stream).await {
        match item.unwrap() {
            StreamEvent::TextDelta(part) => text.push_str(&part),
            StreamEvent::Finished(c) => completion = Some(c),
        }
    }
    assert_eq!(text, "partial-out");
    let completion = completion.unwrap();
    assert_eq!(completion.finish_reason, FinishReason::MaxTokens);
    assert!(completion.usage.is_some());

    let no_usage = format!(
        "{}{}",
        sse_json(
            json!({"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"content_filter"},"output":[],"usage":null}})
        ),
        "data: [DONE]\n\n"
    );
    let server2 = FixtureServer::start(move |_i, mut conn, _req| {
        let body = no_usage.clone();
        async move {
            let _ = conn.write_raw(b"HTTP/1.1 200 OK\r\nContent-Type: Text/Event-Stream; Charset=UTF-8\r\nContent-Length: 999999\r\nConnection: close\r\n\r\n").await;
            let _ = conn.write_raw(body.as_bytes()).await;
        }
    })
    .await;
    let provider2 = ProviderRegistry::builtin()
        .build_for_binding(&binding_for(
            ProtocolFamily::OpenAiResponses,
            &server2.base_url(),
            "m",
            5_000,
            Some(CANARY),
        ))
        .unwrap();
    let mut stream2 = provider2.stream(simple_request("p"));
    let mut saw_text = false;
    let mut completion2 = None;
    while let Some(item) = next_event(&mut stream2).await {
        match item.unwrap() {
            StreamEvent::TextDelta(_) => saw_text = true,
            StreamEvent::Finished(c) => completion2 = Some(c),
        }
    }
    assert!(!saw_text);
    let completion2 = completion2.unwrap();
    assert_eq!(completion2.finish_reason, FinishReason::Incomplete);
    assert_eq!(completion2.usage, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unsupported_tool_outputs_fail_explicitly() {
    for event in [
        sse_lf(json!({"type":"response.function_call_arguments.delta","delta":"{\"a\":"})),
        sse_lf(
            json!({"type":"response.output_item.added","item":{"type":"function_call","name":"read_file"}}),
        ),
    ] {
        let server = FixtureServer::start(move |_i, mut conn, _req| {
            let body = event.clone();
            async move {
                if conn.start_chunked_sse().await {
                    let _ = conn.send_chunk(body.as_bytes()).await;
                    let _ = conn.finish_chunks().await;
                }
            }
        })
        .await;
        let provider = ProviderRegistry::builtin()
            .build_for_binding(&binding_for(
                ProtocolFamily::OpenAiResponses,
                &server.base_url(),
                "m",
                5_000,
                Some(CANARY),
            ))
            .unwrap();
        let mut stream = provider.stream(simple_request("p"));
        assert_eq!(
            next_event(&mut stream).await.unwrap(),
            Err(ProviderError::UnsupportedCapability("tool calls"))
        );
        assert!(next_event(&mut stream).await.is_none());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oversized_record_output_and_request_body_are_bounded() {
    let oversized_line = format!("data: {}", "a".repeat(MAX_SSE_RECORD_BYTES + 32));
    let server = FixtureServer::start(move |_i, mut conn, _req| {
        let bytes = oversized_line.as_bytes().to_vec();
        async move {
            if conn.start_chunked_sse().await {
                let _ = conn.send_chunk(&bytes).await;
            }
        }
    })
    .await;
    let provider = ProviderRegistry::builtin()
        .build_for_binding(&binding_for(
            ProtocolFamily::OpenAiResponses,
            &server.base_url(),
            "m",
            10_000,
            Some(CANARY),
        ))
        .unwrap();
    let mut stream = provider.stream(simple_request("p"));
    assert!(matches!(
        next_event(&mut stream).await.unwrap().unwrap_err(),
        ProviderError::InvalidResponse(_)
    ));
    assert!(next_event(&mut stream).await.is_none());

    let chunk_piece = "x".repeat(128 * 1024);
    let output_server = FixtureServer::start(move |_i, mut conn, _req| {
        let piece = chunk_piece.clone();
        async move {
            if !conn.start_chunked_sse().await {
                return;
            }
            for _ in 0..33 {
                if !conn.send_chunk(sse_lf(delta(&piece)).as_bytes()).await {
                    break;
                }
            }
            let _ = conn
                .send_chunk(sse_lf(completed_text("", 1, 1)).as_bytes())
                .await;
            let _ = conn.finish_chunks().await;
        }
    })
    .await;
    let provider2 = ProviderRegistry::builtin()
        .build_for_binding(&binding_for(
            ProtocolFamily::OpenAiResponses,
            &output_server.base_url(),
            "m",
            15_000,
            Some(CANARY),
        ))
        .unwrap();
    let mut stream2 = provider2.stream(simple_request("p"));
    let mut bytes_received = 0usize;
    let mut got_error = false;
    while let Some(item) = timeout(Duration::from_secs(10), stream2.next())
        .await
        .unwrap()
    {
        match item {
            Ok(StreamEvent::TextDelta(part)) => bytes_received += part.len(),
            Ok(StreamEvent::Finished(_)) => panic!("oversized output reported success"),
            Err(error) => {
                assert!(matches!(error, ProviderError::InvalidResponse(_)));
                got_error = true;
            }
        }
    }
    assert!(got_error);
    assert!(bytes_received <= MAX_STREAM_OUTPUT_BYTES);
    assert!(bytes_received > 0);

    let request_server = FixtureServer::start(move |_i, mut conn, _req| async move {
        let _ = conn
            .send_response(500, "text/plain", &[], b"should never be called")
            .await;
    })
    .await;
    let provider3 = ProviderRegistry::builtin()
        .build_for_binding(&binding_for(
            ProtocolFamily::OpenAiResponses,
            &request_server.base_url(),
            "m",
            5_000,
            Some(CANARY),
        ))
        .unwrap();
    let huge_prompt = "q".repeat(MAX_REQUEST_BODY_BYTES);
    let mut stream3 = provider3.stream(simple_request(&huge_prompt));
    assert!(matches!(
        next_event(&mut stream3).await.unwrap().unwrap_err(),
        ProviderError::InvalidRequest(_)
    ));
    assert!(next_event(&mut stream3).await.is_none());
    assert!(request_server.requests().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_consumer_backpressure_preserves_data_and_cancellation_stays_bounded() {
    let total_chunks = 64usize;
    let server = FixtureServer::start(move |_i, mut conn, _req| async move {
        if !conn.start_chunked_sse().await {
            return;
        }
        let full_text = (0..total_chunks)
            .map(|i| format!("chunk-{i:03}-{}", "z".repeat(64)))
            .collect::<String>();
        let body = (0..total_chunks)
            .map(|i| sse_lf(delta(&format!("chunk-{i:03}-{}", "z".repeat(64)))))
            .collect::<String>();
        let _ = conn.send_chunk(body.as_bytes()).await;
        let _ = conn
            .send_chunk(sse_lf(completed_text(&full_text, 50, 300)).as_bytes())
            .await;
        let _ = conn.finish_chunks().await;
    })
    .await;
    let provider = ProviderRegistry::builtin()
        .build_for_binding(&binding_for(
            ProtocolFamily::OpenAiResponses,
            &server.base_url(),
            "m",
            10_000,
            Some(CANARY),
        ))
        .unwrap();
    let mut stream = provider.stream(simple_request("p"));
    tokio::time::sleep(Duration::from_millis(60)).await;
    let mut parts = Vec::new();
    let mut finished = 0;
    while let Some(item) = timeout(Duration::from_secs(5), stream.next())
        .await
        .unwrap()
    {
        match item.unwrap() {
            StreamEvent::TextDelta(part) => {
                tokio::time::sleep(Duration::from_millis(1)).await;
                parts.push(part);
            }
            StreamEvent::Finished(c) => {
                finished += 1;
                assert_eq!(c.finish_reason, FinishReason::Stop);
            }
        }
    }
    assert_eq!(finished, 1);
    assert_eq!(parts.len(), total_chunks);
    for (i, part) in parts.iter().enumerate() {
        assert!(part.starts_with(&format!("chunk-{i:03}-")));
    }

    let socket_closed = Arc::new(AtomicBool::new(false));
    let closed_flag = socket_closed.clone();
    let flood_server = FixtureServer::start(move |_i, mut conn, _req| {
        let closed_flag = closed_flag.clone();
        async move {
            if !conn.start_chunked_sse().await {
                return;
            }
            let big = "y".repeat(32 * 1024);
            for _ in 0..64 {
                if !conn.send_chunk(sse_lf(delta(&big)).as_bytes()).await {
                    break;
                }
            }
            let closed = conn.wait_client_closed(Duration::from_secs(4)).await;
            closed_flag.store(closed, Ordering::SeqCst);
        }
    })
    .await;
    let provider2 = ProviderRegistry::builtin()
        .build_for_binding(&binding_for(
            ProtocolFamily::OpenAiResponses,
            &flood_server.base_url(),
            "m",
            10_000,
            Some(CANARY),
        ))
        .unwrap();
    let mut stream2 = provider2.stream(simple_request("p"));
    assert!(matches!(
        next_event(&mut stream2).await,
        Some(Ok(StreamEvent::TextDelta(_)))
    ));
    stream2.cancel();
    let start = Instant::now();
    let mut cancelled_terminals = 0;
    let mut stops = 0;
    while let Some(item) = next_event(&mut stream2).await {
        match item.unwrap() {
            StreamEvent::TextDelta(_) => {}
            StreamEvent::Finished(c) if c.finish_reason == FinishReason::Cancelled => {
                cancelled_terminals += 1;
            }
            StreamEvent::Finished(c) if c.finish_reason == FinishReason::Stop => stops += 1,
            StreamEvent::Finished(_) => {}
        }
    }
    assert!(start.elapsed() < Duration::from_secs(2));
    assert_eq!(cancelled_terminals, 1);
    assert_eq!(stops, 0);
    timeout(Duration::from_secs(3), async {
        while !socket_closed.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("flood server did not observe closed socket");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_before_headers_and_drop_mid_stream_close_network_and_never_succeed_late() {
    let header_request_seen = Arc::new(tokio::sync::Notify::new());
    let seen_for_server = header_request_seen.clone();
    let closed_before_headers = Arc::new(AtomicBool::new(false));
    let closed_for_server = closed_before_headers.clone();
    let server = FixtureServer::start(move |_i, mut conn, _req| {
        let seen = seen_for_server.clone();
        let closed_flag = closed_for_server.clone();
        async move {
            seen.notify_one();
            let closed = conn.wait_client_closed(Duration::from_secs(5)).await;
            closed_flag.store(closed, Ordering::SeqCst);
        }
    })
    .await;
    let provider = ProviderRegistry::builtin()
        .build_for_binding(&binding_for(
            ProtocolFamily::OpenAiResponses,
            &server.base_url(),
            "m",
            10_000,
            Some(CANARY),
        ))
        .unwrap();
    let mut stream = provider.stream(simple_request("p"));
    timeout(Duration::from_secs(2), header_request_seen.notified())
        .await
        .unwrap();
    stream.cancel();
    let start = Instant::now();
    assert_eq!(
        next_event(&mut stream).await.unwrap().unwrap(),
        StreamEvent::Finished(auqaflow_core::StreamCompletion {
            finish_reason: FinishReason::Cancelled,
            usage: None,
        })
    );
    assert!(start.elapsed() < Duration::from_millis(800));
    assert!(next_event(&mut stream).await.is_none());
    timeout(Duration::from_secs(3), async {
        while !closed_before_headers.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("server did not see disconnect after pre-header cancel");

    let drop_closed = Arc::new(AtomicBool::new(false));
    let drop_flag = drop_closed.clone();
    let drop_server = FixtureServer::start(move |_i, mut conn, _req| {
        let drop_flag = drop_flag.clone();
        async move {
            if !conn.start_chunked_sse().await {
                return;
            }
            if !conn.send_chunk(sse_lf(delta("only-one")).as_bytes()).await {
                return;
            }
            let closed = conn.wait_client_closed(Duration::from_secs(5)).await;
            drop_flag.store(closed, Ordering::SeqCst);
        }
    })
    .await;
    let provider2 = ProviderRegistry::builtin()
        .build_for_binding(&binding_for(
            ProtocolFamily::OpenAiResponses,
            &drop_server.base_url(),
            "m",
            10_000,
            Some(CANARY),
        ))
        .unwrap();
    let mut stream2 = provider2.stream(simple_request("p"));
    assert!(matches!(
        next_event(&mut stream2).await,
        Some(Ok(StreamEvent::TextDelta(_)))
    ));
    drop(stream2);
    timeout(Duration::from_secs(3), async {
        while !drop_closed.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("drop did not close network connection");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn absolute_profile_deadline_bounds_headers_and_stream_body() {
    let header_server = FixtureServer::start(move |_i, conn, _req| async move {
        let _conn = conn;
        tokio::time::sleep(Duration::from_secs(5)).await;
    })
    .await;
    let provider = ProviderRegistry::builtin()
        .build_for_binding(&binding_for(
            ProtocolFamily::OpenAiResponses,
            &header_server.base_url(),
            "m",
            200,
            Some(CANARY),
        ))
        .unwrap();
    let mut stream = provider.stream(simple_request("p"));
    let start = Instant::now();
    assert_eq!(
        next_event(&mut stream).await.unwrap(),
        Err(ProviderError::Timeout)
    );
    assert!(start.elapsed() < Duration::from_secs(1));
    assert!(next_event(&mut stream).await.is_none());

    let body_closed = Arc::new(AtomicBool::new(false));
    let body_flag = body_closed.clone();
    let body_server = FixtureServer::start(move |_i, mut conn, _req| {
        let flag = body_flag.clone();
        async move {
            if !conn.start_chunked_sse().await {
                return;
            }
            if !conn
                .send_chunk(sse_lf(delta("before-stall")).as_bytes())
                .await
            {
                return;
            }
            let closed = conn.wait_client_closed(Duration::from_secs(5)).await;
            flag.store(closed, Ordering::SeqCst);
        }
    })
    .await;
    let provider2 = ProviderRegistry::builtin()
        .build_for_binding(&binding_for(
            ProtocolFamily::OpenAiResponses,
            &body_server.base_url(),
            "m",
            350,
            Some(CANARY),
        ))
        .unwrap();
    let mut stream2 = provider2.stream(simple_request("p"));
    assert_eq!(
        next_event(&mut stream2).await.unwrap().unwrap(),
        StreamEvent::TextDelta("before-stall".to_owned())
    );
    assert_eq!(
        next_event(&mut stream2).await.unwrap(),
        Err(ProviderError::Timeout)
    );
    assert!(next_event(&mut stream2).await.is_none());
    timeout(Duration::from_secs(3), async {
        while !body_closed.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("timeout did not close stalled stream socket");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn status_content_type_vendor_error_and_canary_redaction_are_enforced() {
    for status in [401u16, 403, 429, 400, 404, 500, 503] {
        let server = FixtureServer::start(move |_i, mut conn, _req| async move {
            let reflected = format!("remote error body reflects {CANARY} and secret prompt");
            let _ = conn
                .send_response(status, "application/json", &[], reflected.as_bytes())
                .await;
        })
        .await;
        let provider = ProviderRegistry::builtin()
            .build_for_binding(&binding_for(
                ProtocolFamily::OpenAiResponses,
                &server.base_url(),
                "m",
                5_000,
                Some(CANARY),
            ))
            .unwrap();
        let mut stream = provider.stream(simple_request("secret prompt"));
        match next_event(&mut stream).await {
            Some(Err(error)) => {
                let matches_expected = match status {
                    401 => matches!(error, ProviderError::Authentication(_)),
                    403 => matches!(error, ProviderError::PermissionDenied),
                    429 => matches!(error, ProviderError::RateLimited),
                    400 | 404 => matches!(error, ProviderError::InvalidRequest(_)),
                    _ => matches!(error, ProviderError::Unavailable(_)),
                };
                assert!(matches_expected, "status {status} mapped to {error:?}");
                assert_no_canary(&format!("{error} {error:?}"));
            }
            other => panic!("status {status} expected error terminal, got {other:?}"),
        }
        assert!(next_event(&mut stream).await.is_none());
    }

    for content_type in [Some("application/json"), None] {
        let ct = content_type;
        let server = FixtureServer::start(move |_i, mut conn, _req| async move {
            match ct {
                Some(value) => {
                    let _ = conn.send_response(200, value, &[], CANARY.as_bytes()).await;
                }
                None => {
                    let head =
                        "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\ncanry";
                    let _ = conn.write_raw(head.as_bytes()).await;
                }
            }
        })
        .await;
        let provider = ProviderRegistry::builtin()
            .build_for_binding(&binding_for(
                ProtocolFamily::OpenAiResponses,
                &server.base_url(),
                "m",
                5_000,
                Some(CANARY),
            ))
            .unwrap();
        let mut stream = provider.stream(simple_request("p"));
        match next_event(&mut stream).await {
            Some(Err(error)) => {
                assert!(matches!(error, ProviderError::InvalidResponse(_)));
                assert_no_canary(&format!("{error} {error:?}"));
            }
            other => panic!("expected content-type error, got {other:?}"),
        }
    }

    let vendor_bodies = vec![
        (
            sse_lf(
                json!({"type":"response.failed","response":{"status":"failed","error":{"code":"server_error","message":format!("echo {CANARY}")}}}),
            ),
            Box::new(|e: &ProviderError| matches!(e, ProviderError::Unavailable(_)))
                as Box<dyn Fn(&ProviderError) -> bool>,
        ),
        (
            sse_lf(
                json!({"type":"response.failed","response":{"status":"failed","error":{"code":"invalid_api_key","message":format!("bad {CANARY}")}}}),
            ),
            Box::new(|e: &ProviderError| matches!(e, ProviderError::Authentication(_))),
        ),
        (
            sse_lf(
                json!({"type":"error","code":"rate_limit_exceeded","message":format!("rl {CANARY}")}),
            ),
            Box::new(|e: &ProviderError| matches!(e, ProviderError::RateLimited)),
        ),
        (
            format!("data: {{\"unterminated\":\"{CANARY}"),
            Box::new(|e: &ProviderError| matches!(e, ProviderError::InvalidResponse(_))),
        ),
    ];
    for (body, predicate) in vendor_bodies {
        let server = FixtureServer::start(move |_i, mut conn, _req| {
            let body = body.clone();
            async move {
                if conn.start_chunked_sse().await {
                    let _ = conn.send_chunk(body.as_bytes()).await;
                    let _ = conn.finish_chunks().await;
                }
            }
        })
        .await;
        let provider = ProviderRegistry::builtin()
            .build_for_binding(&binding_for(
                ProtocolFamily::OpenAiResponses,
                &server.base_url(),
                "m",
                5_000,
                Some(CANARY),
            ))
            .unwrap();
        let mut stream = provider.stream(simple_request("p"));
        match next_event(&mut stream).await {
            Some(Err(error)) => {
                assert!(predicate(&error), "unexpected vendor error {error:?}");
                assert_no_canary(&format!("{error} {error:?} {stream:?}"));
            }
            other => panic!("expected vendor error, got {other:?}"),
        }
        assert!(next_event(&mut stream).await.is_none());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn redirects_never_forward_key_or_request_to_second_local_endpoint() {
    let target_hits = Arc::new(AtomicBool::new(false));
    let hits_flag = target_hits.clone();
    let target = FixtureServer::start(move |_i, mut conn, _req| {
        let flag = hits_flag.clone();
        async move {
            flag.store(true, Ordering::SeqCst);
            let _ = conn
                .send_response(200, "text/event-stream", &[], b"data: {}\r\n\r\n")
                .await;
        }
    })
    .await;
    let target_location = format!("{}/redirected/responses", target.base_url());

    for code in [307u16, 302u16] {
        let location = target_location.clone();
        let source = FixtureServer::start(move |_i, mut conn, _req| {
            let location = location.clone();
            async move {
                let _ = conn
                    .send_response(
                        code,
                        "text/plain",
                        &[("Location", location.as_str())],
                        format!("redirect {CANARY}").as_bytes(),
                    )
                    .await;
            }
        })
        .await;
        let provider = ProviderRegistry::builtin()
            .build_for_binding(&binding_for(
                ProtocolFamily::OpenAiResponses,
                &source.base_url(),
                "m",
                5_000,
                Some(CANARY),
            ))
            .unwrap();
        let mut stream = provider.stream(simple_request("secret-prompt-body"));
        match next_event(&mut stream).await {
            Some(Err(error)) => {
                assert!(matches!(error, ProviderError::InvalidResponse(_)));
                assert_no_canary(&format!("{error} {error:?}"));
            }
            other => panic!("expected redirect rejection, got {other:?}"),
        }
        assert_eq!(source.requests().len(), 1);
        assert!(source.requests()[0].target.ends_with("/responses"));
    }

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!target_hits.load(Ordering::SeqCst));
    assert!(target.requests().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn credential_and_streaming_override_preflight_never_touch_network() {
    let server = FixtureServer::start(move |_i, mut conn, _req| async move {
        let _ = conn.start_chunked_sse().await;
        tokio::time::sleep(Duration::from_secs(5)).await;
    })
    .await;
    let registry = ProviderRegistry::builtin();
    let missing = registry.build_for_binding(&binding_for(
        ProtocolFamily::OpenAiResponses,
        &server.base_url(),
        "m",
        5_000,
        None,
    ));
    assert!(matches!(
        missing.map(|_| ()).unwrap_err(),
        ProviderRegistryError::MissingCredential
    ));

    for bad_secret in ["bad\r\nheader", "nonascii-密钥", "   "] {
        let err = registry.build_for_binding(&binding_for(
            ProtocolFamily::OpenAiResponses,
            &server.base_url(),
            "m",
            5_000,
            Some(bad_secret),
        ));
        let err = match err {
            Ok(_) => panic!("expected credential rejection"),
            Err(error) => error,
        };
        assert_eq!(err, ProviderRegistryError::InvalidCredential);
        assert!(!format!("{err} {err:?}").contains(bad_secret));
    }

    let profile = ProviderProfile {
        id: "streaming-off".to_owned(),
        protocol: ProtocolFamily::OpenAiResponses,
        base_url: server.base_url(),
        model: "m".to_owned(),
        timeout_ms: 5_000,
        capability_overrides: ModelCapabilityOverrides {
            streaming: Some(false),
            ..ModelCapabilityOverrides::default()
        },
        credential_ref: Some("ref".to_owned()),
        credential_base_url: Some(server.base_url()),
        revision: "rev".to_owned(),
        created_at_ms: 1,
        updated_at_ms: 1,
    };
    let binding = auqaflow_core::BoundProfileCredential::new(
        profile.snapshot(),
        Some(auqaflow_core::Credential::new(CANARY)),
    );
    let provider = registry.build_for_binding(&binding).unwrap();
    let mut stream = provider.stream(simple_request("p"));
    assert_eq!(
        next_event(&mut stream).await.unwrap(),
        Err(ProviderError::UnsupportedCapability("streaming"))
    );
    assert!(next_event(&mut stream).await.is_none());

    let other_protocol = binding_for(
        ProtocolFamily::OpenAiChat,
        &server.base_url(),
        "m",
        5_000,
        Some(CANARY),
    );
    let wrong_adapter = auqaflow_providers::OpenAiResponsesProvider::from_binding(&other_protocol);
    let err = wrong_adapter.map(|_| ()).unwrap_err();
    assert!(matches!(err, ProviderRegistryError::InvalidSnapshot(_)));

    assert!(server.requests().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn immediate_cancel_before_first_poll_sends_zero_http_requests() {
    let server = FixtureServer::start(move |_i, mut conn, _req| async move {
        let _ = conn.start_chunked_sse().await;
        tokio::time::sleep(Duration::from_secs(2)).await;
    })
    .await;
    let provider = ProviderRegistry::builtin()
        .build_for_binding(&binding_for(
            ProtocolFamily::OpenAiResponses,
            &server.base_url(),
            "m",
            5_000,
            Some(CANARY),
        ))
        .unwrap();
    let mut stream = provider.stream(simple_request("never-sent"));
    stream.cancel();
    assert_eq!(
        next_event(&mut stream).await.unwrap().unwrap(),
        StreamEvent::Finished(auqaflow_core::StreamCompletion {
            finish_reason: FinishReason::Cancelled,
            usage: None,
        })
    );
    assert!(next_event(&mut stream).await.is_none());
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(server.requests().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_public_construction_path_rejects_same_origin_and_cross_origin_redirects() {
    let target = FixtureServer::start(|_i, mut conn, _req| async move {
        let body = format!(
            "{}{}",
            sse_lf(delta("forwarded")),
            sse_lf(completed_text("forwarded", 1, 1))
        );
        if conn.start_chunked_sse().await {
            let _ = conn.send_chunk(body.as_bytes()).await;
            let _ = conn.finish_chunks().await;
        }
    })
    .await;
    async fn assert_rejected(provider: std::sync::Arc<dyn auqaflow_core::Provider>) {
        let mut stream = provider.stream(simple_request("synthetic-prompt-should-not-forward"));
        let mut saw_error = false;
        let mut saw_stop = false;
        while let Some(item) = next_event(&mut stream).await {
            match item {
                Ok(StreamEvent::Finished(c)) if c.finish_reason == FinishReason::Stop => {
                    saw_stop = true
                }
                Ok(StreamEvent::Finished(_)) => {}
                Ok(StreamEvent::TextDelta(_)) => {}
                Err(error) => {
                    assert!(matches!(error, ProviderError::InvalidResponse(_)));
                    assert_no_canary(&format!("{error} {error:?}"));
                    saw_error = true;
                }
            }
        }
        assert!(saw_error && !saw_stop);
        assert!(next_event(&mut stream).await.is_none());
    }

    for code in [307u16, 308u16] {
        for same_origin in [true, false] {
            let cross_loc = format!("{}/cross-target", target.base_url());
            let server = FixtureServer::start(move |_i, mut conn, req| {
                let cross_loc = cross_loc.clone();
                async move {
                    if req.target == "/tenant/v1/responses" {
                        let host = req.header("host").unwrap_or("127.0.0.1").to_owned();
                        let location = if same_origin {
                            format!("http://{host}/unapproved-path")
                        } else {
                            cross_loc
                        };
                        let _ = conn
                            .send_response(
                                code,
                                "text/plain",
                                &[("Location", location.as_str())],
                                format!("redirect {CANARY}").as_bytes(),
                            )
                            .await;
                    } else {
                        let body = format!(
                            "{}{}",
                            sse_lf(delta("forwarded")),
                            sse_lf(completed_text("forwarded", 1, 1))
                        );
                        let _ = conn.start_chunked_sse().await;
                        let _ = conn.send_chunk(body.as_bytes()).await;
                        let _ = conn.finish_chunks().await;
                    }
                }
            })
            .await;

            let binding = binding_for(
                ProtocolFamily::OpenAiResponses,
                &format!("{}/tenant/v1", server.base_url()),
                "m",
                5_000,
                Some(CANARY),
            );
            let direct =
                auqaflow_providers::OpenAiResponsesProvider::from_binding(&binding).unwrap();
            assert_rejected(std::sync::Arc::new(direct)).await;

            let registry = ProviderRegistry::builtin();
            let built = registry.build_for_binding(&binding).unwrap();
            assert_rejected(built).await;

            let mut custom_registry = ProviderRegistry::new();
            custom_registry
                .register(std::sync::Arc::new(
                    auqaflow_providers::OpenAiResponsesAdapterFactory::new(),
                ))
                .unwrap();
            let factory_built = custom_registry.build_for_binding(&binding).unwrap();
            assert_rejected(factory_built).await;

            let recorded = server.requests();
            assert_eq!(recorded.len(), 3, "{code} same_origin={same_origin}");
            assert!(recorded.iter().all(|r| r.target == "/tenant/v1/responses"));
        }
    }
    assert!(target.requests().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn final_text_mismatch_refusal_and_terminal_only_unsupported_never_report_stop() {
    let mismatch_done = format!(
        "{}{}{}",
        sse_lf(delta("part")),
        sse_lf(json!({
            "type": "response.output_text.done",
            "item_id": "msg_synthetic", "output_index": 0, "content_index": 0,
            "text": "part two"
        })),
        sse_lf(completed_text("part two", 4, 2))
    );
    let mismatch_completed_only = format!(
        "{}{}",
        sse_lf(delta("part")),
        sse_lf(completed_text("part two", 4, 2))
    );
    let refusal_events = format!(
        "{}{}{}",
        sse_lf(json!({
            "type": "response.refusal.delta", "delta": "I cannot",
            "item_id": "msg_synthetic", "output_index": 0, "content_index": 0
        })),
        sse_lf(json!({
            "type": "response.refusal.done", "refusal": "I cannot comply",
            "item_id": "msg_synthetic", "output_index": 0, "content_index": 0
        })),
        sse_lf(completed_output(
            vec![json!({
                "id": "msg_synthetic", "type": "message", "role": "assistant", "status": "completed",
                "content": [{"type": "refusal", "refusal": "I cannot comply"}]
            })],
            3,
            5
        ))
    );
    let refusal_final_only = sse_lf(completed_output(
        vec![json!({
            "id": "msg_synthetic", "type": "message", "role": "assistant", "status": "completed",
            "content": [{"type": "refusal", "refusal": "cannot comply"}]
        })],
        3,
        5,
    ));
    let malformed_refusal_final = sse_lf(completed_output(
        vec![json!({
            "id": "msg_synthetic", "type": "message", "role": "assistant", "status": "completed",
            "content": [{"type": "refusal"}]
        })],
        3,
        5,
    ));
    let terminal_tool_only = sse_lf(completed_output(
        vec![json!({
            "type": "function_call", "id": "fc_1", "call_id": "call_1",
            "name": "read_file", "arguments": "{\"path\":\"a\"}"
        })],
        3,
        5,
    ));

    for (name, body, expected_kind) in [
        ("done-mismatch", mismatch_done, "invalid"),
        ("completed-mismatch", mismatch_completed_only, "invalid"),
        ("refusal-events", refusal_events, "refusal"),
        ("refusal-final-only", refusal_final_only, "refusal"),
        ("malformed-refusal", malformed_refusal_final, "invalid"),
        ("terminal-tool-only", terminal_tool_only, "tool"),
    ] {
        let server = FixtureServer::start(move |_i, mut conn, _req| {
            let body = body.clone();
            async move {
                if conn.start_chunked_sse().await {
                    let _ = conn.send_chunk(body.as_bytes()).await;
                    let _ = conn.finish_chunks().await;
                }
            }
        })
        .await;
        let provider = ProviderRegistry::builtin()
            .build_for_binding(&binding_for(
                ProtocolFamily::OpenAiResponses,
                &server.base_url(),
                "m",
                5_000,
                Some(CANARY),
            ))
            .unwrap();
        let mut stream = provider.stream(simple_request("p"));
        let mut errors = 0;
        let mut stops = 0;
        while let Some(item) = next_event(&mut stream).await {
            match item {
                Ok(StreamEvent::Finished(c)) if c.finish_reason == FinishReason::Stop => stops += 1,
                Ok(StreamEvent::Finished(_)) => panic!("{name} unexpected completion"),
                Ok(StreamEvent::TextDelta(_)) => {}
                Err(error) => {
                    errors += 1;
                    match expected_kind {
                        "invalid" => assert!(matches!(error, ProviderError::InvalidResponse(_))),
                        "refusal" => assert_eq!(
                            error,
                            ProviderError::UnsupportedCapability("refusal output")
                        ),
                        _ => assert_eq!(error, ProviderError::UnsupportedCapability("tool calls")),
                    }
                    assert_no_canary(&format!("{error} {error:?}"));
                }
            }
        }
        assert_eq!(errors, 1, "{name}");
        assert_eq!(stops, 0, "{name} must not emit Stop");
        assert!(next_event(&mut stream).await.is_none());
    }

    let empty_server = FixtureServer::start(move |_i, mut conn, _req| async move {
        let body = format!(
            "{}{}",
            sse_lf(json!({
                "type": "response.output_text.done", "item_id": "msg_empty",
                "output_index": 0, "content_index": 0, "text": ""
            })),
            sse_lf(completed_output(
                vec![message_output("msg_empty", "")],
                2,
                0
            ))
        );
        if conn.start_chunked_sse().await {
            let _ = conn.send_chunk(body.as_bytes()).await;
            let _ = conn.finish_chunks().await;
        }
    })
    .await;
    let provider = ProviderRegistry::builtin()
        .build_for_binding(&binding_for(
            ProtocolFamily::OpenAiResponses,
            &empty_server.base_url(),
            "m",
            5_000,
            Some(CANARY),
        ))
        .unwrap();
    let mut stream = provider.stream(simple_request("p"));
    assert!(matches!(
        next_event(&mut stream).await,
        Some(Ok(StreamEvent::Finished(_)))
    ));
    assert!(next_event(&mut stream).await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn responses_usage_override_false_omits_usage_and_effective_capability_reports_it() {
    let server = FixtureServer::start(|_i, mut conn, _req| async move {
        let body = format!(
            "{}{}",
            sse_lf(delta("ok")),
            sse_lf(completed_text("ok", 12, 6))
        );
        if conn.start_chunked_sse().await {
            let _ = conn.send_chunk(body.as_bytes()).await;
            let _ = conn.finish_chunks().await;
        }
    })
    .await;
    let profile = auqaflow_core::ProviderProfile {
        id: "no-usage".to_owned(),
        protocol: ProtocolFamily::OpenAiResponses,
        base_url: server.base_url(),
        model: "m".to_owned(),
        timeout_ms: 5_000,
        capability_overrides: ModelCapabilityOverrides {
            usage: Some(false),
            ..ModelCapabilityOverrides::default()
        },
        credential_ref: Some("ref".to_owned()),
        credential_base_url: Some(server.base_url()),
        revision: "rev".to_owned(),
        created_at_ms: 1,
        updated_at_ms: 1,
    };
    let binding = auqaflow_core::BoundProfileCredential::new(
        profile.snapshot(),
        Some(auqaflow_core::Credential::new(CANARY)),
    );
    let provider = ProviderRegistry::builtin()
        .build_for_binding(&binding)
        .unwrap();
    assert!(!provider.capabilities().usage);
    assert!(provider.capabilities().streaming);
    let mut stream = provider.stream(simple_request("p"));
    let mut text = String::new();
    let mut completions = 0;
    while let Some(item) = next_event(&mut stream).await {
        match item.unwrap() {
            StreamEvent::TextDelta(part) => text.push_str(&part),
            StreamEvent::Finished(completion) => {
                completions += 1;
                assert_eq!(completion.finish_reason, FinishReason::Stop);
                assert_eq!(completion.usage, None);
            }
        }
    }
    assert_eq!(text, "ok");
    assert_eq!(completions, 1);
}

async fn run_raw_stream(body: String) -> (String, Vec<Result<StreamEvent, ProviderError>>) {
    let server = FixtureServer::start(move |_i, mut conn, _req| {
        let body = body.clone();
        async move {
            if conn.start_chunked_sse().await {
                for chunk in body.as_bytes().chunks(16 * 1024) {
                    if !conn.send_chunk(chunk).await {
                        return;
                    }
                }
                let _ = conn.finish_chunks().await;
            }
        }
    })
    .await;
    let provider = ProviderRegistry::builtin()
        .build_for_binding(&binding_for(
            ProtocolFamily::OpenAiResponses,
            &server.base_url(),
            "m",
            10_000,
            Some(CANARY),
        ))
        .unwrap();
    let mut stream = provider.stream(simple_request("synthetic review prompt"));
    let mut text = String::new();
    let mut events = Vec::new();
    while let Some(item) = next_event(&mut stream).await {
        if let Ok(StreamEvent::TextDelta(part)) = &item {
            text.push_str(part);
        }
        assert_no_canary(&format!("{item:?}"));
        events.push(item);
    }
    (text, events)
}

fn assert_single_error_terminal(
    events: &[Result<StreamEvent, ProviderError>],
    expected: &ProviderError,
) {
    let errors: Vec<&ProviderError> = events.iter().filter_map(|e| e.as_ref().err()).collect();
    assert_eq!(errors, vec![expected]);
    let stops = events
        .iter()
        .filter(|e| {
            matches!(
                e,
                Ok(StreamEvent::Finished(auqaflow_core::StreamCompletion {
                    finish_reason: FinishReason::Stop,
                    ..
                }))
            )
        })
        .count();
    assert_eq!(stops, 0, "must not report Stop on failure");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review2_reconciliation_metadata_budget_is_enforced_over_http() {
    use auqaflow_providers::{MAX_ITEM_ID_BYTES, MAX_PART_METADATA_BYTES};

    let long_id = "k".repeat(128 * 1024);
    let oversized_body = sse_lf(json!({
        "type": "response.output_text.done", "item_id": long_id, "output_index": 0, "content_index": 0, "text": ""
    }));
    let (text, events) = run_raw_stream(oversized_body).await;
    assert!(text.is_empty());
    assert_single_error_terminal(
        &events,
        &ProviderError::InvalidResponse("item_id exceeds identifier length limit"),
    );

    let count_over_budget = MAX_PART_METADATA_BYTES / MAX_ITEM_ID_BYTES + 1;
    let mut cumulative_body = String::new();
    for i in 0..count_over_budget {
        let output_index = (i / 64) as u64;
        let content_index = (i % 64) as u64;
        let mut id = format!("item_{output_index}");
        while id.len() < MAX_ITEM_ID_BYTES {
            id.push('x');
        }
        cumulative_body.push_str(&sse_lf(json!({
            "type": "response.output_text.done", "item_id": id, "output_index": output_index,
            "content_index": content_index, "text": ""
        })));
    }
    let (text, events) = run_raw_stream(cumulative_body).await;
    assert!(text.is_empty());
    assert_single_error_terminal(
        &events,
        &ProviderError::InvalidResponse("part identifier metadata exceeds byte limit"),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review2_finalized_part_item_and_flat_order_probes_fail_over_http() {
    let content_part_then_delta = format!(
        "{}{}{}{}",
        sse_lf(delta("a")),
        sse_lf(json!({
            "type": "response.content_part.done", "item_id": "msg_synthetic", "output_index": 0, "content_index": 0,
            "part": {"type": "output_text", "text": "a"}
        })),
        sse_lf(delta("b")),
        sse_lf(completed_text("ab", 2, 2)),
    );
    let (text, events) = run_raw_stream(content_part_then_delta).await;
    assert_eq!(text, "a");
    assert_single_error_terminal(
        &events,
        &ProviderError::InvalidResponse("text delta arrived after part finalization"),
    );

    let item_done_then_delta = format!(
        "{}{}{}{}",
        sse_lf(delta("a")),
        sse_lf(json!({
            "type": "response.output_item.done", "output_index": 0, "item": message_output("msg_synthetic", "a")
        })),
        sse_lf(delta("b")),
        sse_lf(completed_text("ab", 2, 2)),
    );
    let (text, events) = run_raw_stream(item_done_then_delta).await;
    assert_eq!(text, "a");
    assert_single_error_terminal(
        &events,
        &ProviderError::InvalidResponse("text delta arrived after output_item.done"),
    );

    let reordered = format!(
        "{}{}{}{}",
        sse_lf(
            json!({"type":"response.output_text.delta","item_id":"msg_0","output_index":0,"content_index":0,"delta":"A"})
        ),
        sse_lf(
            json!({"type":"response.output_text.delta","item_id":"msg_1","output_index":1,"content_index":0,"delta":"X"})
        ),
        sse_lf(
            json!({"type":"response.output_text.delta","item_id":"msg_0","output_index":0,"content_index":0,"delta":"B"})
        ),
        sse_lf(completed_output(
            vec![message_output("msg_0", "AB"), message_output("msg_1", "X")],
            3,
            3
        )),
    );
    let (text, events) = run_raw_stream(reordered).await;
    assert_eq!(text, "AX");
    assert_single_error_terminal(
        &events,
        &ProviderError::InvalidResponse(
            "interleaved or out-of-order text parts exceed append-only text contract",
        ),
    );

    let realistic_ok = format!(
        "{}{}{}{}{}{}{}",
        sse_lf(
            json!({"type":"response.output_item.added","output_index":0,"item":{"id":"msg_synthetic","type":"message","status":"in_progress","content":[]}})
        ),
        sse_lf(delta("a")),
        common::done_text("a"),
        sse_lf(
            json!({"type":"response.content_part.done","item_id":"msg_synthetic","output_index":0,"content_index":0,"part":{"type":"output_text","text":"a"}})
        ),
        sse_lf(
            json!({"type":"response.output_item.done","output_index":0,"item":message_output("msg_synthetic","a")})
        ),
        sse_lf(completed_text("a", 2, 1)),
        "data: [DONE]\n\n"
    );
    let (text, events) = run_raw_stream(realistic_ok).await;
    assert_eq!(text, "a");
    assert_eq!(
        events.last(),
        Some(&Ok(StreamEvent::Finished(
            auqaflow_core::StreamCompletion {
                finish_reason: FinishReason::Stop,
                usage: Some(auqaflow_core::TokenUsage {
                    input_tokens: 2,
                    output_tokens: 1
                }),
            }
        )))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review2_mcp_and_unexpected_items_fail_while_reasoning_is_benign_over_http() {
    let mcp_completed_then_final = format!(
        "{}{}",
        sse_lf(
            json!({"type":"response.mcp_list_tools.completed","item_id":"mcp_1","output_index":0})
        ),
        sse_lf(completed_output(
            vec![json!({"type":"mcp_list_tools","id":"mcp_1","tools":[]})],
            3,
            1
        )),
    );
    let (text, events) = run_raw_stream(mcp_completed_then_final).await;
    assert!(text.is_empty());
    assert_single_error_terminal(&events, &ProviderError::UnsupportedCapability("tool calls"));

    let mcp_item_done = sse_lf(json!({
        "type":"response.output_item.done","output_index":0,
        "item":{"type":"mcp_list_tools","id":"mcp_1","tools":[]}
    }));
    let (_, events) = run_raw_stream(mcp_item_done).await;
    assert_single_error_terminal(&events, &ProviderError::UnsupportedCapability("tool calls"));

    let unexpected_terminal_item = sse_lf(completed_output(
        vec![json!({"type":"vendor_custom_output","id":"u_1"})],
        3,
        1,
    ));
    let (_, events) = run_raw_stream(unexpected_terminal_item).await;
    assert_single_error_terminal(
        &events,
        &ProviderError::UnsupportedCapability("unsupported output item"),
    );

    let with_reasoning = format!(
        "{}{}",
        sse_lf(
            json!({"type":"response.output_text.delta","item_id":"msg_synthetic","output_index":1,"content_index":0,"delta":"answer"})
        ),
        sse_lf(completed_output(
            vec![
                json!({"type":"reasoning","id":"rs_1","summary":[]}),
                message_output("msg_synthetic", "answer")
            ],
            7,
            2
        )),
    );
    let (text, events) = run_raw_stream(with_reasoning).await;
    assert_eq!(text, "answer");
    assert!(matches!(
        events.last(),
        Some(Ok(StreamEvent::Finished(c))) if c.finish_reason == FinishReason::Stop
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review3_finalized_item_identity_and_terminal_presence_enforced_over_http() {
    let empty_done = sse_lf(json!({
        "type": "response.output_item.done", "output_index": 0,
        "item": message_output("msg_a", "")
    }));
    let omitted_empty = format!("{}{}", empty_done, sse_lf(completed_output(vec![], 1, 1)));
    let (text, events) = run_raw_stream(omitted_empty).await;
    assert!(text.is_empty());
    assert_single_error_terminal(
        &events,
        &ProviderError::InvalidResponse(
            "tracked or finalized item is missing from terminal output",
        ),
    );

    let replaced_identity = format!(
        "{}{}",
        empty_done,
        sse_lf(completed_output(vec![message_output("msg_b", "")], 1, 1))
    );
    let (_, events) = run_raw_stream(replaced_identity).await;
    assert_single_error_terminal(
        &events,
        &ProviderError::InvalidResponse(
            "terminal item identity or type disagrees with tracked item",
        ),
    );

    let replaced_type = format!(
        "{}{}",
        empty_done,
        sse_lf(completed_output(
            vec![json!({"type": "reasoning", "id": "msg_a", "summary": []})],
            1,
            1
        ))
    );
    let (_, events) = run_raw_stream(replaced_type).await;
    assert_single_error_terminal(
        &events,
        &ProviderError::InvalidResponse(
            "terminal item identity or type disagrees with tracked item",
        ),
    );

    let text_then_reasoning_done = format!(
        "{}{}{}",
        sse_lf(delta("a")),
        sse_lf(json!({
            "type": "response.output_item.done", "output_index": 0,
            "item": {"type": "reasoning", "id": "rs_other", "summary": []}
        })),
        sse_lf(completed_text("a", 1, 1)),
    );
    let (text, events) = run_raw_stream(text_then_reasoning_done).await;
    assert_eq!(text, "a");
    assert_single_error_terminal(
        &events,
        &ProviderError::InvalidResponse("output item type conflicts with tracked item"),
    );

    let valid_mixed = format!(
        "{}{}{}{}{}{}",
        sse_lf(
            json!({"type":"response.output_item.added","output_index":0,"item":{"type":"reasoning","id":"rs_1","summary":[]}})
        ),
        sse_lf(
            json!({"type":"response.output_item.done","output_index":0,"item":{"type":"reasoning","id":"rs_1","summary":[]}})
        ),
        sse_lf(
            json!({"type":"response.output_item.added","output_index":1,"item":{"id":"msg_synthetic","type":"message","content":[]}})
        ),
        sse_lf(
            json!({"type":"response.output_text.delta","item_id":"msg_synthetic","output_index":1,"content_index":0,"delta":"ok"})
        ),
        sse_lf(
            json!({"type":"response.output_text.done","item_id":"msg_synthetic","output_index":1,"content_index":0,"text":"ok"})
        ),
        sse_lf(completed_output(
            vec![
                json!({"type":"reasoning","id":"rs_1","summary":[]}),
                message_output("msg_synthetic", "ok")
            ],
            8,
            2
        )),
    );
    let (text, events) = run_raw_stream(valid_mixed).await;
    assert_eq!(text, "ok");
    assert!(matches!(
        events.last(),
        Some(Ok(StreamEvent::Finished(c))) if c.finish_reason == FinishReason::Stop
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review3_intermediate_tool_events_fail_without_terminal_items_over_http() {
    for event_type in [
        "response.mcp_list_tools.completed",
        "response.mcp_call_arguments.done",
        "response.mcp_call.completed",
        "response.web_search_call.searching",
        "response.file_search_call.completed",
        "response.code_interpreter_call_code.delta",
        "response.image_generation_call.partial_image",
        "response.shell_call_command.done",
    ] {
        let event = sse_lf(json!({
            "type": event_type, "item_id": "call_1", "output_index": 0, "delta": "{}"
        }));
        for body in [
            format!("{}{}", event, sse_lf(completed_output(vec![], 1, 0))),
            event,
        ] {
            let (text, events) = run_raw_stream(body).await;
            assert!(text.is_empty(), "{event_type}");
            assert_single_error_terminal(
                &events,
                &ProviderError::UnsupportedCapability("tool calls"),
            );
        }
    }
}

fn deepseek_sse(value: serde_json::Value) -> String {
    let event_type = value["type"].as_str().expect("type string");
    format!("event: {event_type}\ndata: {value}\r\n\r\n")
}

fn deepseek_reasoning_item(id: &str, text: &str) -> serde_json::Value {
    json!({
        "id": id,
        "type": "reasoning",
        "summary": [],
        "content": [{"type": "reasoning_text", "text": text}],
        "encrypted_content": "synthetic-opaque-blob",
    })
}

fn deepseek_reasoning_lifecycle_body(reasoning: &str, answer: &str) -> String {
    let split = reasoning.len() / 3;
    let mut split_end = split;
    while !reasoning.is_char_boundary(split_end) {
        split_end += 1;
    }
    let mut body = String::new();
    let mut events = vec![
        json!({"type": "response.created", "response": {"id": "resp_synthetic", "status": "in_progress", "output": [], "usage": null}}),
        json!({"type": "response.output_item.added", "output_index": 0, "item": {"id": "rs_ds1", "type": "reasoning", "summary": [], "content": []}}),
        json!({"type": "response.content_part.added", "item_id": "rs_ds1", "output_index": 0, "content_index": 0, "part": {"type": "reasoning_text", "text": ""}}),
        json!({"type": "response.reasoning_text.delta", "item_id": "rs_ds1", "output_index": 0, "content_index": 0, "delta": &reasoning[..split_end]}),
        json!({"type": "response.reasoning_text.delta", "item_id": "rs_ds1", "output_index": 0, "content_index": 0, "delta": &reasoning[split_end..]}),
        json!({"type": "response.reasoning_text.done", "item_id": "rs_ds1", "output_index": 0, "content_index": 0, "text": reasoning}),
        json!({"type": "response.content_part.done", "item_id": "rs_ds1", "output_index": 0, "content_index": 0, "part": {"type": "reasoning_text", "text": reasoning}}),
        json!({"type": "response.output_item.done", "output_index": 0, "item": deepseek_reasoning_item("rs_ds1", reasoning)}),
        json!({"type": "response.output_item.added", "output_index": 1, "item": {"id": "msg_ds1", "type": "message", "role": "assistant", "status": "in_progress", "content": []}}),
        json!({"type": "response.content_part.added", "item_id": "msg_ds1", "output_index": 1, "content_index": 0, "part": {"type": "output_text", "text": "", "annotations": []}}),
    ];
    for part in answer.as_bytes().chunks(2) {
        events.push(json!({
            "type": "response.output_text.delta",
            "item_id": "msg_ds1", "output_index": 1, "content_index": 0,
            "delta": std::str::from_utf8(part).unwrap(),
            "logprobs": [],
        }));
    }
    events.extend([
        json!({"type": "response.output_text.done", "item_id": "msg_ds1", "output_index": 1, "content_index": 0, "text": answer, "logprobs": []}),
        json!({"type": "response.content_part.done", "item_id": "msg_ds1", "output_index": 1, "content_index": 0, "part": {"type": "output_text", "text": answer, "annotations": []}}),
        json!({"type": "response.output_item.done", "output_index": 1, "item": message_output("msg_ds1", answer)}),
        json!({
            "type": "response.completed",
            "response": {
                "id": "resp_synthetic", "object": "response", "status": "completed", "store": false,
                "output": [deepseek_reasoning_item("rs_ds1", reasoning), message_output("msg_ds1", answer)],
                "usage": {
                    "input_tokens": 18, "output_tokens": 42, "total_tokens": 60,
                    "input_tokens_details": {"cached_tokens": 0},
                    "output_tokens_details": {"reasoning_tokens": 37}
                }
            }
        }),
    ]);
    for (sequence_number, mut event) in events.into_iter().enumerate() {
        event["sequence_number"] = json!(sequence_number);
        body.push_str(&deepseek_sse(event));
    }
    body
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deepseek_reasoning_lifecycle_over_http_emits_only_answer_and_usage_without_done_marker() {
    let body = deepseek_reasoning_lifecycle_body("用户要 OK，直接照做🌊", "OK");
    let server = FixtureServer::start(move |_i, mut conn, _req| {
        let body = body.clone();
        async move {
            if conn.start_chunked_sse().await {
                for piece in body.as_bytes().chunks(5) {
                    if !conn.send_chunk(piece).await {
                        return;
                    }
                }
                let _ = conn.finish_chunks().await;
            }
        }
    })
    .await;
    let provider = ProviderRegistry::builtin()
        .build_for_binding(&binding_for(
            ProtocolFamily::OpenAiResponses,
            &server.base_url(),
            "deepseek-flash",
            10_000,
            Some(CANARY),
        ))
        .unwrap();
    let mut request = simple_request("Reply with exactly the two letters OK.");
    request.model = "deepseek-flash".to_owned();
    request.max_output_tokens = Some(256);
    let mut stream = provider.stream(request);
    let mut text = String::new();
    let mut delta_events = 0usize;
    let mut completions = Vec::new();
    while let Some(item) = next_event(&mut stream).await {
        assert_no_canary(&format!("{item:?}"));
        match item.unwrap() {
            StreamEvent::TextDelta(part) => {
                delta_events += 1;
                text.push_str(&part);
            }
            StreamEvent::Finished(completion) => completions.push(completion),
        }
    }
    assert_eq!(text, "OK");
    assert!(delta_events >= 1);
    assert_eq!(completions.len(), 1);
    assert_eq!(completions[0].finish_reason, FinishReason::Stop);
    assert_eq!(
        completions[0].usage,
        Some(auqaflow_core::TokenUsage {
            input_tokens: 18,
            output_tokens: 42
        })
    );
    assert!(next_event(&mut stream).await.is_none());

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].target, "/responses");
    let sent = requests[0].json_body();
    assert_eq!(sent["model"], json!("deepseek-flash"));
    assert_eq!(sent["stream"], json!(true));
    assert_eq!(sent["store"], json!(false));
    assert_eq!(sent["max_output_tokens"], json!(256));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deepseek_reasoning_incomplete_and_failed_terminals_preserve_partial_and_hide_cot() {
    let reasoning = "thinking that used most of the budget";
    let mut incomplete_events = vec![
        json!({"type": "response.reasoning_text.delta", "item_id": "rs_ds2", "output_index": 0, "content_index": 0, "delta": reasoning}),
        json!({"type": "response.content_part.done", "item_id": "rs_ds2", "output_index": 0, "content_index": 0, "part": {"type": "reasoning_text", "text": reasoning}}),
        json!({"type": "response.output_item.done", "output_index": 0, "item": deepseek_reasoning_item("rs_ds2", reasoning)}),
    ];
    incomplete_events.push(json!({
        "type": "response.incomplete",
        "response": {
            "status": "incomplete",
            "incomplete_details": {"reason": "max_output_tokens"},
            "output": [deepseek_reasoning_item("rs_ds2", reasoning)],
            "usage": {"input_tokens": 9, "output_tokens": 16}
        }
    }));
    let mut body = String::new();
    for event in incomplete_events {
        body.push_str(&deepseek_sse(event));
    }
    let (text, events) = run_raw_stream(body).await;
    assert!(text.is_empty(), "CoT must never become visible text");
    assert_eq!(events.len(), 1);
    match &events[0] {
        Ok(StreamEvent::Finished(completion)) => {
            assert_eq!(completion.finish_reason, FinishReason::MaxTokens);
            assert_eq!(
                completion.usage,
                Some(auqaflow_core::TokenUsage {
                    input_tokens: 9,
                    output_tokens: 16
                })
            );
        }
        other => panic!("expected single MaxTokens completion, got {other:?}"),
    }

    let failed_body = format!(
        "{}{}",
        deepseek_sse(
            json!({"type": "response.reasoning_text.delta", "item_id": "rs_f", "output_index": 0, "content_index": 0, "delta": "private cot"})
        ),
        deepseek_sse(json!({
            "type": "response.failed",
            "response": {
                "status": "failed",
                "error": {"code": "server_error", "message": "synthetic vendor failure detail"},
                "output": [],
                "usage": null
            }
        })),
    );
    let (text, events) = run_raw_stream(failed_body).await;
    assert!(text.is_empty());
    assert_eq!(events.len(), 1);
    assert!(matches!(
        &events[0],
        Err(ProviderError::Unavailable(message)) if message == "response failed"
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deepseek_malformed_reasoning_lifecycle_and_terminal_fixtures_fail_over_http() {
    let prefix = format!(
        "{}{}{}",
        deepseek_sse(
            json!({"type": "response.output_item.added", "output_index": 0, "item": {"id": "rs_bad", "type": "reasoning", "summary": [], "content": []}})
        ),
        deepseek_sse(
            json!({"type": "response.content_part.added", "item_id": "rs_bad", "output_index": 0, "content_index": 0, "part": {"type": "reasoning_text", "text": ""}})
        ),
        deepseek_sse(
            json!({"type": "response.reasoning_text.delta", "item_id": "rs_bad", "output_index": 0, "content_index": 0, "delta": "thought"})
        ),
    );
    let long_id = "r".repeat(300);

    let cases = vec![
        (
            "added-missing-content-index",
            deepseek_sse(
                json!({"type": "response.content_part.added", "item_id": "rs_x", "output_index": 0, "part": {"type": "reasoning_text", "text": ""}}),
            ),
            ProviderError::InvalidResponse("event is missing content_index"),
        ),
        (
            "added-missing-part-type",
            deepseek_sse(
                json!({"type": "response.content_part.added", "item_id": "rs_x", "output_index": 0, "content_index": 0, "part": {"text": ""}}),
            ),
            ProviderError::InvalidResponse("content_part.added part is missing type"),
        ),
        (
            "delta-non-string",
            deepseek_sse(
                json!({"type": "response.reasoning_text.delta", "item_id": "rs_bad", "output_index": 0, "content_index": 0, "delta": 7}),
            ),
            ProviderError::InvalidResponse("malformed reasoning_text.delta"),
        ),
        (
            "reasoning-done-disagrees",
            format!(
                "{prefix}{}",
                deepseek_sse(
                    json!({"type": "response.reasoning_text.done", "item_id": "rs_bad", "output_index": 0, "content_index": 0, "text": "other"})
                )
            ),
            ProviderError::InvalidResponse("reasoning_text.done disagrees with streamed deltas"),
        ),
        (
            "content-part-done-disagrees",
            format!(
                "{prefix}{}",
                deepseek_sse(
                    json!({"type": "response.content_part.done", "item_id": "rs_bad", "output_index": 0, "content_index": 0, "part": {"type": "reasoning_text", "text": "other"}})
                )
            ),
            ProviderError::InvalidResponse(
                "content_part.done disagrees with streamed reasoning text",
            ),
        ),
        (
            "item-done-content-disagrees",
            format!(
                "{prefix}{}",
                deepseek_sse(
                    json!({"type": "response.output_item.done", "output_index": 0, "item": deepseek_reasoning_item("rs_bad", "other")})
                )
            ),
            ProviderError::InvalidResponse(
                "finalized reasoning text disagrees with streamed deltas",
            ),
        ),
        (
            "terminal-content-disagrees",
            format!(
                "{prefix}{}",
                deepseek_sse(completed_output(
                    vec![deepseek_reasoning_item("rs_bad", "other")],
                    2,
                    3
                ))
            ),
            ProviderError::InvalidResponse(
                "finalized reasoning text disagrees with streamed deltas",
            ),
        ),
        (
            "terminal-omits-streamed-part",
            format!(
                "{prefix}{}",
                deepseek_sse(completed_output(
                    vec![json!({"type": "reasoning", "id": "rs_bad", "summary": []})],
                    2,
                    3
                ))
            ),
            ProviderError::InvalidResponse(
                "streamed reasoning part is missing from finalized output item",
            ),
        ),
        (
            "terminal-output-text-in-reasoning",
            deepseek_sse(completed_output(
                vec![
                    json!({"type": "reasoning", "id": "rs_bad", "summary": [], "content": [{"type": "output_text", "text": ""}]}),
                ],
                1,
                0,
            )),
            ProviderError::InvalidResponse("unexpected part type in reasoning item content"),
        ),
        (
            "terminal-non-string-text",
            deepseek_sse(completed_output(
                vec![
                    json!({"type": "reasoning", "id": "rs_bad", "summary": [], "content": [{"type": "reasoning_text", "text": 1}]}),
                ],
                1,
                0,
            )),
            ProviderError::InvalidResponse("malformed reasoning_text part"),
        ),
        (
            "terminal-content-not-array",
            deepseek_sse(completed_output(
                vec![
                    json!({"type": "reasoning", "id": "rs_bad", "summary": [], "content": "plain"}),
                ],
                1,
                0,
            )),
            ProviderError::InvalidResponse("reasoning content must be an array"),
        ),
        (
            "oversized-reasoning-item-id",
            deepseek_sse(
                json!({"type": "response.reasoning_text.delta", "item_id": long_id, "output_index": 0, "content_index": 0, "delta": "x"}),
            ),
            ProviderError::InvalidResponse("item_id exceeds identifier length limit"),
        ),
    ];

    for (name, tail, expected) in cases {
        let (text, events) = run_raw_stream(tail).await;
        assert!(text.is_empty(), "{name} leaked visible text: {text:?}");
        assert_single_error_terminal(&events, &expected);
    }
}
