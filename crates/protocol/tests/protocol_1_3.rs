use auqaflow_protocol::{
    CAP_RUN_STREAM, InitializeResult, PROTOCOL_VERSION_1_0, PROTOCOL_VERSION_1_1,
    PROTOCOL_VERSION_1_2, PROTOCOL_VERSION_1_3, ProtocolLimits, ProtocolSession, ProtocolVersion,
    RequestId, RpcRequest, RunInfo, RunSelectionInfo, RunStateWire, RunStreamStartParams,
    TokenUsageInfo, generate_artifacts,
};
use serde_json::{Value, json};

fn server_identity() -> auqaflow_protocol::ServerIdentity {
    auqaflow_protocol::ServerIdentity {
        daemon_version: "0.1.0".to_owned(),
        instance_id: "inst".to_owned(),
        process_id: 1234,
        limits: ProtocolLimits {
            max_frame_bytes: auqaflow_protocol::MAX_FRAME_BYTES,
            incomplete_frame_timeout_ms: 5000,
        },
        store_identity: Some("store-identity-test".to_owned()),
    }
}

fn negotiate(version: ProtocolVersion, caps: Option<Value>) -> (ProtocolSession, InitializeResult) {
    let mut session = ProtocolSession::new();
    let mut params = json!({
        "protocol_version": version,
        "client_name": "test-client",
    });
    if let Some(c) = caps {
        params["capabilities"] = c;
    }
    let response = session.handle_request(
        &RpcRequest::new(RequestId::Number(1), "initialize", Some(params)),
        &server_identity(),
        auqaflow_protocol::HealthSnapshot::default(),
    );
    let result: InitializeResult = serde_json::from_value(response.result.unwrap()).unwrap();
    (session, result)
}

#[test]
fn minor_versions_gate_run_stream_capability_and_methods() {
    let (s10, i10) = negotiate(PROTOCOL_VERSION_1_0, None);
    assert_eq!(i10.capabilities, vec!["health"]);
    assert!(!s10.supports_v13_methods());

    let (s11, i11) = negotiate(PROTOCOL_VERSION_1_1, None);
    assert_eq!(
        i11.capabilities,
        vec!["health", "workspace", "session", "run", "events"]
    );
    assert!(!s11.supports_v13_methods());

    let (s12, i12) = negotiate(PROTOCOL_VERSION_1_2, None);
    assert!(!i12.capabilities.iter().any(|c| c == CAP_RUN_STREAM));
    assert_eq!(i12.capabilities.len(), 7);
    assert!(s12.supports_v12_methods() && !s12.supports_v13_methods());
    assert!(!s12.supports_capability(CAP_RUN_STREAM));

    let (s13, i13) = negotiate(PROTOCOL_VERSION_1_3, None);
    assert!(i13.capabilities.iter().any(|c| c == CAP_RUN_STREAM));
    assert_eq!(i13.capabilities.len(), 8);
    assert!(s13.supports_v13_methods() && s13.supports_capability(CAP_RUN_STREAM));

    let (s_future, i_future) = negotiate(ProtocolVersion::new(1, 99), None);
    assert_eq!(
        i_future.protocol_version,
        auqaflow_protocol::PROTOCOL_VERSION_1_4
    );
    assert!(s_future.supports_v13_methods() && s_future.supports_v14_methods());
    assert!(s_future.supports_capability(auqaflow_protocol::CAP_CHAT));
    assert!(!s13.supports_capability(auqaflow_protocol::CAP_CHAT));
    assert_eq!(i13.protocol_version, PROTOCOL_VERSION_1_3);

    let (s_subset, i_subset) = negotiate(PROTOCOL_VERSION_1_3, Some(json!(["run", "events"])));
    assert_eq!(i_subset.capabilities, vec!["run", "events"]);
    assert!(!s_subset.supports_capability(CAP_RUN_STREAM));
}

fn legacy_run() -> RunInfo {
    RunInfo {
        run_id: "run_1".to_owned(),
        session_id: "ses_1".to_owned(),
        request_key: "k1".to_owned(),
        prompt: "hello".to_owned(),
        state: RunStateWire::Succeeded,
        stop_reason: Some("completed".to_owned()),
        result_text: Some("mock: hello".to_owned()),
        created_at_ms: 1,
        started_at_ms: Some(2),
        finished_at_ms: Some(3),
        last_event_seq: 3,
        selection: None,
        finish_reason: None,
        usage: None,
        output_bytes: None,
        message_status: None,
    }
}

#[test]
fn legacy_run_and_event_wire_shapes_are_unchanged_when_fields_absent() {
    let serialized = serde_json::to_value(legacy_run()).unwrap();
    let obj = serialized.as_object().unwrap();
    let keys: std::collections::BTreeSet<&str> = obj.keys().map(String::as_str).collect();
    let expected: std::collections::BTreeSet<&str> = [
        "run_id",
        "session_id",
        "request_key",
        "prompt",
        "state",
        "stop_reason",
        "result_text",
        "created_at_ms",
        "started_at_ms",
        "finished_at_ms",
        "last_event_seq",
    ]
    .into_iter()
    .collect();
    assert_eq!(keys, expected);

    let parsed: RunInfo = serde_json::from_value(serialized).unwrap();
    assert_eq!(parsed, legacy_run());

    let event = auqaflow_protocol::EventInfo {
        run_id: "run_1".to_owned(),
        seq: 2,
        event_type: "run.progress".to_owned(),
        state: RunStateWire::Running,
        created_at_ms: 5,
        message_role: None,
        message_content: None,
        detail: Some("step 1/4".to_owned()),
        byte_offset: None,
    };
    let ev_json = serde_json::to_value(&event).unwrap();
    assert!(ev_json.get("byte_offset").is_none());
    assert_eq!(
        serde_json::from_value::<auqaflow_protocol::EventInfo>(ev_json).unwrap(),
        event
    );

    let mut enriched = legacy_run();
    enriched.selection = Some(RunSelectionInfo {
        profile_id: "p1".to_owned(),
        protocol: "openai-responses".to_owned(),
        model: "bound-model".to_owned(),
        base_url: "https://api.example.com/v1".to_owned(),
    });
    enriched.finish_reason = Some("stop".to_owned());
    enriched.usage = Some(TokenUsageInfo {
        input_tokens: 3,
        output_tokens: 4,
    });
    enriched.output_bytes = Some(9);
    let enriched_json = serde_json::to_value(&enriched).unwrap();
    assert!(enriched_json.get("selection").is_some());
    assert!(enriched_json.get("usage").is_some());
    assert_eq!(
        serde_json::from_value::<RunInfo>(enriched_json).unwrap(),
        enriched
    );
}

#[test]
fn run_stream_params_reject_unknown_fields_and_artifacts_include_methods() {
    let bad = json!({
        "session_id": "ses_1",
        "request_key": "k",
        "prompt": "p",
        "profile_id": "prof",
        "expected_base_url": "https://api.example.com",
        "expected_profile_revision": "rev",
        "expected_store_identity": "store",
        "api_key": "should-be-rejected"
    });
    assert!(serde_json::from_value::<RunStreamStartParams>(bad).is_err());

    let params = RunStreamStartParams {
        session_id: "ses_1".to_owned(),
        request_key: "k".to_owned(),
        prompt: "p".to_owned(),
        profile_id: "prof".to_owned(),
        expected_base_url: "https://api.example.com".to_owned(),
        expected_profile_revision: "rev".to_owned(),
        expected_store_identity: "store".to_owned(),
        max_output_tokens: Some(64),
    };
    assert_eq!(params.max_output_tokens, Some(64));

    let artifacts = generate_artifacts();
    let schema: Value = serde_json::from_str(&artifacts.schema_json).unwrap();
    assert!(schema["methods"]["run.stream_start"].is_object());
    assert!(schema["methods"]["run.output"].is_object());
    assert!(schema["$defs"]["RunStreamStartParams"].is_object());
    assert!(schema["$defs"]["RunSelectionInfo"].is_object());
    assert!(artifacts.typescript.contains("RunStreamStartParams"));
    assert!(artifacts.typescript.contains("run.stream_start"));
}
