use auqaflow_protocol::{
    CAP_CHAT, CAP_RUN_STREAM, ChatContextPreviewParams, ChatHistoryParams, ChatTurnLookupParams,
    ChatTurnStartParams, HistoryConsentParams, InitializeResult, METHOD_NOT_FOUND,
    PROTOCOL_VERSION_1_3, PROTOCOL_VERSION_1_4, ProtocolLimits, ProtocolSession, ProtocolVersion,
    RequestId, RpcRequest, generate_artifacts,
};
use serde_json::{Value, json};

fn negotiate(version: ProtocolVersion, caps: Option<Value>) -> (ProtocolSession, InitializeResult) {
    let identity = auqaflow_protocol::ServerIdentity {
        daemon_version: "0.1.0".to_owned(),
        instance_id: "inst14".to_owned(),
        process_id: 4321,
        limits: ProtocolLimits {
            max_frame_bytes: auqaflow_protocol::MAX_FRAME_BYTES,
            incomplete_frame_timeout_ms: 5000,
        },
        store_identity: Some("store-14".to_owned()),
    };
    let mut session = ProtocolSession::new();
    let mut params = json!({
        "protocol_version": version,
        "client_name": "test-14-client",
    });
    if let Some(c) = caps {
        params["capabilities"] = c;
    }
    let resp = session.handle_request(
        &RpcRequest::new(RequestId::Number(1), "initialize", Some(params)),
        &identity,
        Default::default(),
    );
    let result: InitializeResult = serde_json::from_value(resp.result.unwrap()).unwrap();
    (session, result)
}

#[test]
fn protocol_1_4_gates_chat_capability_and_methods() {
    let (s13, i13) = negotiate(PROTOCOL_VERSION_1_3, None);
    assert_eq!(i13.capabilities.len(), 8);
    assert!(!i13.capabilities.iter().any(|c| c == CAP_CHAT));
    assert!(i13.capabilities.iter().any(|c| c == CAP_RUN_STREAM));
    assert!(s13.supports_v13_methods() && !s13.supports_v14_methods());

    let (s14, i14) = negotiate(PROTOCOL_VERSION_1_4, None);
    assert_eq!(i14.protocol_version, PROTOCOL_VERSION_1_4);
    assert_eq!(i14.capabilities.len(), 9);
    assert!(i14.capabilities.iter().any(|c| c == CAP_CHAT));
    assert!(s14.supports_v14_methods() && s14.supports_capability(CAP_CHAT));

    let (_, i_future) = negotiate(ProtocolVersion::new(1, 42), None);
    assert_eq!(i_future.protocol_version, PROTOCOL_VERSION_1_4);

    let (s13_filter, _) = negotiate(
        PROTOCOL_VERSION_1_3,
        Some(json!(["run_stream", "chat", "health"])),
    );
    assert_eq!(s13_filter.negotiated_version(), Some(PROTOCOL_VERSION_1_3));
    assert!(s13_filter.supports_capability(CAP_RUN_STREAM));
    assert!(!s13_filter.supports_capability(CAP_CHAT));

    // A 1.3 session never passes 1.4 capability/method gate even if constructed with cap names.
    let mut s = ProtocolSession::new();
    let id = auqaflow_protocol::ServerIdentity {
        daemon_version: "0.1.0".to_owned(),
        instance_id: "i".to_owned(),
        process_id: 1,
        limits: ProtocolLimits {
            max_frame_bytes: auqaflow_protocol::MAX_FRAME_BYTES,
            incomplete_frame_timeout_ms: 1000,
        },
        store_identity: None,
    };
    let _ = s.handle_request(
        &RpcRequest::new(
            RequestId::Number(1),
            "initialize",
            Some(json!({
                "protocol_version": PROTOCOL_VERSION_1_3,
                "client_name": "c",
                "capabilities": ["chat"]
            })),
        ),
        &id,
        Default::default(),
    );
    assert!(!s.supports_v14_methods() && !s.supports_capability(CAP_CHAT));
    let unknown_resp = s.handle_request(
        &RpcRequest::new(RequestId::Number(2), "chat.turn_start", Some(json!({}))),
        &id,
        Default::default(),
    );
    assert_eq!(unknown_resp.error.map(|e| e.code), Some(METHOD_NOT_FOUND));
}

#[test]
fn chat_params_deny_unknown_fields_and_artifacts_match() {
    let mut preview_json = json!({
        "session_id": "ses_1",
        "prompt": "hi",
        "profile_id": "p1",
        "expected_base_url": "https://api.example.com/v1",
        "expected_profile_revision": "rev",
        "expected_store_identity": "store",
        "unexpected": true
    });
    assert!(serde_json::from_value::<ChatContextPreviewParams>(preview_json.clone()).is_err());
    preview_json.as_object_mut().unwrap().remove("unexpected");
    let parsed: ChatContextPreviewParams = serde_json::from_value(preview_json).unwrap();
    assert_eq!(parsed.max_context_bytes, None);

    let turn_bad = json!({
        "session_id": "ses_1",
        "request_key": "k",
        "prompt": "hi",
        "profile_id": "p1",
        "expected_base_url": "https://api.example.com/v1",
        "expected_profile_revision": "rev",
        "expected_store_identity": "store",
        "history_consent": {
            "confirm_share": true,
            "context_hash": "abc",
            "target_base_url": "https://api.example.com/v1",
            "target_model": "m",
            "extra": 1
        }
    });
    assert!(serde_json::from_value::<ChatTurnStartParams>(turn_bad).is_err());

    let valid_consent = json!({
        "confirm_share": true,
        "context_hash": "a".repeat(64),
        "history_watermark": "b".repeat(64),
        "session_id": "ses_1",
        "target_profile_id": "p1",
        "target_profile_revision": "rev1",
        "target_protocol": "openai-responses",
        "target_base_url": "https://api.example.com/v1",
        "target_model": "m",
        "store_identity": "store"
    });
    let parsed_consent: HistoryConsentParams =
        serde_json::from_value(valid_consent.clone()).unwrap();
    assert_eq!(parsed_consent.target_profile_id, "p1");
    assert!(
        serde_json::from_value::<ChatTurnStartParams>(json!({
            "session_id": "ses_1",
            "request_key": "k",
            "prompt": "hi",
            "profile_id": "p1",
            "expected_base_url": "https://api.example.com/v1",
            "expected_profile_revision": "rev",
            "expected_store_identity": "store",
            "history_consent": valid_consent
        }))
        .is_ok()
    );

    let mut lookup = json!({
        "session_id": "ses_1",
        "request_key": "k",
        "expected_store_identity": "store",
        "extra": true
    });
    assert!(serde_json::from_value::<ChatTurnLookupParams>(lookup.clone()).is_err());
    lookup.as_object_mut().unwrap().remove("extra");
    assert!(serde_json::from_value::<ChatTurnLookupParams>(lookup).is_ok());

    let mut hist = json!({
        "session_id": "ses_1",
        "expected_store_identity": "store",
        "limit": 10
    });
    let hp: ChatHistoryParams = serde_json::from_value(hist.clone()).unwrap();
    assert_eq!(hp.limit, Some(10));
    hist["api_key"] = json!("nope");
    assert!(serde_json::from_value::<ChatHistoryParams>(hist).is_err());

    let artifacts = generate_artifacts();
    let schema: Value = serde_json::from_str(&artifacts.schema_json).unwrap();
    assert!(schema["methods"]["chat.context_preview"].is_object());
    assert!(schema["methods"]["chat.turn_start"].is_object());
    assert!(schema["methods"]["chat.history"].is_object());
    assert!(schema["methods"]["chat.turn_lookup"].is_object());
    assert!(schema["$defs"]["ChatContextInfo"].is_object());
    assert!(schema["$defs"]["HistoryConsentParams"].is_object());
    assert!(artifacts.typescript.contains("AUQAFLOW_PROTOCOL_MINOR = 4"));
    assert!(artifacts.typescript.contains("chat.turn_start"));
}
