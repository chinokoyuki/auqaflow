use auqaflow_protocol::{
    ALREADY_INITIALIZED, FrameDecoder, FrameError, HealthResult, INVALID_PARAMS, INVALID_REQUEST,
    InitializeResult, MAX_FRAME_BYTES, METHOD_NOT_FOUND, NOT_INITIALIZED, PARSE_ERROR,
    PROTOCOL_VERSION_1_0, ProtocolLimits, ProtocolVersion, RequestId, ResponseError,
    RpcErrorObject, RpcRequest, RpcResponse, ServerIdentity, VERSION_MISMATCH, encode_frame,
    write_frame,
};
use serde_json::json;

fn identity() -> ServerIdentity {
    ServerIdentity {
        daemon_version: "0.1.0".to_owned(),
        instance_id: "instance-test-1".to_owned(),
        process_id: 4242,
        limits: ProtocolLimits {
            max_frame_bytes: MAX_FRAME_BYTES,
            incomplete_frame_timeout_ms: 5000,
        },
        store_identity: Some("winfs-test-store-identity".to_owned()),
    }
}

fn init_request(id: u64, version: ProtocolVersion) -> RpcRequest {
    RpcRequest::new(
        RequestId::Number(id),
        "initialize",
        Some(json!({
            "protocol_version": version,
            "client_name": "protocol-test",
        })),
    )
}

fn health_request(id: u64) -> RpcRequest {
    RpcRequest::new(RequestId::Number(id), "health", None)
}

#[test]
fn negotiation_and_health_succeed_with_correlation() {
    let mut session = auqaflow_protocol::ProtocolSession::new();
    let req = init_request(7, PROTOCOL_VERSION_1_0);
    let resp = session.handle_request(&req, &identity(), Default::default());

    assert_eq!(resp.id, Some(RequestId::Number(7)));
    assert!(resp.error.is_none());
    let result: InitializeResult =
        serde_json::from_value(resp.result.clone().expect("result present")).unwrap();
    assert_eq!(result.protocol_version, PROTOCOL_VERSION_1_0);
    assert_eq!(result.instance_id, "instance-test-1");
    assert_eq!(result.process_id, 4242);
    assert!(result.capabilities.iter().any(|c| c == "health"));

    let health = session.handle_request(&health_request(8), &identity(), Default::default());
    assert_eq!(health.id, Some(RequestId::Number(8)));
    let health_body: HealthResult =
        serde_json::from_value(health.result.expect("health result")).unwrap();
    assert_eq!(health_body.instance_id, "instance-test-1");
    assert_eq!(health_body.process_id, 4242);
}

#[test]
fn string_request_ids_and_capabilities_negotiate() {
    let mut session = auqaflow_protocol::ProtocolSession::new();
    let req = RpcRequest::new(
        RequestId::String("req-alpha".to_owned()),
        "initialize",
        Some(json!({
            "protocol_version": { "major": 1, "minor": 9 },
            "client_name": "client-1.9",
            "capabilities": ["health", "future-capability"]
        })),
    );
    let resp = session.handle_request(&req, &identity(), Default::default());
    assert_eq!(resp.id, Some(RequestId::String("req-alpha".to_owned())));
    let result: InitializeResult = serde_json::from_value(resp.result.unwrap()).unwrap();
    assert_eq!(
        result.protocol_version,
        ProtocolVersion::new(1, auqaflow_protocol::PROTOCOL_MINOR)
    );
    assert_eq!(result.capabilities, vec!["health".to_owned()]);
}

#[test]
fn major_version_mismatch_and_retry_are_predictable() {
    let mut session = auqaflow_protocol::ProtocolSession::new();
    let bad = init_request(1, ProtocolVersion::new(2, 0));
    let resp = session.handle_request(&bad, &identity(), Default::default());
    assert_eq!(resp.id, Some(RequestId::Number(1)));
    let error = resp.error.expect("version mismatch error");
    assert_eq!(error.code, VERSION_MISMATCH);
    assert!(error.data.is_some());
    assert!(!session.is_initialized());

    let health_early = session.handle_request(&health_request(2), &identity(), Default::default());
    assert_eq!(health_early.error.unwrap().code, NOT_INITIALIZED);

    let retry = session.handle_request(
        &init_request(3, PROTOCOL_VERSION_1_0),
        &identity(),
        Default::default(),
    );
    assert!(retry.error.is_none());
    assert!(session.is_initialized());

    let duplicate = session.handle_request(
        &init_request(4, PROTOCOL_VERSION_1_0),
        &identity(),
        Default::default(),
    );
    assert_eq!(duplicate.error.unwrap().code, ALREADY_INITIALIZED);

    let unknown = session.handle_request(
        &RpcRequest::new(RequestId::Number(5), "does.not.exist", None),
        &identity(),
        Default::default(),
    );
    assert_eq!(unknown.error.unwrap().code, METHOD_NOT_FOUND);

    let bad_params = session.handle_request(
        &RpcRequest::new(
            RequestId::Number(6),
            "initialize",
            Some(json!({ "client_name": 123 })),
        ),
        &identity(),
        Default::default(),
    );
    assert_eq!(bad_params.error.unwrap().code, ALREADY_INITIALIZED);

    let fresh = auqaflow_protocol::ProtocolSession::new().handle_request(
        &RpcRequest::new(
            RequestId::Number(7),
            "initialize",
            Some(json!({ "protocol_version": { "major": 1 } })),
        ),
        &identity(),
        Default::default(),
    );
    assert_eq!(fresh.error.unwrap().code, INVALID_PARAMS);
}

#[test]
fn invalid_envelopes_and_payloads_map_to_structured_errors() {
    for bad in [&b""[..], &b"{not json"[..]] {
        let err = RpcRequest::parse(bad).unwrap_err();
        assert_eq!(err.error.code, PARSE_ERROR);
        assert!(err.id.is_none());
    }

    let utf8_err = RpcRequest::parse(&[0xff, 0xfe, 0xfd]).unwrap_err();
    assert_eq!(utf8_err.error.code, PARSE_ERROR);

    for invalid in [
        &b"[1,2]"[..],
        &b"{\"jsonrpc\":\"1.0\",\"id\":1,\"method\":\"health\"}"[..],
        &b"{\"jsonrpc\":\"2.0\",\"method\":\"health\"}"[..],
        &b"{\"jsonrpc\":\"2.0\",\"id\":null,\"method\":\"health\"}"[..],
        &b"{\"jsonrpc\":\"2.0\",\"id\":true,\"method\":\"health\"}"[..],
        &b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":42}"[..],
        &b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"m\",\"params\":12}"[..],
    ] {
        let err = RpcRequest::parse(invalid).unwrap_err();
        assert_eq!(err.error.code, INVALID_REQUEST, "input: {invalid:?}");
    }

    let ok = RpcResponse::success(Some(RequestId::Number(99)), json!({ "ok": true }));
    let encoded = ok.to_bytes().unwrap();
    assert_eq!(RpcResponse::parse(&encoded).unwrap(), ok);

    let failure = RpcResponse::failure(None, RpcErrorObject::new(PARSE_ERROR, "bad", None));
    let failure_bytes = failure.to_bytes().unwrap();
    assert!(
        std::str::from_utf8(&failure_bytes)
            .unwrap()
            .contains("\"id\":null")
    );
    assert_eq!(RpcResponse::parse(&failure_bytes).unwrap(), failure);

    assert_eq!(
        RpcResponse::parse(b"\xff").unwrap_err(),
        ResponseError::InvalidUtf8
    );
    assert!(matches!(
        RpcResponse::parse(b"{").unwrap_err(),
        ResponseError::InvalidJson(_)
    ));
    assert!(matches!(
        RpcResponse::parse(b"{\"jsonrpc\":\"2.0\",\"id\":1}").unwrap_err(),
        ResponseError::InvalidEnvelope(_)
    ));
    assert!(RpcResponse::parse(
        b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{},\"error\":{\"code\":1,\"message\":\"x\"}}"
    )
    .is_err());
}

#[test]
fn response_envelope_contract_matches_required_fields() {
    for invalid in [
        &b"{\"jsonrpc\":\"2.0\",\"id\":1,\"error\":null}"[..],
        &b"{\"jsonrpc\":\"2.0\",\"result\":42}"[..],
        &b"{\"jsonrpc\":\"2.0\",\"id\":1,\"error\":{\"message\":\"missing code\"}}"[..],
        &b"{\"jsonrpc\":\"2.0\",\"id\":1,\"error\":\"oops\"}"[..],
        &b"{\"jsonrpc\":\"2.0\",\"id\":1.5,\"result\":1}"[..],
        &b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":1,\"error\":{\"code\":1,\"message\":\"m\"}}"[..],
    ] {
        assert!(
            RpcResponse::parse(invalid).is_err(),
            "parse accepted {invalid:?}"
        );
        assert!(
            serde_json::from_slice::<RpcResponse>(invalid).is_err(),
            "serde accepted {invalid:?}"
        );
    }

    let null_success =
        RpcResponse::parse(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":null}").unwrap();
    assert_eq!(null_success.id, Some(RequestId::Number(1)));
    assert_eq!(null_success.result, Some(serde_json::Value::Null));
    assert!(null_success.error.is_none());
    let serialized = String::from_utf8(null_success.to_bytes().unwrap()).unwrap();
    assert!(serialized.contains("\"result\":null"), "{serialized}");
    assert_eq!(
        RpcResponse::parse(serialized.as_bytes()).unwrap(),
        null_success
    );

    let null_id_error = RpcResponse::parse(
        b"{\"jsonrpc\":\"2.0\",\"id\":null,\"error\":{\"code\":-32700,\"message\":\"parse error\"}}",
    )
    .unwrap();
    assert_eq!(null_id_error.id, None);
    assert_eq!(
        null_id_error.error.as_ref().map(|e| e.code),
        Some(PARSE_ERROR)
    );
    let bytes = null_id_error.to_bytes().unwrap();
    let text = std::str::from_utf8(&bytes).unwrap();
    assert!(text.contains("\"id\":null"), "{text}");
    assert!(!text.contains("\"result\""), "{text}");
    assert_eq!(RpcResponse::parse(&bytes).unwrap(), null_id_error);

    let schema = auqaflow_protocol::generate_artifacts().typescript;
    assert!(schema.contains("export type RpcResponse ="), "{schema}");
}

#[test]
fn framing_handles_fragmentation_and_coalesced_frames() {
    let payloads = [
        b"{\"first\":1}".to_vec(),
        "包含中文的帧".as_bytes().to_vec(),
        vec![b'x'; 70_000],
    ];
    let mut stream = Vec::new();
    for p in &payloads {
        stream.extend(encode_frame(p, MAX_FRAME_BYTES).unwrap());
    }
    write_frame(&mut stream, b"{\"extra\":true}").unwrap();

    let mut decoder = FrameDecoder::new(MAX_FRAME_BYTES);
    for byte in stream {
        decoder.push(&[byte]).unwrap();
        while let Some(frame) = decoder.next_frame().unwrap() {
            if frame.starts_with(b"{\"extra\"") {
                continue;
            }
        }
    }

    let mut decoder = FrameDecoder::new(MAX_FRAME_BYTES);
    let all_encoded: Vec<u8> = payloads
        .iter()
        .flat_map(|p| encode_frame(p, MAX_FRAME_BYTES).unwrap())
        .collect();
    for piece in all_encoded.chunks(997) {
        decoder.push(piece).unwrap();
    }
    let mut decoded = Vec::new();
    while let Some(frame) = decoder.next_frame().unwrap() {
        decoded.push(frame);
    }
    assert_eq!(decoded, payloads);
    assert!(!decoder.has_partial_frame());

    let mut coalesced = FrameDecoder::new(MAX_FRAME_BYTES);
    coalesced.push(&all_encoded).unwrap();
    for expected in &payloads {
        assert_eq!(coalesced.next_frame().unwrap().as_ref(), Some(expected));
    }
    assert_eq!(coalesced.next_frame().unwrap(), None);
}

#[test]
fn framing_rejects_oversized_and_zero_lengths_before_allocation() {
    for bad_len in [0u32, MAX_FRAME_BYTES + 1, u32::MAX] {
        let mut decoder = FrameDecoder::new(MAX_FRAME_BYTES);
        decoder.push(&bad_len.to_le_bytes()).unwrap();
        assert!(matches!(
            decoder.next_frame(),
            Err(FrameError::InvalidLength(len)) if len == bad_len
        ));
        assert_eq!(decoder.buffered_bytes(), 4);
    }

    assert!(encode_frame(&[0u8; 1024], 512).is_err());

    let payload = vec![0u8; MAX_FRAME_BYTES as usize + 1];
    assert!(matches!(
        encode_frame(&payload, MAX_FRAME_BYTES),
        Err(FrameError::InvalidLength(_))
    ));
    assert!(encode_frame(b"", MAX_FRAME_BYTES).is_err());

    let mut limited = FrameDecoder::new(1024);
    let junk = vec![1u8; 4096];
    assert!(matches!(
        limited.push(&junk),
        Err(FrameError::BufferLimitExceeded)
    ));
}

#[test]
fn framing_keeps_partial_frame_unavailable_when_truncated() {
    let full = encode_frame(b"{\"hello\":\"world\"}", MAX_FRAME_BYTES).unwrap();
    let mut decoder = FrameDecoder::new(MAX_FRAME_BYTES);
    decoder.push(&full[..7]).unwrap();
    assert_eq!(decoder.next_frame().unwrap(), None);
    assert!(decoder.has_partial_frame());
    assert_eq!(decoder.buffered_bytes(), 7);
    assert!(decoder.next_frame().is_ok_and(|frame| frame.is_none()));
}

#[test]
fn response_schema_and_typescript_exclude_opposite_member() {
    let artifacts = auqaflow_protocol::generate_artifacts();
    for bad in [
        &b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":null,\"error\":null}"[..],
        &b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":7,\"error\":{\"code\":1,\"message\":\"x\"}}"[..],
        &b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":null,\"error\":{\"code\":1,\"message\":\"x\"}}"
            [..],
    ] {
        assert!(RpcResponse::parse(bad).is_err());
    }

    let schema: serde_json::Value = serde_json::from_str(&artifacts.schema_json).unwrap();
    let branches = schema["$defs"]["RpcResponse"]["oneOf"].as_array().unwrap();
    assert_eq!(branches.len(), 2);
    assert_eq!(
        branches[0]["properties"]["error"],
        serde_json::json!({"not": {}})
    );
    assert_eq!(
        branches[1]["properties"]["result"],
        serde_json::json!({"not": {}})
    );
    assert_eq!(
        schema["$defs"]["RpcResponse"]["oneOf"][0]["required"],
        serde_json::json!(["jsonrpc", "id", "result"])
    );
    assert_eq!(
        schema["$defs"]["RpcResponse"]["oneOf"][1]["required"],
        serde_json::json!(["jsonrpc", "id", "error"])
    );

    let ts = &artifacts.typescript;
    assert!(ts.contains("error?: never;"), "{ts}");
    assert!(ts.contains("result?: never;"), "{ts}");
}

#[test]
fn protocol_1_1_capabilities_negotiate_and_1_0_client_gates_methods() {
    let mut session_11 = auqaflow_protocol::ProtocolSession::new();
    let req_11 = RpcRequest::new(
        RequestId::Number(1),
        "initialize",
        Some(json!({
            "protocol_version": { "major": 1, "minor": 1 },
            "client_name": "client-1.1"
        })),
    );
    let resp_11 = session_11.handle_request(
        &req_11,
        &identity(),
        auqaflow_protocol::HealthSnapshot::default(),
    );
    let init_11: InitializeResult = serde_json::from_value(resp_11.result.unwrap()).unwrap();
    assert_eq!(init_11.protocol_version, ProtocolVersion::new(1, 1));
    assert!(session_11.supports_v11_methods());
    for cap in ["health", "workspace", "session", "run", "events"] {
        assert!(
            init_11.capabilities.iter().any(|c| c == cap),
            "missing {cap}"
        );
    }

    let mut session_10 = auqaflow_protocol::ProtocolSession::new();
    let resp_10 = session_10.handle_request(
        &init_request(2, PROTOCOL_VERSION_1_0),
        &identity(),
        auqaflow_protocol::HealthSnapshot::default(),
    );
    let init_10: InitializeResult = serde_json::from_value(resp_10.result.unwrap()).unwrap();
    assert_eq!(init_10.protocol_version, PROTOCOL_VERSION_1_0);
    assert!(!session_10.supports_v11_methods());
}

#[test]
fn protocol_1_0_does_not_advertise_1_1_only_features() {
    let id = identity();
    let health = auqaflow_protocol::HealthSnapshot::default();

    let mut s10 = auqaflow_protocol::ProtocolSession::new();
    let r = s10.handle_request(&init_request(1, PROTOCOL_VERSION_1_0), &id, health);
    let init: InitializeResult = serde_json::from_value(r.result.unwrap()).unwrap();
    assert_eq!(init.capabilities, vec!["health".to_owned()]);
    assert!(!s10.supports_v11_methods());

    let mut s10f = auqaflow_protocol::ProtocolSession::new();
    let rf = s10f.handle_request(
        &RpcRequest::new(
            RequestId::Number(2),
            "initialize",
            Some(json!({
                "protocol_version": { "major": 1, "minor": 0 },
                "client_name": "c10",
                "capabilities": ["health", "run", "workspace", "session", "events"]
            })),
        ),
        &id,
        health,
    );
    let init_f: InitializeResult = serde_json::from_value(rf.result.unwrap()).unwrap();
    assert_eq!(init_f.capabilities, vec!["health".to_owned()]);

    let mut s11f = auqaflow_protocol::ProtocolSession::new();
    let r11f = s11f.handle_request(
        &RpcRequest::new(
            RequestId::Number(3),
            "initialize",
            Some(json!({
                "protocol_version": { "major": 1, "minor": 1 },
                "client_name": "c11",
                "capabilities": ["run"]
            })),
        ),
        &id,
        health,
    );
    let init_11f: InitializeResult = serde_json::from_value(r11f.result.unwrap()).unwrap();
    assert_eq!(init_11f.protocol_version, ProtocolVersion::new(1, 1));
    assert_eq!(init_11f.capabilities, vec!["run".to_owned()]);
    assert!(s11f.supports_v11_methods());

    let mut s_future = auqaflow_protocol::ProtocolSession::new();
    let rfut = s_future.handle_request(
        &RpcRequest::new(
            RequestId::Number(4),
            "initialize",
            Some(json!({
                "protocol_version": { "major": 1, "minor": 9 },
                "client_name": "cfuture",
                "capabilities": ["health", "run", "unknown"]
            })),
        ),
        &id,
        health,
    );
    let init_fut: InitializeResult = serde_json::from_value(rfut.result.unwrap()).unwrap();
    assert_eq!(
        init_fut.protocol_version,
        ProtocolVersion::new(1, auqaflow_protocol::PROTOCOL_MINOR)
    );
    assert_eq!(
        init_fut.capabilities,
        vec!["health".to_owned(), "run".to_owned()]
    );
}

#[test]
fn protocol_1_2_negotiates_profile_credential_and_store_identity() {
    use auqaflow_protocol::{
        CAP_CREDENTIAL, CAP_PROFILE, CredentialSetParams, PROTOCOL_VERSION_1_1,
        PROTOCOL_VERSION_1_2, ProfileImportParams, generate_artifacts,
    };

    let id = identity();
    let health = auqaflow_protocol::HealthSnapshot::default();

    let mut s10 = auqaflow_protocol::ProtocolSession::new();
    let r10 = s10.handle_request(&init_request(1, PROTOCOL_VERSION_1_0), &id, health);
    let i10: InitializeResult = serde_json::from_value(r10.result.unwrap()).unwrap();
    assert_eq!(i10.capabilities, vec!["health"]);
    assert!(!s10.supports_v12_methods());

    let mut s11 = auqaflow_protocol::ProtocolSession::new();
    let r11 = s11.handle_request(&init_request(2, PROTOCOL_VERSION_1_1), &id, health);
    let i11: InitializeResult = serde_json::from_value(r11.result.unwrap()).unwrap();
    assert_eq!(i11.protocol_version, ProtocolVersion::new(1, 1));
    assert!(
        !i11.capabilities
            .iter()
            .any(|c| c == CAP_PROFILE || c == CAP_CREDENTIAL)
    );
    assert!(s11.supports_v11_methods() && !s11.supports_v12_methods());

    let mut s12 = auqaflow_protocol::ProtocolSession::new();
    let req12 = RpcRequest::new(
        RequestId::Number(3),
        "initialize",
        Some(json!({
            "protocol_version": PROTOCOL_VERSION_1_2,
            "client_name": "c12",
            "capabilities": ["health", "profile", "credential"]
        })),
    );
    let r12 = s12.handle_request(&req12, &id, health);
    let i12: InitializeResult = serde_json::from_value(r12.result.unwrap()).unwrap();
    assert_eq!(i12.protocol_version, ProtocolVersion::new(1, 2));
    assert!(i12.capabilities.contains(&"health".to_owned()));
    assert!(i12.capabilities.contains(&"profile".to_owned()));
    assert!(i12.capabilities.contains(&"credential".to_owned()));
    assert!(!i12.capabilities.iter().any(|c| c == "run"));
    assert_eq!(
        i12.store_identity.as_deref(),
        Some("winfs-test-store-identity")
    );
    assert!(s12.supports_v12_methods());
    assert!(s12.supports_capability(CAP_PROFILE) && s12.supports_capability(CAP_CREDENTIAL));
    assert!(!s12.supports_capability("run"));

    let secret_canary = "sk-secret-credential-debug-canary-xyz";
    let set_params = CredentialSetParams {
        profile_id: "p1".to_owned(),
        secret: secret_canary.to_owned(),
        expected_store_identity: "winfs-test-store-identity".to_owned(),
        expected_base_url: "https://api.example.com".to_owned(),
        expected_revision: "rev-1".to_owned(),
    };
    assert!(!format!("{set_params:?}").contains(secret_canary));

    let import_params = ProfileImportParams {
        json: format!("{{\"api_key\":\"{secret_canary}\"}}"),
        on_duplicate: None,
        expected_store_identity: "winfs-test-store-identity".to_owned(),
    };
    assert!(!format!("{import_params:?}").contains(secret_canary));

    let artifacts = generate_artifacts();
    let schema: serde_json::Value = serde_json::from_str(&artifacts.schema_json).unwrap();
    for method in [
        "profile.import",
        "profile.list",
        "profile.update",
        "profile.delete",
        "credential.set",
        "credential.clear",
    ] {
        assert!(
            schema["methods"].get(method).is_some(),
            "missing schema method {method}"
        );
        assert!(artifacts.typescript.contains(&format!("\"{method}\"")));
    }
    assert!(
        artifacts
            .typescript
            .contains("export interface ProfileInfo")
    );
    assert!(
        artifacts
            .typescript
            .contains("export interface CredentialSetParams")
    );
}
