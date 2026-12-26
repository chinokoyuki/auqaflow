use std::time::Duration;

use auqaflow_client::{ClientError, RpcConnection};
use auqaflow_protocol::{
    FrameDecoder, MAX_FRAME_BYTES, PARSE_ERROR, RequestId, ResponseError, RpcErrorObject,
    RpcRequest, RpcResponse, encode_frame,
};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn connection_ignores_unsolicited_and_duplicate_ids_and_matches_own_responses() {
    let (client_side, mut server_side) = tokio::io::duplex(8192);
    let mut conn = RpcConnection::new(client_side, MAX_FRAME_BYTES, Duration::from_secs(2));

    let server = tokio::spawn(async move {
        let req1 = read_one_request(&mut server_side).await;
        assert_eq!(req1.method, "first");

        let unsolicited =
            RpcResponse::success(Some(RequestId::Number(2)), json!({"source": "unsolicited"}));
        let first = RpcResponse::success(Some(req1.id), json!({"source": "first"}));

        let mut first_out =
            encode_frame(&unsolicited.to_bytes().unwrap(), MAX_FRAME_BYTES).unwrap();
        first_out.extend(encode_frame(&first.to_bytes().unwrap(), MAX_FRAME_BYTES).unwrap());
        for chunk in first_out.chunks(3) {
            server_side.write_all(chunk).await.unwrap();
        }

        let req2 = read_one_request(&mut server_side).await;
        assert_eq!(req2.method, "second");
        let second = RpcResponse::success(Some(req2.id), json!({"source": "second"}));
        server_side
            .write_all(&encode_frame(&second.to_bytes().unwrap(), MAX_FRAME_BYTES).unwrap())
            .await
            .unwrap();
    });

    let first_result: Value = conn.call("first", None).await.unwrap();
    assert_eq!(first_result, json!({"source": "first"}));
    let second_result: Value = conn.call("second", None).await.unwrap();
    assert_eq!(second_result, json!({"source": "second"}));
    server.await.unwrap();
}

#[tokio::test]
async fn connection_surfaces_structured_rpc_error_and_truncated_eof() {
    let (client_side, mut server_side) = tokio::io::duplex(4096);
    let mut conn = RpcConnection::new(client_side, MAX_FRAME_BYTES, Duration::from_secs(2));

    let server = tokio::spawn(async move {
        let _ = read_one_request(&mut server_side).await;
        let failure = RpcResponse::failure(
            Some(RequestId::Number(1)),
            RpcErrorObject::new(PARSE_ERROR, "synthetic failure", None),
        );
        server_side
            .write_all(&encode_frame(&failure.to_bytes().unwrap(), MAX_FRAME_BYTES).unwrap())
            .await
            .unwrap();
    });
    let err = conn.call::<Value>("fail", None).await.unwrap_err();
    assert!(matches!(err, ClientError::Rpc(ref e) if e.code == PARSE_ERROR));
    server.await.unwrap();

    let (client_side, mut server_side) = tokio::io::duplex(4096);
    let mut conn = RpcConnection::new(client_side, MAX_FRAME_BYTES, Duration::from_secs(2));
    let server = tokio::spawn(async move {
        let _ = server_side.read(&mut [0u8; 256]).await.unwrap();
        server_side.write_all(&[12, 0, 0, 0, 1, 2]).await.unwrap();
        server_side.shutdown().await.unwrap();
    });
    let err = conn.call::<Value>("anything", None).await.unwrap_err();
    assert!(matches!(err, ClientError::TruncatedFrame));
    assert!(matches!(
        conn.call::<Value>("again", None).await,
        Err(ClientError::ConnectionUnusable)
    ));
    server.await.unwrap();
}

#[tokio::test]
async fn protocol_error_and_write_timeout_make_connection_unusable() {
    let (client_side, mut server_side) = tokio::io::duplex(4096);
    let mut conn = RpcConnection::new(client_side, MAX_FRAME_BYTES, Duration::from_secs(2));
    let server = tokio::spawn(async move {
        let _ = read_one_request(&mut server_side).await;
        server_side
            .write_all(&encode_frame(b"{not json", MAX_FRAME_BYTES).unwrap())
            .await
            .unwrap();
    });
    assert!(matches!(
        conn.call::<Value>("one", None).await,
        Err(ClientError::Protocol(ResponseError::InvalidJson(_)))
    ));
    assert!(matches!(
        conn.call::<Value>("two", None).await,
        Err(ClientError::ConnectionUnusable)
    ));
    server.await.unwrap();

    let (client_side, _server_side) = tokio::io::duplex(32);
    let mut conn = RpcConnection::new(client_side, MAX_FRAME_BYTES, Duration::from_millis(120));
    let big_prompt = "x".repeat(4096);
    let err = conn
        .call::<Value>("blocked", Some(json!({ "data": big_prompt })))
        .await
        .unwrap_err();
    assert!(matches!(err, ClientError::Timeout("request write")));
    assert!(matches!(
        conn.call::<Value>("next", None).await,
        Err(ClientError::ConnectionUnusable)
    ));
}

async fn read_one_request(stream: &mut tokio::io::DuplexStream) -> RpcRequest {
    let mut decoder = FrameDecoder::new(MAX_FRAME_BYTES);
    let mut buf = vec![0u8; 1024];
    loop {
        let n = stream.read(&mut buf).await.unwrap();
        assert!(n > 0, "client closed stream unexpectedly");
        decoder.push(&buf[..n]).unwrap();
        if let Some(payload) = decoder.next_frame().unwrap() {
            return RpcRequest::parse(&payload).unwrap();
        }
    }
}

#[tokio::test]
async fn coalesced_trailing_complete_or_partial_data_cannot_satisfy_next_call() {
    // Frame order 1: matching response followed by complete unsolicited response in one write.
    let (client_side, mut server_side) = tokio::io::duplex(8192);
    let mut conn = RpcConnection::new(client_side, MAX_FRAME_BYTES, Duration::from_secs(2));
    let server = tokio::spawn(async move {
        let req1 = read_one_request(&mut server_side).await;
        let first = RpcResponse::success(Some(req1.id), json!({"source": "request1"}));
        let unsolicited =
            RpcResponse::success(Some(RequestId::Number(2)), json!({"source": "unsolicited"}));
        let mut bytes = encode_frame(&first.to_bytes().unwrap(), MAX_FRAME_BYTES).unwrap();
        bytes.extend(encode_frame(&unsolicited.to_bytes().unwrap(), MAX_FRAME_BYTES).unwrap());
        server_side.write_all(&bytes).await.unwrap();
    });
    assert!(matches!(
        conn.call::<Value>("one", None).await,
        Err(ClientError::TrailingResponseData)
    ));
    assert!(matches!(
        conn.call::<Value>("two", None).await,
        Err(ClientError::ConnectionUnusable)
    ));
    server.await.unwrap();

    // Frame order 2: matching response followed by partial trailing frame in one write.
    let (client_side, mut server_side) = tokio::io::duplex(8192);
    let mut conn = RpcConnection::new(client_side, MAX_FRAME_BYTES, Duration::from_secs(2));
    let server = tokio::spawn(async move {
        let req1 = read_one_request(&mut server_side).await;
        let first = RpcResponse::success(Some(req1.id), json!({"source": "request1"}));
        let mut bytes = encode_frame(&first.to_bytes().unwrap(), MAX_FRAME_BYTES).unwrap();
        bytes.extend_from_slice(&[0x10, 0x00, 0x00]);
        server_side.write_all(&bytes).await.unwrap();
    });
    assert!(matches!(
        conn.call::<Value>("one", None).await,
        Err(ClientError::TrailingResponseData)
    ));
    assert!(matches!(
        conn.call::<Value>("two", None).await,
        Err(ClientError::ConnectionUnusable)
    ));
    server.await.unwrap();
}

#[tokio::test]
async fn unsolicited_frame_between_calls_is_discarded_and_fragmented_response_matches() {
    let (client_side, mut server_side) = tokio::io::duplex(8192);
    let mut conn = RpcConnection::new(client_side, MAX_FRAME_BYTES, Duration::from_secs(2));
    let server = tokio::spawn(async move {
        let req1 = read_one_request(&mut server_side).await;
        let first = RpcResponse::success(Some(req1.id.clone()), json!({"call": 1}));
        server_side
            .write_all(&encode_frame(&first.to_bytes().unwrap(), MAX_FRAME_BYTES).unwrap())
            .await
            .unwrap();

        let req2 = read_one_request(&mut server_side).await;
        // Unsolicited frame arrives while only req2 is outstanding (different id -> ignored).
        let stray = RpcResponse::success(Some(RequestId::Number(999)), json!({"call": "stray"}));
        let stale_duplicate = RpcResponse::success(Some(req1.id), json!({"call": "stale"}));
        let second = RpcResponse::success(Some(req2.id), json!({"call": 2}));
        let mut out = encode_frame(&stale_duplicate.to_bytes().unwrap(), MAX_FRAME_BYTES).unwrap();
        out.extend(encode_frame(&stray.to_bytes().unwrap(), MAX_FRAME_BYTES).unwrap());
        out.extend(encode_frame(&second.to_bytes().unwrap(), MAX_FRAME_BYTES).unwrap());
        for byte in out {
            server_side.write_all(&[byte]).await.unwrap();
        }
    });

    assert_eq!(
        conn.call::<Value>("a", None).await.unwrap(),
        json!({"call": 1})
    );
    assert_eq!(
        conn.call::<Value>("b", None).await.unwrap(),
        json!({"call": 2})
    );
    server.await.unwrap();
}

#[tokio::test]
async fn externally_cancelled_partial_write_requires_new_connection() {
    let (client_side, mut server_side) = tokio::io::duplex(64);
    let mut conn = RpcConnection::new(client_side, MAX_FRAME_BYTES, Duration::from_secs(5));

    let cancelled = tokio::time::timeout(
        Duration::from_millis(30),
        conn.call::<Value>("stream", Some(json!({ "data": "x".repeat(4096) }))),
    )
    .await;
    assert!(
        cancelled.is_err(),
        "call should still be blocked after 30 ms"
    );

    let mut written = [0u8; 128];
    let n = tokio::time::timeout(Duration::from_millis(200), server_side.read(&mut written))
        .await
        .expect("partial request bytes readable")
        .unwrap();
    assert_eq!(
        n, 64,
        "exactly one duplex buffer of request bytes was written"
    );

    let next = tokio::time::timeout(
        Duration::from_millis(200),
        conn.call::<Value>("health", Some(json!({}))),
    )
    .await
    .expect("next call must fail immediately without waiting for timeout");
    assert!(matches!(next, Err(ClientError::ConnectionUnusable)));
}

#[tokio::test]
async fn externally_cancelled_partial_response_read_requires_new_connection() {
    let (client_side, mut server_side) = tokio::io::duplex(8192);
    let mut conn = RpcConnection::new(client_side, MAX_FRAME_BYTES, Duration::from_secs(5));

    let server = tokio::spawn(async move {
        let req = read_one_request(&mut server_side).await;
        let response = RpcResponse::success(Some(req.id), json!({ "text": "y".repeat(2048) }));
        let frame = encode_frame(&response.to_bytes().unwrap(), MAX_FRAME_BYTES).unwrap();
        server_side.write_all(&frame[..40]).await.unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        let _ = server_side.write_all(&frame[40..]).await;
    });

    let cancelled = tokio::time::timeout(
        Duration::from_millis(80),
        conn.call::<Value>("run.subscribe", Some(json!({ "after_seq": 0 }))),
    )
    .await;
    assert!(
        cancelled.is_err(),
        "read of remaining response must be pending"
    );

    let next = tokio::time::timeout(
        Duration::from_millis(200),
        conn.call::<Value>("health", Some(json!({}))),
    )
    .await
    .expect("next call must fail immediately");
    assert!(matches!(next, Err(ClientError::ConnectionUnusable)));
    server.abort();
}

#[tokio::test]
async fn interrupted_frame_eof_is_unusable_for_subsequent_calls() {
    let (client_side, mut server_side) = tokio::io::duplex(8192);
    let mut conn = RpcConnection::new(client_side, MAX_FRAME_BYTES, Duration::from_secs(2));

    let server = tokio::spawn(async move {
        let _req = read_one_request(&mut server_side).await;
        let response = RpcResponse::success(Some(RequestId::Number(1)), json!({ "ok": true }));
        let frame = encode_frame(&response.to_bytes().unwrap(), MAX_FRAME_BYTES).unwrap();
        server_side.write_all(&frame[..10]).await.unwrap();
        drop(server_side);
    });

    assert!(matches!(
        conn.call::<Value>("first", None).await,
        Err(ClientError::TruncatedFrame)
    ));
    assert!(matches!(
        conn.call::<Value>("second", None).await,
        Err(ClientError::ConnectionUnusable)
    ));
    server.await.unwrap();
}
