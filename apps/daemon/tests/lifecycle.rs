#![cfg(windows)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use auqaflow_client::{ClientError, RpcConnection};
use auqaflow_daemon::{DaemonConfig, run_until};
use auqaflow_platform::{current_logon_session, open_pipe_client, pipe_name};
use auqaflow_protocol::{
    FrameDecoder, INITIALIZE_METHOD, INVALID_REQUEST, MAX_FRAME_BYTES, NOT_INITIALIZED,
    PARSE_ERROR, PROTOCOL_VERSION_1_0, RpcRequest, RpcResponse, encode_frame,
};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::oneshot;

static NEXT_TEST: AtomicU64 = AtomicU64::new(1);

struct TempDir(std::path::PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let n = NEXT_TEST.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("lifecycle-{label}-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
    fn path(&self) -> &std::path::Path {
        &self.0
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn test_endpoint(label: &str) -> String {
    let n = NEXT_TEST.fetch_add(1, Ordering::Relaxed);
    format!("daemon-lib-{label}-{}-{n}", std::process::id())
}

async fn open_raw_retry(
    pipe: &str,
) -> std::io::Result<tokio::net::windows::named_pipe::NamedPipeClient> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        match open_pipe_client(pipe) {
            Ok(client) => return Ok(client),
            Err(error) => {
                let retryable = error.raw_os_error() == Some(231)
                    || error.kind() == std::io::ErrorKind::NotFound;
                if !retryable || tokio::time::Instant::now() >= deadline {
                    return Err(error);
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }
}

async fn open_initialized(pipe: &str) -> RpcConnection {
    let raw = open_raw_retry(pipe).await.expect("raw pipe client opens");
    let mut conn = RpcConnection::new(raw, MAX_FRAME_BYTES, Duration::from_secs(2));
    let result: Value = conn
        .call(
            INITIALIZE_METHOD,
            Some(json!({
                "protocol_version": PROTOCOL_VERSION_1_0,
                "client_name": "daemon-lifecycle-test"
            })),
        )
        .await
        .expect("initialize succeeds");
    assert_eq!(result["protocol_version"]["major"], json!(1));
    conn
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controlled_shutdown_and_idle_shutdown_work_without_long_sleeps() {
    let data_tmp = TempDir::new("db");
    let endpoint = test_endpoint("shutdown");
    let logon = current_logon_session().unwrap();
    let pipe = pipe_name(
        &endpoint,
        logon.luid,
        &auqaflow_platform::canonical_store_dir(data_tmp.path()).unwrap(),
    );

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(run_until(
        DaemonConfig {
            endpoint: endpoint.clone(),
            idle_grace: Duration::from_secs(30),
            incomplete_frame_timeout: Duration::from_secs(30),
            accept_workers: 4,
            data_dir: Some(data_tmp.path().to_path_buf()),
            vault: None,

            provider_registry: None,
            shutdown_grace: Duration::from_secs(30),
        },
        async move {
            let _ = shutdown_rx.await;
        },
    ));

    let mut conn = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let name = pipe.clone();
            let attempt = tokio::task::spawn_blocking(move || open_pipe_client(&name)).await;
            if let Ok(Ok(raw)) = attempt {
                let mut conn = RpcConnection::new(raw, MAX_FRAME_BYTES, Duration::from_secs(2));
                if conn
                    .call::<Value>(
                        INITIALIZE_METHOD,
                        Some(json!({
                            "protocol_version": PROTOCOL_VERSION_1_0,
                            "client_name": "lifecycle-test"
                        })),
                    )
                    .await
                    .is_ok()
                {
                    return conn;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("connected before controlled shutdown");

    let stalled_client = loop {
        if let Ok(mut client) = open_pipe_client(&pipe) {
            client.write_all(&[0x20, 0x00, 0x00]).await.unwrap();
            break client;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };

    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), server_task)
        .await
        .expect("controlled shutdown finished within 3s")
        .unwrap()
        .unwrap();

    assert!(matches!(
        conn.call::<Value>("health", None).await,
        Err(ClientError::Io(_)
            | ClientError::Disconnected
            | ClientError::Timeout(_)
            | ClientError::ConnectionUnusable)
    ));
    assert!(open_pipe_client(&pipe).is_err());
    drop(stalled_client);

    let idle_endpoint = test_endpoint("idle");
    let started = tokio::time::Instant::now();
    run_until(
        DaemonConfig {
            endpoint: idle_endpoint,
            idle_grace: Duration::from_millis(150),
            incomplete_frame_timeout: Duration::from_millis(300),
            accept_workers: 4,
            data_dir: Some(data_tmp.path().to_path_buf()),
            vault: None,

            provider_registry: None,
            shutdown_grace: Duration::from_secs(30),
        },
        std::future::pending::<()>(),
    )
    .await
    .unwrap();
    assert!(started.elapsed() >= Duration::from_millis(140));
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn malformed_clients_and_stalled_frames_do_not_break_service() {
    let data_tmp = TempDir::new("db");
    let endpoint = test_endpoint("malformed");
    let logon = current_logon_session().unwrap();
    let pipe = pipe_name(
        &endpoint,
        logon.luid,
        &auqaflow_platform::canonical_store_dir(data_tmp.path()).unwrap(),
    );

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(run_until(
        DaemonConfig {
            endpoint: endpoint.clone(),
            idle_grace: Duration::from_secs(30),
            incomplete_frame_timeout: Duration::from_millis(200),
            accept_workers: 8,
            data_dir: Some(data_tmp.path().to_path_buf()),
            vault: None,

            provider_registry: None,
            shutdown_grace: Duration::from_secs(30),
        },
        async move {
            let _ = shutdown_rx.await;
        },
    ));

    let initial_conn = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if open_pipe_client(&pipe).is_ok() {
                let pipe = pipe.clone();
                return open_initialized(&pipe).await;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("daemon ready within 3s");
    drop(initial_conn);

    {
        let mut raw = open_raw_retry(&pipe).await.unwrap();
        raw.write_all(&u32::MAX.to_le_bytes()).await.unwrap();
        let mut buf = vec![0u8; 4096];
        let read = tokio::time::timeout(Duration::from_secs(2), raw.read(&mut buf))
            .await
            .expect("oversized frame response is bounded");
        if let Ok(n) = read {
            assert!(n >= 4 || n == 0, "daemon returned partial frame header");
            if n >= 4 {
                let mut decoder = FrameDecoder::new(MAX_FRAME_BYTES);
                decoder.push(&buf[..n]).unwrap();
                if let Some(payload) = decoder.next_frame().unwrap() {
                    let resp = RpcResponse::parse(&payload).unwrap();
                    assert_eq!(resp.error.unwrap().code, INVALID_REQUEST);
                }
            }
        }
    }

    {
        let mut raw = open_raw_retry(&pipe).await.unwrap();
        for bad in [vec![0xffu8, 0xfeu8], b"{broken".to_vec()] {
            raw.write_all(&encode_frame(&bad, MAX_FRAME_BYTES).unwrap())
                .await
                .unwrap();
        }
        let mut buf = vec![0u8; 8192];
        let n = tokio::time::timeout(Duration::from_secs(2), raw.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        let mut decoder = FrameDecoder::new(MAX_FRAME_BYTES);
        decoder.push(&buf[..n]).unwrap();
        let mut codes = Vec::new();
        while let Some(payload) = decoder.next_frame().unwrap() {
            codes.push(RpcResponse::parse(&payload).unwrap().error.unwrap().code);
        }
        assert!(codes.contains(&PARSE_ERROR), "codes were {codes:?}");
        drop(raw);
    }

    {
        let mut raw = open_raw_retry(&pipe).await.unwrap();
        let req = RpcRequest::new(
            auqaflow_protocol::RequestId::Number(1),
            "health",
            Some(json!({})),
        );
        raw.write_all(&encode_frame(&req.to_bytes().unwrap(), MAX_FRAME_BYTES).unwrap())
            .await
            .unwrap();
        let mut buf = vec![0u8; 4096];
        let n = tokio::time::timeout(Duration::from_secs(2), raw.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        let mut decoder = FrameDecoder::new(MAX_FRAME_BYTES);
        decoder.push(&buf[..n]).unwrap();
        let frame = decoder.next_frame().unwrap().unwrap();
        let resp = RpcResponse::parse(&frame).unwrap();
        assert_eq!(resp.error.unwrap().code, NOT_INITIALIZED);
    }

    {
        let mut raw = open_raw_retry(&pipe).await.unwrap();
        raw.write_all(&[0x10, 0x00]).await.unwrap();
        let mut one = [0u8; 1];
        let start = tokio::time::Instant::now();
        let read = tokio::time::timeout(Duration::from_secs(2), raw.read(&mut one)).await;
        assert!(
            read.is_ok(),
            "stalled frame connection was closed by daemon"
        );
        assert!(start.elapsed() < Duration::from_secs(2));
    }

    {
        let raw = open_raw_retry(&pipe).await.unwrap();
        let mut conn = RpcConnection::new(raw, MAX_FRAME_BYTES, Duration::from_secs(2));
        let err = conn
            .call::<Value>(
                INITIALIZE_METHOD,
                Some(json!({
                    "protocol_version": { "major": 99, "minor": 0 },
                    "client_name": "future-client"
                })),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, ClientError::Rpc(ref e) if e.code == auqaflow_protocol::VERSION_MISMATCH)
        );
    }

    let mut healthy = open_initialized(&pipe).await;
    let health: Value = healthy.call("health", None).await.unwrap();
    assert_eq!(health["status"], json!("ok"));
    drop(healthy);

    shutdown_tx.send(()).unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(3), server_task).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drip_fed_frame_hits_absolute_deadline_while_healthy_client_works() {
    let data_tmp = TempDir::new("db");
    let endpoint = test_endpoint("drip");
    let logon = current_logon_session().unwrap();
    let pipe = pipe_name(
        &endpoint,
        logon.luid,
        &auqaflow_platform::canonical_store_dir(data_tmp.path()).unwrap(),
    );

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(run_until(
        DaemonConfig {
            endpoint,
            idle_grace: Duration::from_secs(30),
            incomplete_frame_timeout: Duration::from_millis(200),
            accept_workers: 8,
            data_dir: Some(data_tmp.path().to_path_buf()),
            vault: None,

            provider_registry: None,
            shutdown_grace: Duration::from_secs(30),
        },
        async move {
            let _ = shutdown_rx.await;
        },
    ));

    let mut healthy = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if open_pipe_client(&pipe).is_ok() {
                return open_initialized(&pipe).await;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("healthy client initialized");

    let drip_client = open_raw_retry(&pipe).await.unwrap();
    let (mut drip_reader, mut drip_writer) = tokio::io::split(drip_client);
    let header = (4096u32).to_le_bytes();
    drip_writer.write_all(&header).await.unwrap();

    let start = tokio::time::Instant::now();
    let drip_writer_task = tokio::spawn(async move {
        let byte = [0u8; 1];
        for _ in 0..40 {
            if drip_writer.write_all(&byte).await.is_err() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });

    tokio::time::sleep(Duration::from_millis(60)).await;
    let health_mid: Value = healthy.call("health", None).await.unwrap();
    assert_eq!(health_mid["status"], json!("ok"));

    let mut one = [0u8; 1];
    let read_result = tokio::time::timeout(Duration::from_millis(500), drip_reader.read(&mut one))
        .await
        .expect("drip-fed connection closed by absolute deadline");
    assert!(
        matches!(read_result, Ok(0) | Err(_)),
        "expected EOF or pipe close on stalled drip frame, got {read_result:?}"
    );
    assert!(
        start.elapsed() < Duration::from_millis(380),
        "drip-fed frame stayed open for {:?} despite 200ms absolute limit",
        start.elapsed()
    );
    drip_writer_task.abort();

    let health_after: Value = healthy.call("health", None).await.unwrap();
    assert_eq!(health_after["status"], json!("ok"));
    drop(healthy);

    shutdown_tx.send(()).unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(3), server_task).await;
}
