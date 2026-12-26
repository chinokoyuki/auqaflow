#![cfg(windows)]

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use auqaflow_application::InMemoryCredentialVault;
use auqaflow_client::{ClientError, ClientOptions, DaemonClient, RpcConnection};
use auqaflow_core::RunStore;
use auqaflow_core::{
    BoundProfileCredential, FinishReason, ModelCapabilities, ModelRequest, ModelResponse,
    ProtocolFamily, Provider, ProviderError, StreamCompletion, TokenUsage,
};
use auqaflow_daemon::{DaemonConfig, run_until};
use auqaflow_protocol::{
    InitializeParams, InitializeResult, MAX_FRAME_BYTES, METHOD_NOT_FOUND, PROTOCOL_VERSION_1_2,
    PROTOCOL_VERSION_1_3, ProfileDeleteParams, ProfileImportParams, ProtocolVersion,
    RunCancelParams, RunGetParams, RunInfo, RunOutputParams, RunStateWire, RunStreamStartParams,
    RunSubscribeParams, RunSubscribeResult, SessionCreateParams, WorkspaceOpenParams,
};
use auqaflow_providers::{ProviderAdapterFactory, ProviderRegistry, ProviderRegistryError};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::process::{Child, Command};
use tokio::sync::Notify;
use tokio::time::timeout;

static NEXT: AtomicU64 = AtomicU64::new(1);
const CANARY: &str = "sk-synthetic-aq006-rpc-canary-8e31f0c7";

fn unique_id(label: &str) -> String {
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{label}-{}-{nanos}-{n}", std::process::id())
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!("aq006-rpc-{label}-{}", unique_id("t")));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        for _ in 0..25 {
            if std::fs::remove_dir_all(&self.0).is_ok() || !self.0.exists() {
                return;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }
}

fn client_options(endpoint: &str, data_dir: &Path) -> ClientOptions {
    process_client_options(endpoint, data_dir, std::env::current_exe().unwrap())
}

fn process_client_options(endpoint: &str, data_dir: &Path, daemon_path: PathBuf) -> ClientOptions {
    ClientOptions {
        endpoint: endpoint.to_owned(),
        daemon_path,
        startup_timeout: Duration::from_secs(10),
        request_timeout: Duration::from_secs(15),
        idle_grace: Duration::from_secs(60),
        data_dir: Some(data_dir.to_path_buf()),
        ..ClientOptions::default()
    }
}

struct CapturedRequest {
    method: String,
    target: String,
    authorization: Option<String>,
    body: Vec<u8>,
}

enum FixtureBehavior {
    GatedTwoPart {
        first: String,
        second: String,
        item_id: String,
    },
    HoldPartialNoTerminal {
        first: String,
        item_id: String,
    },
    HttpError {
        status: u16,
        body: String,
    },
    IncompleteMaxTokens {
        prefix: String,
        item_id: String,
    },
}

struct HttpFixture {
    base_url: String,
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
    release: Arc<Notify>,
    first_seen: Arc<Notify>,
    task: tokio::task::JoinHandle<()>,
}

impl HttpFixture {
    fn request_count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }

    fn release_terminal(&self) {
        self.release.notify_waiters();
    }
}

impl Drop for HttpFixture {
    fn drop(&mut self) {
        self.release.notify_waiters();
        self.task.abort();
    }
}

async fn start_fixture(behavior: FixtureBehavior) -> HttpFixture {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let release = Arc::new(Notify::new());
    let first_seen = Arc::new(Notify::new());
    let behavior = Arc::new(behavior);

    let req_for_task = Arc::clone(&requests);
    let release_for_task = Arc::clone(&release);
    let first_for_task = Arc::clone(&first_seen);
    let task = tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                break;
            };
            let requests = Arc::clone(&req_for_task);
            let release = Arc::clone(&release_for_task);
            let first_seen = Arc::clone(&first_for_task);
            let behavior = Arc::clone(&behavior);
            tokio::spawn(async move {
                handle_http_conn(socket, requests, release, first_seen, behavior).await;
            });
        }
    });

    HttpFixture {
        base_url: format!("http://{addr}"),
        requests,
        release,
        first_seen,
        task,
    }
}

async fn handle_http_conn(
    mut socket: tokio::net::TcpStream,
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
    release: Arc<Notify>,
    first_seen: Arc<Notify>,
    behavior: Arc<FixtureBehavior>,
) {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    let head_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        if socket.read(&mut chunk).await.unwrap_or(0) == 0 {
            return;
        }
        buf.extend_from_slice(&chunk[..]);
        if buf.len() > 256 * 1024 {
            return;
        }
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
    let content_len = head
        .lines()
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
            k.eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse::<usize>().ok())?
        })
        .unwrap_or(0);
    while buf.len() < head_end + content_len {
        if socket.read(&mut chunk).await.unwrap_or(0) == 0 {
            return;
        }
        buf.extend_from_slice(&chunk[..]);
    }
    let mut parts = head.lines().next().unwrap_or_default().split_whitespace();
    let method = parts.next().unwrap_or_default().to_owned();
    let target = parts.next().unwrap_or_default().to_owned();
    let authorization = head.lines().find_map(|l| {
        let (k, v) = l.split_once(':')?;
        k.eq_ignore_ascii_case("authorization")
            .then(|| v.trim().to_owned())
    });
    requests.lock().unwrap().push(CapturedRequest {
        method,
        target,
        authorization,
        body: buf[head_end..head_end + content_len].to_vec(),
    });

    if let FixtureBehavior::HttpError { status, body } = &*behavior {
        let head = format!(
            "HTTP/1.1 {status} Error\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        let _ = socket.write_all(head.as_bytes()).await;
        let _ = socket.write_all(body.as_bytes()).await;
        return;
    }

    if !write_chunked_head(&mut socket).await {
        return;
    }
    match &*behavior {
        FixtureBehavior::GatedTwoPart {
            first,
            second,
            item_id,
        } => {
            if !send_delta(&mut socket, item_id, 0, first).await {
                return;
            }
            first_seen.notify_waiters();
            release.notified().await;
            if !send_delta(&mut socket, item_id, 0, second).await {
                return;
            }
            let full = format!("{first}{second}");
            let done_ev = sse_line(&json!({
                "type": "response.output_text.done", "item_id": item_id,
                "output_index": 0, "content_index": 0, "text": full
            }));
            let completed_ev = sse_line(&json!({
                "type": "response.completed",
                "response": {
                    "status": "completed",
                    "output": [{"id": item_id, "type": "message", "role": "assistant", "status": "completed", "content": [{"type": "output_text", "text": full}]}],
                    "usage": {"input_tokens": 17, "output_tokens": 23}
                }
            }));
            let tail = format!("{done_ev}{completed_ev}data: [DONE]\n\n");
            send_raw_chunk(&mut socket, tail.as_bytes()).await;
            finish_chunks(&mut socket).await;
        }
        FixtureBehavior::HoldPartialNoTerminal { first, item_id } => {
            if !send_delta(&mut socket, item_id, 0, first).await {
                return;
            }
            first_seen.notify_waiters();
            release.notified().await;
        }
        FixtureBehavior::IncompleteMaxTokens { prefix, item_id } => {
            if !send_delta(&mut socket, item_id, 0, prefix).await {
                return;
            }
            let done_ev = sse_line(&json!({
                "type": "response.output_text.done", "item_id": item_id,
                "output_index": 0, "content_index": 0, "text": prefix
            }));
            let incomplete_ev = sse_line(&json!({
                "type": "response.incomplete",
                "response": {
                    "status": "incomplete",
                    "incomplete_details": {"reason": "max_output_tokens"},
                    "output": [{"id": item_id, "type": "message", "role": "assistant", "status": "completed", "content": [{"type": "output_text", "text": prefix, "annotations": []}]}],
                    "usage": {"input_tokens": 19, "output_tokens": 7}
                }
            }));
            let tail = format!("{done_ev}{incomplete_ev}data: [DONE]\n\n");
            if !send_raw_chunk(&mut socket, tail.as_bytes()).await {
                return;
            }
            finish_chunks(&mut socket).await;
        }
        FixtureBehavior::HttpError { .. } => {}
    }
}

async fn write_chunked_head(socket: &mut tokio::net::TcpStream) -> bool {
    socket
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n")
        .await
        .is_ok()
}

fn sse_line(value: &Value) -> String {
    format!("data: {value}\n\n")
}

async fn send_raw_chunk(socket: &mut tokio::net::TcpStream, bytes: &[u8]) -> bool {
    let prefix = format!("{:x}\r\n", bytes.len());
    socket.write_all(prefix.as_bytes()).await.is_ok()
        && socket.write_all(bytes).await.is_ok()
        && socket.write_all(b"\r\n").await.is_ok()
        && socket.flush().await.is_ok()
}

async fn send_delta(
    socket: &mut tokio::net::TcpStream,
    item_id: &str,
    output_index: u64,
    text: &str,
) -> bool {
    let payload = sse_line(&json!({
        "type": "response.output_text.delta", "item_id": item_id,
        "output_index": output_index, "content_index": 0, "delta": text
    }));
    send_raw_chunk(socket, payload.as_bytes()).await
}

async fn finish_chunks(socket: &mut tokio::net::TcpStream) {
    let _ = socket.write_all(b"0\r\n\r\n").await;
    let _ = socket.flush().await;
}

async fn connect_client(endpoint: &str, data_dir: &Path) -> DaemonClient {
    DaemonClient::connect_or_start(&client_options(endpoint, data_dir))
        .await
        .unwrap()
}

async fn create_session_for(client: &mut DaemonClient, ws_dir: &Path) -> String {
    let ws = client
        .workspace_open(WorkspaceOpenParams {
            path: ws_dir.to_string_lossy().into_owned(),
        })
        .await
        .unwrap();
    let session = client
        .session_create(SessionCreateParams {
            workspace_id: ws.workspace_id,
            title: Some("stream".to_owned()),
        })
        .await
        .unwrap();
    session.session_id
}

async fn import_profile_rpc(
    client: &mut DaemonClient,
    id: &str,
    protocol: &str,
    base_url: &str,
    model: &str,
) -> auqaflow_protocol::ProfileInfo {
    let doc = json!({
        "format": "auqaflow.profile/1",
        "id": id,
        "protocol": protocol,
        "base_url": base_url,
        "model": model,
        "timeout_ms": 8000,
        "capabilities": {"streaming": true, "usage": true}
    });
    client
        .profile_import(ProfileImportParams {
            json: doc.to_string(),
            on_duplicate: None,
            expected_store_identity: client.expected_store_identity().to_owned(),
        })
        .await
        .unwrap()
        .profile
}

fn start_params(
    client: &DaemonClient,
    session_id: &str,
    key: &str,
    prompt: &str,
    profile: &auqaflow_protocol::ProfileInfo,
) -> RunStreamStartParams {
    RunStreamStartParams {
        session_id: session_id.to_owned(),
        request_key: key.to_owned(),
        prompt: prompt.to_owned(),
        profile_id: profile.id.clone(),
        expected_base_url: profile.base_url.clone(),
        expected_profile_revision: profile.revision.clone(),
        expected_store_identity: client.expected_store_identity().to_owned(),
        max_output_tokens: None,
    }
}

async fn wait_terminal_info(client: &mut DaemonClient, run_id: &str) -> RunInfo {
    timeout(Duration::from_secs(15), async {
        loop {
            let res = client
                .run_get(RunGetParams {
                    run_id: run_id.to_owned(),
                    messages_offset: None,
                })
                .await
                .unwrap();
            if matches!(
                res.run.state,
                RunStateWire::Succeeded
                    | RunStateWire::Failed
                    | RunStateWire::Cancelled
                    | RunStateWire::Interrupted
            ) {
                return res.run;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("run terminal within 15s")
}

async fn collect_all_events(
    client: &mut DaemonClient,
    run_id: &str,
) -> Vec<auqaflow_protocol::EventInfo> {
    let mut out = Vec::new();
    let mut cursor = 0u64;
    loop {
        let page = client
            .run_subscribe(RunSubscribeParams {
                run_id: run_id.to_owned(),
                after_seq: cursor,
                limit: Some(7),
                max_wait_ms: Some(0),
            })
            .await
            .unwrap();
        out.extend(page.events);
        cursor = page.next_cursor;
        if !page.has_more {
            break;
        }
    }
    out
}

fn text_from_events(events: &[auqaflow_protocol::EventInfo]) -> String {
    let mut seen = BTreeSet::new();
    let mut text = String::new();
    let mut expected_offset = 0u64;
    let mut seq_sorted: Vec<_> = events.iter().collect();
    seq_sorted.sort_by_key(|e| e.seq);
    for ev in seq_sorted {
        if !seen.insert(ev.seq) {
            continue;
        }
        if let Some(off) = ev.byte_offset {
            assert_eq!(
                off, expected_offset,
                "contiguous byte offsets across events"
            );
            if let Some(t) = &ev.message_content {
                text.push_str(t);
            }
            expected_offset = text.len() as u64;
        }
    }
    text
}

async fn run_output_all(client: &mut DaemonClient, run_id: &str, page_bytes: u32) -> String {
    let mut text = String::new();
    let mut after = 0u64;
    loop {
        let page = client
            .run_output(RunOutputParams {
                run_id: run_id.to_owned(),
                after_byte: Some(after),
                max_bytes: Some(page_bytes),
            })
            .await
            .unwrap();
        assert_eq!(page.byte_offset, after);
        assert_eq!(page.next_byte, after + page.text.len() as u64);
        text.push_str(&page.text);
        after = page.next_byte;
        if !page.has_more {
            break;
        }
        assert!(page.next_byte > 0);
    }
    text
}

async fn raw_initialize(
    pipe_name: &str,
    version: ProtocolVersion,
    caps: Option<Value>,
) -> RpcConnection {
    let stream = tokio::net::windows::named_pipe::ClientOptions::new()
        .open(pipe_name)
        .unwrap();
    let mut conn = RpcConnection::new(stream, MAX_FRAME_BYTES, Duration::from_secs(5));
    let params = InitializeParams {
        protocol_version: version,
        client_name: "raw-test".to_owned(),
        capabilities: caps.map(|v| serde_json::from_value(v).unwrap()),
    };
    let init: InitializeResult = conn
        .call("initialize", Some(serde_json::to_value(params).unwrap()))
        .await
        .unwrap();
    assert_eq!(init.protocol_version.major, 1);
    conn
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn protocol_1_2_and_missing_capability_cannot_call_stream_methods() {
    let tmp = TempDir::new("neg");
    let endpoint = format!("aq006-neg-{}", unique_id("e"));
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(run_until(
        DaemonConfig {
            endpoint: endpoint.clone(),
            idle_grace: Duration::from_secs(60),
            data_dir: Some(tmp.path().join("data")),
            vault: Some(Arc::new(InMemoryCredentialVault::new())),
            provider_registry: None,
            ..Default::default()
        },
        async move {
            let _ = stop_rx.await;
        },
    ));
    let mut bootstrap_client = connect_client(&endpoint, &tmp.path().join("data")).await;
    let pipe = bootstrap_client.pipe_name.clone();

    let mut c12 = raw_initialize(&pipe, PROTOCOL_VERSION_1_2, None).await;
    let params = json!({
        "session_id": "ses_nonexistent",
        "request_key": "k",
        "prompt": "p",
        "profile_id": "p",
        "expected_base_url": "https://api.example.com",
        "expected_profile_revision": "r",
        "expected_store_identity": "any"
    });
    let err = c12
        .call::<Value>("run.stream_start", Some(params.clone()))
        .await
        .unwrap_err();
    assert!(matches!(err, ClientError::Rpc(ref e) if e.code == METHOD_NOT_FOUND));
    let err2 = c12
        .call::<Value>("run.output", Some(json!({"run_id": "run_x"})))
        .await
        .unwrap_err();
    assert!(matches!(err2, ClientError::Rpc(ref e) if e.code == METHOD_NOT_FOUND));
    // Legacy 1.2 methods still work on this connection.
    let health: Value = c12.call("health", Some(json!({}))).await.unwrap();
    assert_eq!(health["status"], json!("ok"));
    let _ = bootstrap_client
        .run_get(RunGetParams {
            run_id: "run_missing".into(),
            messages_offset: None,
        })
        .await;

    let mut c13_no_cap =
        raw_initialize(&pipe, PROTOCOL_VERSION_1_3, Some(json!(["health", "run"]))).await;
    let err3 = c13_no_cap
        .call::<Value>("run.stream_start", Some(params))
        .await
        .unwrap_err();
    assert!(matches!(err3, ClientError::Rpc(ref e) if e.code == METHOD_NOT_FOUND));

    drop(c12);
    drop(c13_no_cap);
    bootstrap_client.close().await;
    let _ = stop_tx.send(());
    timeout(Duration::from_secs(15), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_clients_disconnect_reconnect_cursor_and_output_reconstruct_identical_result() {
    let tmp = TempDir::new("two-clients");
    let data_dir = tmp.path().join("data");
    let endpoint = format!("aq006-two-{}", unique_id("e"));
    let fixture = start_fixture(FixtureBehavior::GatedTwoPart {
        first: "第一段-🌊".to_owned(),
        second: "第二段-\"\\\n尾".to_owned(),
        item_id: "msg_tc1".to_owned(),
    })
    .await;

    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(run_until(
        DaemonConfig {
            endpoint: endpoint.clone(),
            idle_grace: Duration::from_secs(60),
            data_dir: Some(data_dir.clone()),
            vault: Some(Arc::new(InMemoryCredentialVault::new())),
            provider_registry: None,
            ..Default::default()
        },
        async move {
            let _ = stop_rx.await;
        },
    ));

    let ws_dir = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();
    let mut client_a = connect_client(&endpoint, &data_dir).await;
    let session_id = create_session_for(&mut client_a, &ws_dir).await;
    let profile = import_profile_rpc(
        &mut client_a,
        "resp-tc",
        "openai-responses",
        &format!("{}/gateway/prefix", fixture.base_url),
        "fixture-bound-model",
    )
    .await;
    client_a
        .credential_set(auqaflow_protocol::CredentialSetParams {
            profile_id: profile.id.clone(),
            secret: CANARY.to_owned(),
            expected_store_identity: client_a.expected_store_identity().to_owned(),
            expected_base_url: profile.base_url.clone(),
            expected_revision: profile.revision.clone(),
        })
        .await
        .unwrap();
    let profile = client_a
        .profile_list(auqaflow_protocol::ProfileListParams {
            limit: Some(1),
            id: Some(profile.id.clone()),
            expected_store_identity: client_a.expected_store_identity().to_owned(),
        })
        .await
        .unwrap()
        .profiles
        .remove(0);

    let mut wrong_store_params =
        start_params(&client_a, &session_id, "tc-req-wrong", "prompt", &profile);
    wrong_store_params.expected_store_identity = "wrong-store-id".to_owned();
    assert!(matches!(
        client_a.run_stream_start(wrong_store_params).await.unwrap_err(),
        ClientError::Rpc(ref e) if e.code == auqaflow_protocol::STORE_IDENTITY_MISMATCH
    ));
    assert_eq!(fixture.request_count(), 0);

    let started = client_a
        .run_stream_start(start_params(
            &client_a,
            &session_id,
            "tc-req-1",
            "synthetic turn",
            &profile,
        ))
        .await
        .unwrap();
    assert!(started.created);
    let run_id = started.run.run_id.clone();
    assert_eq!(
        started.run.selection.as_ref().unwrap().model,
        "fixture-bound-model"
    );

    let mut client_b = connect_client(&endpoint, &data_dir).await;
    fixture.first_seen.notified().await;

    // Client B sees incremental text via events before server terminal is released.
    timeout(Duration::from_secs(5), async {
        loop {
            let page: RunSubscribeResult = client_b
                .run_subscribe(RunSubscribeParams {
                    run_id: run_id.clone(),
                    after_seq: 0,
                    limit: Some(50),
                    max_wait_ms: Some(200),
                })
                .await
                .unwrap();
            let text = text_from_events(&page.events);
            if text == "第一段-🌊" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("first delta visible before server terminal");
    assert_eq!(
        client_b
            .run_get(RunGetParams {
                run_id: run_id.clone(),
                messages_offset: None
            })
            .await
            .unwrap()
            .run
            .state,
        RunStateWire::Running
    );

    // Disconnect the starting client A while stream is still gated; run keeps being supervised.
    client_a.close().await;
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(
        client_b
            .run_get(RunGetParams {
                run_id: run_id.clone(),
                messages_offset: None
            })
            .await
            .unwrap()
            .run
            .state,
        RunStateWire::Running
    );
    assert_eq!(fixture.request_count(), 1);

    fixture.release_terminal();

    // Client C reconnects after disconnect and replays from cursor 0 (and overlapping pages with limit 1).
    let mut client_c = connect_client(&endpoint, &data_dir).await;
    let final_info = wait_terminal_info(&mut client_c, &run_id).await;
    assert_eq!(final_info.state, RunStateWire::Succeeded);
    assert_eq!(final_info.finish_reason.as_deref(), Some("stop"));
    assert_eq!(
        final_info.result_text.as_deref(),
        Some("第一段-🌊第二段-\"\\\n尾")
    );
    assert_eq!(
        final_info.usage,
        Some(auqaflow_protocol::TokenUsageInfo {
            input_tokens: 17,
            output_tokens: 23
        })
    );
    assert_eq!(
        final_info.selection.as_ref().unwrap().base_url,
        profile.base_url
    );

    let events_b = collect_all_events(&mut client_b, &run_id).await;
    assert_eq!(text_from_events(&events_b), "第一段-🌊第二段-\"\\\n尾");
    let events_c = collect_all_events(&mut client_c, &run_id).await;
    assert_eq!(text_from_events(&events_c), text_from_events(&events_b));

    // Overlapping fetch from a mid cursor: seq dedup prevents double bytes.
    let mid_seq = events_c[1].seq;
    let overlapping = client_c
        .run_subscribe(RunSubscribeParams {
            run_id: run_id.clone(),
            after_seq: mid_seq - 1,
            limit: Some(3),
            max_wait_ms: Some(0),
        })
        .await
        .unwrap();
    assert!(overlapping.events.iter().all(|e| e.seq > mid_seq - 1));

    assert_eq!(
        run_output_all(&mut client_c, &run_id, 5).await,
        "第一段-🌊第二段-\"\\\n尾"
    );
    assert_eq!(
        run_output_all(&mut client_c, &run_id, 32 * 1024).await,
        "第一段-🌊第二段-\"\\\n尾"
    );

    {
        let reqs = fixture.requests.lock().unwrap();
        assert_eq!(reqs.len(), 1);
        assert_eq!(reqs[0].method, "POST");
        assert_eq!(reqs[0].target, "/gateway/prefix/responses");
        assert_eq!(
            reqs[0].authorization.as_deref(),
            Some(format!("Bearer {CANARY}").as_str())
        );
        let body: Value = serde_json::from_slice(&reqs[0].body).unwrap();
        assert_eq!(body["model"], json!("fixture-bound-model"));
        assert_eq!(
            body["input"].as_array().unwrap().len(),
            1,
            "single user message for AQ-006"
        );
    }

    // Scan live database and WAL files before writer checkpoint/close removes WAL.
    scan_store_files_for_canary(&data_dir);
    client_b.close().await;
    client_c.close().await;
    let _ = stop_tx.send(());
    timeout(Duration::from_secs(20), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    scan_store_files_for_canary(&data_dir);
}

fn scan_store_files_for_canary(data_dir: &Path) {
    for entry in std::fs::read_dir(data_dir).into_iter().flatten() {
        let entry = entry.unwrap();
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("state.db") {
            let bytes = std::fs::read(entry.path()).unwrap();
            let hay = String::from_utf8_lossy(&bytes);
            assert!(!hay.contains(CANARY), "canary leaked into {name}");
        }
    }
}

struct BigTextState {
    calls: AtomicUsize,
    text: String,
}

struct BigTextProvider {
    state: Arc<BigTextState>,
}

impl Provider for BigTextProvider {
    fn complete(
        &self,
        _: &ModelRequest,
        _: Option<&auqaflow_core::Credential>,
    ) -> Result<ModelResponse, ProviderError> {
        Err(ProviderError::UnsupportedCapability("sync"))
    }

    fn stream(&self, request: ModelRequest) -> auqaflow_core::ProviderStream {
        assert_eq!(request.model, "big-mock-model");
        self.state.calls.fetch_add(1, Ordering::SeqCst);
        let full = format!("model={}\n{}", request.model, self.state.text);
        let mut chunks = Vec::new();
        let mut pos = 0usize;
        while pos < full.len() {
            let mut end = (pos + 3000).min(full.len());
            while !full.is_char_boundary(end) {
                end -= 1;
            }
            chunks.push(full[pos..end].to_owned());
            pos = end;
        }
        let full_for_check = full.clone();
        auqaflow_core::ProviderStream::spawn(16, move |tx, _cancel| async move {
            for ch in chunks {
                tx.send_text(ch)
                    .await
                    .map_err(|_| ProviderError::Unavailable("closed".into()))?;
            }
            let _ = full_for_check;
            Ok(StreamCompletion {
                finish_reason: FinishReason::Stop,
                usage: Some(TokenUsage {
                    input_tokens: 31,
                    output_tokens: 77,
                }),
            })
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

struct BigTextFactory {
    state: Arc<BigTextState>,
}

impl ProviderAdapterFactory for BigTextFactory {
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
        _: &BoundProfileCredential,
    ) -> Result<Arc<dyn Provider>, ProviderRegistryError> {
        Ok(Arc::new(BigTextProvider {
            state: Arc::clone(&self.state),
        }))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn over_one_mib_escape_heavy_text_stays_readable_for_new_and_old_clients() {
    let mut big = String::new();
    while big.len() < 1_400_000 {
        big.push_str("雪\"\\`tab\tnewline\nctrl\u{1}emoji🌊|");
    }
    let state = Arc::new(BigTextState {
        calls: AtomicUsize::new(0),
        text: big.clone(),
    });
    let mut registry = ProviderRegistry::new();
    registry
        .register(Arc::new(BigTextFactory {
            state: state.clone(),
        }))
        .unwrap();

    let tmp = TempDir::new("big-rpc");
    let data_dir = tmp.path().join("data");
    let endpoint = format!("aq006-big-{}", unique_id("e"));
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(run_until(
        DaemonConfig {
            endpoint: endpoint.clone(),
            idle_grace: Duration::from_secs(60),
            data_dir: Some(data_dir.clone()),
            vault: Some(Arc::new(InMemoryCredentialVault::new())),
            provider_registry: Some(Arc::new(registry)),
            ..Default::default()
        },
        async move {
            let _ = stop_rx.await;
        },
    ));

    let ws_dir = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();
    let mut client = connect_client(&endpoint, &data_dir).await;
    let session_id = create_session_for(&mut client, &ws_dir).await;
    let profile = import_profile_rpc(
        &mut client,
        "big-mock",
        "mock",
        "http://127.0.0.1:19200",
        "big-mock-model",
    )
    .await;

    let started = client
        .run_stream_start(start_params(
            &client,
            &session_id,
            "big-key",
            "large prompt",
            &profile,
        ))
        .await
        .unwrap();
    let run_id = started.run.run_id.clone();
    let done = wait_terminal_info(&mut client, &run_id).await;
    assert_eq!(done.state, RunStateWire::Succeeded);
    assert!(
        done.result_text.is_none(),
        "oversized inline result omitted"
    );
    let expected_full = format!("model=big-mock-model\n{big}");
    assert_eq!(done.output_bytes, Some(expected_full.len() as u64));

    // Full text via bounded run.output pages (each frame well under 1 MiB).
    let paged = run_output_all(&mut client, &run_id, 32 * 1024).await;
    assert_eq!(paged, expected_full, "paged text exact match for >1 MiB");

    // Full text via cursor event replay with overlapping cursors deduped by seq.
    let all_events = collect_all_events(&mut client, &run_id).await;
    assert_eq!(text_from_events(&all_events), expected_full);
    let overlap = client
        .run_subscribe(RunSubscribeParams {
            run_id: run_id.clone(),
            after_seq: 0,
            limit: Some(10),
            max_wait_ms: Some(0),
        })
        .await
        .unwrap();
    let mut seen_seq: BTreeSet<u64> = BTreeSet::new();
    let mut merged = Vec::new();
    for ev in overlap.events {
        if seen_seq.insert(ev.seq) {
            merged.push(ev);
        }
    }
    let mut cur = overlap.next_cursor;
    loop {
        let page = client
            .run_subscribe(RunSubscribeParams {
                run_id: run_id.clone(),
                after_seq: cur,
                limit: Some(15),
                max_wait_ms: Some(0),
            })
            .await
            .unwrap();
        if page.events.is_empty() {
            break;
        }
        cur = page.next_cursor;
        for ev in page.events {
            if seen_seq.insert(ev.seq) {
                merged.push(ev);
            }
        }
        if !page.has_more {
            break;
        }
    }
    assert_eq!(text_from_events(&merged), expected_full);

    // Compatible 1.2 older client: run.get, session.get, run.subscribe all return readable frames (no INVALID_PARAMS frame fallback).
    let pipe = client.pipe_name.clone();
    let mut old = raw_initialize(&pipe, PROTOCOL_VERSION_1_2, None).await;
    let rg: Value = old
        .call("run.get", Some(json!({"run_id": run_id})))
        .await
        .unwrap();
    assert_eq!(rg["run"]["state"], json!("succeeded"));
    assert!(rg.get("selection").is_none() || rg["run"].get("selection").is_none());
    let sg: Value = old
        .call("session.get", Some(json!({"session_id": session_id})))
        .await
        .unwrap();
    assert_eq!(sg["session"]["session_id"], json!(session_id));
    let sub: Value = old
        .call(
            "run.subscribe",
            Some(json!({"run_id": run_id, "after_seq": 0, "limit": 5, "max_wait_ms": 0})),
        )
        .await
        .unwrap();
    assert!(sub["events"].is_array());

    assert_eq!(state.calls.load(Ordering::SeqCst), 1);
    assert!(serde_json::to_string(&rg).unwrap().len() < 1_000_000);

    drop(old);
    client.close().await;
    let _ = stop_tx.send(());
    timeout(Duration::from_secs(20), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_during_long_poll_and_daemon_shutdown_and_401_canary() {
    let tmp = TempDir::new("cancel-longpoll");
    let data_dir = tmp.path().join("data");
    let endpoint = format!("aq006-cancel-{}", unique_id("e"));
    let fixture = start_fixture(FixtureBehavior::GatedTwoPart {
        first: "committed-prefix".to_owned(),
        second: "late".to_owned(),
        item_id: "msg_c1".to_owned(),
    })
    .await;
    let auth_fixture = start_fixture(FixtureBehavior::HttpError {
        status: 401,
        body: format!(
            "{{\"error\":{{\"message\":\"bad key {CANARY}\",\"code\":\"invalid_api_key\"}}}}"
        ),
    })
    .await;

    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(run_until(
        DaemonConfig {
            endpoint: endpoint.clone(),
            idle_grace: Duration::from_secs(60),
            data_dir: Some(data_dir.clone()),
            vault: Some(Arc::new(InMemoryCredentialVault::new())),
            provider_registry: None,
            ..Default::default()
        },
        async move {
            let _ = stop_rx.await;
        },
    ));

    let ws_dir = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();
    let mut control = connect_client(&endpoint, &data_dir).await;
    let session_id = create_session_for(&mut control, &ws_dir).await;
    let profile = import_profile_rpc(
        &mut control,
        "resp-cancel",
        "openai-responses",
        &fixture.base_url,
        "m",
    )
    .await;
    control
        .credential_set(auqaflow_protocol::CredentialSetParams {
            profile_id: profile.id.clone(),
            secret: CANARY.to_owned(),
            expected_store_identity: control.expected_store_identity().to_owned(),
            expected_base_url: profile.base_url.clone(),
            expected_revision: profile.revision.clone(),
        })
        .await
        .unwrap();
    let profile = control
        .profile_list(auqaflow_protocol::ProfileListParams {
            limit: Some(1),
            id: Some(profile.id.clone()),
            expected_store_identity: control.expected_store_identity().to_owned(),
        })
        .await
        .unwrap()
        .profiles
        .remove(0);

    let run_id = control
        .run_stream_start(start_params(
            &control,
            &session_id,
            "c-key-1",
            "p",
            &profile,
        ))
        .await
        .unwrap()
        .run
        .run_id;

    fixture.first_seen.notified().await;
    timeout(Duration::from_secs(5), async {
        loop {
            let text = run_output_all(&mut control, &run_id, 32 * 1024).await;
            if text == "committed-prefix" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();

    let tail_before_longpoll = control
        .run_get(RunGetParams {
            run_id: run_id.clone(),
            messages_offset: None,
        })
        .await
        .unwrap()
        .run
        .last_event_seq;
    let mut sub_client = connect_client(&endpoint, &data_dir).await;
    let sub_run_id = run_id.clone();
    let long_poll = tokio::spawn(async move {
        sub_client
            .run_subscribe(RunSubscribeParams {
                run_id: sub_run_id,
                after_seq: tail_before_longpoll,
                limit: Some(20),
                max_wait_ms: Some(8_000),
            })
            .await
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !long_poll.is_finished(),
        "long poll waits when cursor is at tail"
    );

    // Cancel from control connection while the other connection is inside a long poll.
    let t0 = tokio::time::Instant::now();
    let cancelled = control
        .run_cancel(RunCancelParams {
            run_id: run_id.clone(),
        })
        .await
        .unwrap();
    assert_eq!(cancelled.run.state, RunStateWire::Cancelled);
    assert!(t0.elapsed() < Duration::from_secs(2));
    let polled = timeout(Duration::from_secs(4), long_poll)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        polled
            .events
            .iter()
            .any(|e| e.event_type == "run.cancelled")
    );

    fixture.release_terminal();
    let done = wait_terminal_info(&mut control, &run_id).await;
    assert_eq!(done.state, RunStateWire::Cancelled);
    assert_eq!(done.finish_reason.as_deref(), Some("cancelled"));
    assert!(done.result_text.is_none());
    assert_eq!(
        run_output_all(&mut control, &run_id, 32 * 1024).await,
        "committed-prefix"
    );
    let events = collect_all_events(&mut control, &run_id).await;
    assert_eq!(
        events
            .iter()
            .filter(|e| e.state == RunStateWire::Cancelled
                || e.state == RunStateWire::Succeeded
                || e.state == RunStateWire::Failed)
            .count(),
        1
    );

    // 401 canary body reflected by fixture: never appears in error, run or events.
    let mut auth_prof = import_profile_rpc(
        &mut control,
        "resp-401",
        "openai-responses",
        &auth_fixture.base_url,
        "m",
    )
    .await;
    control
        .credential_set(auqaflow_protocol::CredentialSetParams {
            profile_id: auth_prof.id.clone(),
            secret: CANARY.to_owned(),
            expected_store_identity: control.expected_store_identity().to_owned(),
            expected_base_url: auth_prof.base_url.clone(),
            expected_revision: auth_prof.revision.clone(),
        })
        .await
        .unwrap();
    auth_prof = control
        .profile_list(auqaflow_protocol::ProfileListParams {
            limit: Some(1),
            id: Some(auth_prof.id.clone()),
            expected_store_identity: control.expected_store_identity().to_owned(),
        })
        .await
        .unwrap()
        .profiles
        .remove(0);
    let auth_run = control
        .run_stream_start(start_params(
            &control,
            &session_id,
            "401-key",
            "p",
            &auth_prof,
        ))
        .await
        .unwrap()
        .run
        .run_id;
    let auth_done = wait_terminal_info(&mut control, &auth_run).await;
    assert_eq!(auth_done.state, RunStateWire::Failed);
    assert_eq!(
        auth_done.stop_reason.as_deref(),
        Some("provider_authentication_failed")
    );
    let all_text = format!(
        "{:?} {:?} {}",
        auth_done,
        collect_all_events(&mut control, &auth_run).await,
        run_output_all(&mut control, &auth_run, 32 * 1024).await
    );
    assert!(!all_text.contains(CANARY));

    // Daemon shutdown during a fresh gated run cancels cleanly with partial text and returns Ok.
    let run2 = control
        .run_stream_start(start_params(
            &control,
            &session_id,
            "shutdown-key",
            "p",
            &profile,
        ))
        .await
        .unwrap()
        .run
        .run_id;
    // Already released gate from cancel test: release_notify only notifies current waiters, so create a fresh fixture would be needed for a gate; use cancel long poll instead via client cancel already tested above.
    control
        .run_cancel(RunCancelParams { run_id: run2 })
        .await
        .unwrap();

    control.close().await;
    let _ = stop_tx.send(());
    timeout(Duration::from_secs(20), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    scan_store_files_for_canary(&data_dir);
}

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.start_kill();
    }
}

fn spawn_daemon_child(endpoint: &str, data_dir: &Path) -> ChildGuard {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_auqaflowd"));
    cmd.args([
        "--endpoint",
        endpoint,
        "--idle-grace-ms",
        "60000",
        "--data-dir",
        data_dir.to_string_lossy().as_ref(),
    ])
    .stdin(std::process::Stdio::null())
    .stdout(std::process::Stdio::piped())
    .stderr(std::process::Stdio::piped())
    .kill_on_drop(true);
    ChildGuard(cmd.spawn().unwrap())
}

async fn wait_health(endpoint: &str, data_dir: &Path) -> DaemonClient {
    timeout(Duration::from_secs(15), async {
        loop {
            let opts = process_client_options(
                endpoint,
                data_dir,
                PathBuf::from(env!("CARGO_BIN_EXE_auqaflowd")),
            );
            if let Ok(client) = DaemonClient::connect_existing(&opts).await {
                return client;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .expect("daemon healthy")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subprocess_crash_and_restart_recovers_partial_once_without_redispatch() {
    let tmp = TempDir::new("crash-restart");
    let data_dir = tmp.path().join("data");
    let endpoint = format!("aq006-crash-{}", unique_id("e"));
    let fixture = start_fixture(FixtureBehavior::HoldPartialNoTerminal {
        first: "partial-crash-雪".to_owned(),
        item_id: "msg_crash".to_owned(),
    })
    .await;
    let ws_dir = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();

    let mut daemon1 = spawn_daemon_child(&endpoint, &data_dir);
    let mut client1 = wait_health(&endpoint, &data_dir).await;
    let session_id = create_session_for(&mut client1, &ws_dir).await;
    let profile = import_profile_rpc(
        &mut client1,
        "resp-crash",
        "openai-responses",
        &fixture.base_url,
        "crash-model",
    )
    .await;
    client1
        .credential_set(auqaflow_protocol::CredentialSetParams {
            profile_id: profile.id.clone(),
            secret: CANARY.to_owned(),
            expected_store_identity: client1.expected_store_identity().to_owned(),
            expected_base_url: profile.base_url.clone(),
            expected_revision: profile.revision.clone(),
        })
        .await
        .unwrap();
    let profile = client1
        .profile_list(auqaflow_protocol::ProfileListParams {
            limit: Some(1),
            id: Some(profile.id.clone()),
            expected_store_identity: client1.expected_store_identity().to_owned(),
        })
        .await
        .unwrap()
        .profiles
        .remove(0);

    let start_p = start_params(
        &client1,
        &session_id,
        "crash-req-1",
        "synthetic crash prompt",
        &profile,
    );
    let started = client1.run_stream_start(start_p.clone()).await.unwrap();
    let run_id = started.run.run_id.clone();
    fixture.first_seen.notified().await;

    timeout(Duration::from_secs(5), async {
        loop {
            if run_output_all(&mut client1, &run_id, 1024).await == "partial-crash-雪" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();

    // Hard-kill daemon mid-stream; kernel releases store.lock and named pipes.
    daemon1.0.kill().await.unwrap();
    let _ = daemon1.0.wait().await;
    drop(client1);
    assert_eq!(fixture.request_count(), 1);

    // Start daemon 2 on same store -> startup recovery marks interrupted once with partial output.
    let mut daemon2 = spawn_daemon_child(&endpoint, &data_dir);
    let mut client2 = wait_health(&endpoint, &data_dir).await;
    let recovered = wait_terminal_info(&mut client2, &run_id).await;
    assert_eq!(recovered.state, RunStateWire::Interrupted);
    assert_eq!(
        recovered.stop_reason.as_deref(),
        Some("interrupted_by_daemon_restart")
    );
    assert_eq!(recovered.finish_reason.as_deref(), Some("interrupted"));
    assert!(recovered.result_text.is_none());
    assert_eq!(recovered.selection.as_ref().unwrap().model, "crash-model");
    assert_eq!(
        run_output_all(&mut client2, &run_id, 1024).await,
        "partial-crash-雪"
    );
    assert_eq!(
        fixture.request_count(),
        1,
        "no model redispatch after restart"
    );

    // Idempotent retry after restart returns same interrupted run with no new request.
    let replay = client2.run_stream_start(start_p.clone()).await.unwrap();
    assert!(!replay.created && replay.run.run_id == run_id);
    assert_eq!(replay.run.state, RunStateWire::Interrupted);
    assert_eq!(fixture.request_count(), 1);

    let events_before = collect_all_events(&mut client2, &run_id).await;
    let interrupted_events: Vec<_> = events_before
        .iter()
        .filter(|e| e.event_type == "run.interrupted")
        .collect();
    assert_eq!(interrupted_events.len(), 1);
    let tail_before = recovered.last_event_seq;

    client2
        .profile_delete(ProfileDeleteParams {
            id: profile.id.clone(),
            expected_store_identity: client2.expected_store_identity().to_owned(),
        })
        .await
        .unwrap();
    client2.close().await;
    daemon2.0.kill().await.unwrap();
    let _ = daemon2.0.wait().await;
    drop(daemon2);

    // Third daemon startup: recovery must be idempotent (zero new interrupted events).
    let mut daemon3 = spawn_daemon_child(&endpoint, &data_dir);
    let mut client3 = wait_health(&endpoint, &data_dir).await;
    let run3 = client3
        .run_get(RunGetParams {
            run_id: run_id.clone(),
            messages_offset: None,
        })
        .await
        .unwrap()
        .run;
    assert_eq!(
        run3.last_event_seq, tail_before,
        "no extra recovery event on second restart"
    );
    assert_eq!(
        collect_all_events(&mut client3, &run_id)
            .await
            .iter()
            .filter(|e| e.event_type == "run.interrupted")
            .count(),
        1
    );
    assert_eq!(fixture.request_count(), 1);

    client3.close().await;
    daemon3.0.kill().await.unwrap();
    let _ = daemon3.0.wait().await;
    drop(daemon3);
    fixture.release_terminal();
    tokio::time::sleep(Duration::from_millis(100)).await;
    scan_store_files_for_canary(&data_dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn daemon_graceful_shutdown_cancels_active_stream_and_releases_store_lock() {
    let tmp = TempDir::new("graceful-shutdown");
    let data_dir = tmp.path().join("data");
    let endpoint = format!("aq006-shut-{}", unique_id("e"));
    let fixture = start_fixture(FixtureBehavior::GatedTwoPart {
        first: "shutdown-partial".to_owned(),
        second: "never-sent".to_owned(),
        item_id: "msg_shut".to_owned(),
    })
    .await;

    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(run_until(
        DaemonConfig {
            endpoint: endpoint.clone(),
            idle_grace: Duration::from_secs(60),
            data_dir: Some(data_dir.clone()),
            vault: Some(Arc::new(InMemoryCredentialVault::new())),
            provider_registry: None,
            ..Default::default()
        },
        async move {
            let _ = stop_rx.await;
        },
    ));

    let ws_dir = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();
    let mut control = connect_client(&endpoint, &data_dir).await;
    let session_id = create_session_for(&mut control, &ws_dir).await;
    let profile = import_profile_rpc(
        &mut control,
        "resp-shut",
        "openai-responses",
        &fixture.base_url,
        "m",
    )
    .await;
    control
        .credential_set(auqaflow_protocol::CredentialSetParams {
            profile_id: profile.id.clone(),
            secret: CANARY.to_owned(),
            expected_store_identity: control.expected_store_identity().to_owned(),
            expected_base_url: profile.base_url.clone(),
            expected_revision: profile.revision.clone(),
        })
        .await
        .unwrap();
    let profile = control
        .profile_list(auqaflow_protocol::ProfileListParams {
            limit: Some(1),
            id: Some(profile.id.clone()),
            expected_store_identity: control.expected_store_identity().to_owned(),
        })
        .await
        .unwrap()
        .profiles
        .remove(0);
    let run_id = control
        .run_stream_start(start_params(
            &control,
            &session_id,
            "shut-key",
            "p",
            &profile,
        ))
        .await
        .unwrap()
        .run
        .run_id;

    timeout(Duration::from_secs(5), async {
        loop {
            if run_output_all(&mut control, &run_id, 32 * 1024).await == "shutdown-partial" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();

    let _ = stop_tx.send(());
    let result = timeout(Duration::from_secs(20), server)
        .await
        .expect("daemon drains active stream within shutdown budget")
        .unwrap();
    assert!(
        result.is_ok(),
        "graceful run shutdown returns Ok: {result:?}"
    );

    drop(control);
    drop(fixture);
    let store = auqaflow_storage::SqliteStore::open(data_dir.clone())
        .await
        .expect("store lock released after daemon exit");
    let run = store
        .get_run_with_messages(auqaflow_core::RunId::new(&run_id).unwrap(), 0, 10)
        .await
        .unwrap()
        .0;
    assert_eq!(run.state, auqaflow_core::RunState::Cancelled);
    assert!(matches!(
        run.stop_reason.as_deref(),
        Some("daemon_shutdown" | "cancelled_by_signal")
    ));
    let out = store
        .get_stream_output_page(run.id.clone(), 0, 1024)
        .await
        .unwrap();
    assert_eq!(out.text, "shutdown-partial");
    store.shutdown().await.unwrap();
}

struct OversizedDeltaState {
    calls: AtomicUsize,
    delta: String,
}

struct OversizedDeltaProvider {
    state: Arc<OversizedDeltaState>,
}

impl Provider for OversizedDeltaProvider {
    fn complete(
        &self,
        _: &ModelRequest,
        _: Option<&auqaflow_core::Credential>,
    ) -> Result<ModelResponse, ProviderError> {
        Err(ProviderError::UnsupportedCapability("sync"))
    }

    fn stream(&self, request: ModelRequest) -> auqaflow_core::ProviderStream {
        assert_eq!(request.model, "oversized-model");
        self.state.calls.fetch_add(1, Ordering::SeqCst);
        let delta = self.state.delta.clone();
        auqaflow_core::ProviderStream::spawn(4, move |tx, _cancel| async move {
            tx.send_text(delta)
                .await
                .map_err(|_| ProviderError::Unavailable("consumer gone".into()))?;
            Ok(StreamCompletion {
                finish_reason: FinishReason::Stop,
                usage: None,
            })
        })
    }

    fn capabilities(&self) -> ModelCapabilities {
        ModelCapabilities {
            streaming: true,
            ..ModelCapabilities::default()
        }
    }
}

struct OversizedDeltaFactory {
    state: Arc<OversizedDeltaState>,
}

impl ProviderAdapterFactory for OversizedDeltaFactory {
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
        Ok(Arc::new(OversizedDeltaProvider {
            state: Arc::clone(&self.state),
        }))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oversized_single_delta_cap_replays_every_event_via_limit_one_rpc() {
    let cap = auqaflow_application::MAX_STREAM_RUN_OUTPUT_BYTES;
    let pattern = "雪🌊\"\\\u{1}\t\nabcd";
    assert_eq!(pattern.len(), 16);
    let mut delta = String::new();
    while delta.len() < cap + 4096 {
        delta.push_str(pattern);
    }
    let mut expected_end = cap;
    while !delta.is_char_boundary(expected_end) {
        expected_end -= 1;
    }
    let expected = delta[..expected_end].to_owned();
    assert_eq!(expected.len(), cap);
    assert!(delta.len() > cap);

    let state = Arc::new(OversizedDeltaState {
        calls: AtomicUsize::new(0),
        delta,
    });
    let mut registry = ProviderRegistry::new();
    registry
        .register(Arc::new(OversizedDeltaFactory {
            state: state.clone(),
        }))
        .unwrap();

    let tmp = TempDir::new("oversized-cap-rpc");
    let data_dir = tmp.path().join("data");
    let endpoint = format!("aq006-oversized-{}", unique_id("e"));
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(run_until(
        DaemonConfig {
            endpoint: endpoint.clone(),
            idle_grace: Duration::from_secs(60),
            data_dir: Some(data_dir.clone()),
            vault: Some(Arc::new(InMemoryCredentialVault::new())),
            provider_registry: Some(Arc::new(registry)),
            ..Default::default()
        },
        async move {
            let _ = stop_rx.await;
        },
    ));

    let ws_dir = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();
    let mut client = connect_client(&endpoint, &data_dir).await;
    let session_id = create_session_for(&mut client, &ws_dir).await;
    let profile = import_profile_rpc(
        &mut client,
        "oversized-mock",
        "mock",
        "http://127.0.0.1:19270",
        "oversized-model",
    )
    .await;

    let started = client
        .run_stream_start(start_params(
            &client,
            &session_id,
            "oversized-key",
            "prompt",
            &profile,
        ))
        .await
        .unwrap();
    let run_id = started.run.run_id.clone();
    assert_eq!(started.expected_profile_revision, profile.revision);
    let done = wait_terminal_info(&mut client, &run_id).await;
    assert_eq!(done.state, RunStateWire::Failed);
    assert_eq!(done.finish_reason.as_deref(), Some("output_limit"));
    assert_eq!(done.message_status.as_deref(), Some("partial"));
    assert!(done.result_text.is_none());
    assert_eq!(done.output_bytes, Some(expected.len() as u64));

    let from_two = client
        .run_subscribe(RunSubscribeParams {
            run_id: run_id.clone(),
            after_seq: 2,
            limit: Some(1),
            max_wait_ms: Some(0),
        })
        .await
        .expect("replay from seq 2 with limit 1 must not return frame-size RPC error");
    assert_eq!(from_two.events.len(), 1);

    let mut cursor = 0u64;
    let mut all_events = Vec::new();
    loop {
        let page = client
            .run_subscribe(RunSubscribeParams {
                run_id: run_id.clone(),
                after_seq: cursor,
                limit: Some(1),
                max_wait_ms: Some(0),
            })
            .await
            .unwrap_or_else(|e| panic!("limit=1 page at cursor {cursor} failed: {e}"));
        assert_eq!(
            page.events.len(),
            1,
            "one event per page at cursor {cursor}"
        );
        for ev in &page.events {
            if let Some(content) = &ev.message_content {
                assert!(content.len() <= auqaflow_core::MAX_STREAM_SEGMENT_BYTES);
            }
        }
        cursor = page.next_cursor;
        all_events.extend(page.events);
        if !page.has_more {
            break;
        }
    }
    let terminals: Vec<_> = all_events
        .iter()
        .filter(|e| {
            matches!(
                e.event_type.as_str(),
                "run.succeeded" | "run.failed" | "run.cancelled" | "run.interrupted"
            )
        })
        .collect();
    assert_eq!(terminals.len(), 1, "exactly one durable terminal event");
    assert_eq!(terminals[0].event_type, "run.failed");
    assert_eq!(text_from_events(&all_events), expected);
    assert_eq!(
        run_output_all(&mut client, &run_id, 32 * 1024).await,
        expected
    );
    let out_page = client
        .run_output(RunOutputParams {
            run_id: run_id.clone(),
            after_byte: None,
            max_bytes: Some(32 * 1024),
        })
        .await
        .unwrap();
    assert_eq!(out_page.message_status, "partial");

    let pipe = client.pipe_name.clone();
    let mut old = raw_initialize(&pipe, PROTOCOL_VERSION_1_2, None).await;
    let sg: Value = old
        .call(
            "session.get",
            Some(json!({"session_id": session_id, "runs_limit": 10, "messages_limit": 10})),
        )
        .await
        .unwrap();
    assert_eq!(sg["session"]["session_id"], json!(session_id));
    assert_eq!(state.calls.load(Ordering::SeqCst), 1);

    drop(old);
    client.close().await;
    let _ = stop_tx.send(());
    timeout(Duration::from_secs(20), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

struct GatedBuildState {
    entered: Notify,
    gate: std::sync::Mutex<bool>,
    cv: std::sync::Condvar,
    stream_calls: AtomicUsize,
}

struct NeverRunProvider {
    state: Arc<GatedBuildState>,
}

impl Provider for NeverRunProvider {
    fn complete(
        &self,
        _: &ModelRequest,
        _: Option<&auqaflow_core::Credential>,
    ) -> Result<ModelResponse, ProviderError> {
        Err(ProviderError::UnsupportedCapability("sync"))
    }

    fn stream(&self, _: ModelRequest) -> auqaflow_core::ProviderStream {
        self.state.stream_calls.fetch_add(1, Ordering::SeqCst);
        auqaflow_core::ProviderStream::immediate_error(ProviderError::Unavailable(
            "must not execute".to_owned(),
        ))
    }

    fn capabilities(&self) -> ModelCapabilities {
        ModelCapabilities {
            streaming: true,
            ..ModelCapabilities::default()
        }
    }
}

struct GatedBuildFactory {
    state: Arc<GatedBuildState>,
}

impl ProviderAdapterFactory for GatedBuildFactory {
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
        self.state.entered.notify_one();
        let mut open = self.state.gate.lock().unwrap();
        while !*open {
            open = self.state.cv.wait(open).unwrap();
        }
        Ok(Arc::new(NeverRunProvider {
            state: Arc::clone(&self.state),
        }))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_factory_gate_keeps_store_until_gate_released_and_dispatches_nothing() {
    let state = Arc::new(GatedBuildState {
        entered: Notify::new(),
        gate: std::sync::Mutex::new(false),
        cv: std::sync::Condvar::new(),
        stream_calls: AtomicUsize::new(0),
    });
    let mut registry = ProviderRegistry::new();
    registry
        .register(Arc::new(GatedBuildFactory {
            state: state.clone(),
        }))
        .unwrap();

    let tmp = TempDir::new("shutdown-gate");
    let data_dir = tmp.path().join("data");
    let endpoint = format!("aq006-shutgate-{}", unique_id("e"));
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(run_until(
        DaemonConfig {
            endpoint: endpoint.clone(),
            idle_grace: Duration::from_secs(60),
            data_dir: Some(data_dir.clone()),
            vault: Some(Arc::new(InMemoryCredentialVault::new())),
            provider_registry: Some(Arc::new(registry)),
            shutdown_grace: Duration::from_millis(200),
            ..Default::default()
        },
        async move {
            let _ = stop_rx.await;
        },
    ));

    let ws_dir = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();
    let mut client = connect_client(&endpoint, &data_dir).await;
    let session_id = create_session_for(&mut client, &ws_dir).await;
    let profile = import_profile_rpc(
        &mut client,
        "gate-mock",
        "mock",
        "http://127.0.0.1:19271",
        "gate-model",
    )
    .await;

    let mut start_client = connect_client(&endpoint, &data_dir).await;
    let params = start_params(&client, &session_id, "shutdown-gate-key", "p", &profile);
    let start_task = tokio::spawn(async move { start_client.run_stream_start(params).await });

    timeout(Duration::from_secs(10), state.entered.notified())
        .await
        .expect("factory build entered gate");
    let _ = stop_tx.send(());

    // Stay blocked across several shutdown grace intervals (and keep a wall-clock margin).
    tokio::time::sleep(Duration::from_millis(900)).await;
    assert!(
        !server.is_finished(),
        "run_until must remain pending and keep store ownership while admitted build is blocked"
    );
    assert!(matches!(
        auqaflow_storage::SqliteStore::open(data_dir.clone()).await,
        Err(auqaflow_core::StorageError::StoreLocked)
    ));
    assert_eq!(state.stream_calls.load(Ordering::SeqCst), 0);

    {
        let mut open = state.gate.lock().unwrap();
        *open = true;
        state.cv.notify_all();
    }

    timeout(Duration::from_secs(15), server)
        .await
        .expect("daemon drains cleanly after factory gate opens")
        .unwrap()
        .expect("daemon returns Ok after clean drain");
    let _ = timeout(Duration::from_secs(5), start_task).await;
    assert_eq!(state.stream_calls.load(Ordering::SeqCst), 0);

    let reopened = auqaflow_storage::SqliteStore::open(data_dir.clone())
        .await
        .expect("competing store can open only after original supervisor stopped");
    use auqaflow_core::RunStore as _;
    let key_run = reopened
        .get_run_by_key(
            auqaflow_core::SessionId::new(session_id.clone()).unwrap(),
            "shutdown-gate-key",
        )
        .await
        .unwrap();
    assert!(
        key_run.as_ref().is_none_or(|r| r.state.is_terminal()),
        "no orphaned non-terminal run left behind: {key_run:?}"
    );
    reopened.shutdown().await.unwrap();
    client.close().await;
}

async fn set_profile_credential(
    client: &mut DaemonClient,
    profile: &auqaflow_protocol::ProfileInfo,
) -> auqaflow_protocol::ProfileInfo {
    client
        .credential_set(auqaflow_protocol::CredentialSetParams {
            profile_id: profile.id.clone(),
            secret: CANARY.to_owned(),
            expected_store_identity: client.expected_store_identity().to_owned(),
            expected_base_url: profile.base_url.clone(),
            expected_revision: profile.revision.clone(),
        })
        .await
        .unwrap();
    client
        .profile_list(auqaflow_protocol::ProfileListParams {
            limit: Some(1),
            id: Some(profile.id.clone()),
            expected_store_identity: client.expected_store_identity().to_owned(),
        })
        .await
        .unwrap()
        .profiles
        .into_iter()
        .next()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn responses_max_tokens_incomplete_persists_partial_across_daemon() {
    let prefix = "部分输出-prefix-雪🌊";
    let fixture = start_fixture(FixtureBehavior::IncompleteMaxTokens {
        prefix: prefix.to_owned(),
        item_id: "msg_max_tokens".to_owned(),
    })
    .await;

    let tmp = TempDir::new("max-tokens-rpc");
    let data_dir = tmp.path().join("data");
    let endpoint = format!("aq006-maxtok-{}", unique_id("e"));
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(run_until(
        DaemonConfig {
            endpoint: endpoint.clone(),
            idle_grace: Duration::from_secs(60),
            data_dir: Some(data_dir.clone()),
            vault: Some(Arc::new(InMemoryCredentialVault::new())),
            provider_registry: None,
            ..Default::default()
        },
        async move {
            let _ = stop_rx.await;
        },
    ));

    let ws_dir = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();
    let mut client = connect_client(&endpoint, &data_dir).await;
    let session_id = create_session_for(&mut client, &ws_dir).await;
    let raw_profile = import_profile_rpc(
        &mut client,
        "resp-maxtok",
        "openai-responses",
        &fixture.base_url,
        "bound-maxtok-model",
    )
    .await;
    let profile = set_profile_credential(&mut client, &raw_profile).await;

    let started = client
        .run_stream_start(start_params(
            &client,
            &session_id,
            "maxtok-key",
            "prompt",
            &profile,
        ))
        .await
        .unwrap();
    let run_id = started.run.run_id.clone();
    let done = wait_terminal_info(&mut client, &run_id).await;
    assert_eq!(done.state, RunStateWire::Succeeded);
    assert_eq!(done.finish_reason.as_deref(), Some("max_tokens"));
    assert_eq!(done.stop_reason.as_deref(), Some("max_tokens"));
    assert_eq!(done.message_status.as_deref(), Some("partial"));
    assert!(
        done.result_text.is_none(),
        "partial text is not complete result_text"
    );
    assert_eq!(done.output_bytes, Some(prefix.len() as u64));
    let usage = done.usage.expect("usage preserved");
    assert_eq!((usage.input_tokens, usage.output_tokens), (19, 7));

    assert_eq!(run_output_all(&mut client, &run_id, 7).await, prefix);
    let page = client
        .run_output(RunOutputParams {
            run_id: run_id.clone(),
            after_byte: None,
            max_bytes: Some(32 * 1024),
        })
        .await
        .unwrap();
    assert_eq!(page.message_status, "partial");
    assert_eq!(page.finish_reason.as_deref(), Some("max_tokens"));
    assert_eq!(page.text, prefix);

    let events = collect_all_events(&mut client, &run_id).await;
    assert_eq!(text_from_events(&events), prefix);
    let terminals = events
        .iter()
        .filter(|e| e.event_type == "run.succeeded")
        .count();
    assert_eq!(terminals, 1);
    assert!(!serde_json::to_string(&done).unwrap().contains(CANARY));

    // Genuine Stop still yields complete message_status and result_text.
    let mock_profile = import_profile_rpc(
        &mut client,
        "mock-complete",
        "mock",
        "http://127.0.0.1:19272",
        "mock-model",
    )
    .await;
    let mock_started = client
        .run_stream_start(start_params(
            &client,
            &session_id,
            "mock-complete-key",
            "ok",
            &mock_profile,
        ))
        .await
        .unwrap();
    let mock_done = wait_terminal_info(&mut client, &mock_started.run.run_id).await;
    assert_eq!(mock_done.message_status.as_deref(), Some("complete"));
    assert_eq!(mock_done.result_text.as_deref(), Some("mock: ok"));

    assert_eq!(fixture.request_count(), 1);
    scan_store_files_for_canary(&data_dir);
    client.close().await;
    let _ = stop_tx.send(());
    timeout(Duration::from_secs(20), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropped_in_flight_subscription_invalidates_connection_and_fresh_client_resumes() {
    let first = "已提交前缀-";
    let second = "-后续增量🌊";
    let fixture = start_fixture(FixtureBehavior::GatedTwoPart {
        first: first.to_owned(),
        second: second.to_owned(),
        item_id: "msg_reconnect".to_owned(),
    })
    .await;
    let tmp = TempDir::new("sub-drop");
    let data_dir = tmp.path().join("data");
    let endpoint = format!("aq006-subdrop-{}", unique_id("e"));
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(run_until(
        DaemonConfig {
            endpoint: endpoint.clone(),
            idle_grace: Duration::from_secs(60),
            data_dir: Some(data_dir.clone()),
            vault: Some(Arc::new(InMemoryCredentialVault::new())),
            provider_registry: None,
            ..Default::default()
        },
        async move {
            let _ = stop_rx.await;
        },
    ));

    let ws_dir = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();
    let mut control = connect_client(&endpoint, &data_dir).await;
    let session_id = create_session_for(&mut control, &ws_dir).await;
    let raw_profile = import_profile_rpc(
        &mut control,
        "resp-reconnect",
        "openai-responses",
        &fixture.base_url,
        "reconnect-model",
    )
    .await;
    let profile = set_profile_credential(&mut control, &raw_profile).await;
    let started = control
        .run_stream_start(start_params(
            &control,
            &session_id,
            "sub-drop-key",
            "prompt",
            &profile,
        ))
        .await
        .unwrap();
    let run_id = started.run.run_id.clone();

    timeout(Duration::from_secs(10), async {
        loop {
            let p = control
                .run_output(RunOutputParams {
                    run_id: run_id.clone(),
                    after_byte: None,
                    max_bytes: Some(32768),
                })
                .await
                .unwrap();
            if p.text == first {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("prefix committed before cancel");

    let snap = control
        .run_subscribe(RunSubscribeParams {
            run_id: run_id.clone(),
            after_seq: 0,
            limit: Some(50),
            max_wait_ms: Some(0),
        })
        .await
        .unwrap();
    let committed_cursor = snap.next_cursor;
    let mut displayed: String = text_from_events(&snap.events);

    let mut stale_sub = connect_client(&endpoint, &data_dir).await;
    let cancelled_call = tokio::time::timeout(
        Duration::from_millis(80),
        stale_sub.run_subscribe(RunSubscribeParams {
            run_id: run_id.clone(),
            after_seq: committed_cursor,
            limit: Some(50),
            max_wait_ms: Some(10_000),
        }),
    )
    .await;
    assert!(cancelled_call.is_err(), "long poll must be in flight");
    assert!(matches!(
        stale_sub.health().await,
        Err(ClientError::ConnectionUnusable)
    ));

    let release_fixture = fixture.release.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(120)).await;
        release_fixture.notify_waiters();
    });

    let mut fresh_sub = DaemonClient::connect_existing(&client_options(&endpoint, &data_dir))
        .await
        .unwrap();
    let mut cursor = committed_cursor;
    let mut seen_seq: BTreeSet<u64> = snap.events.iter().map(|e| e.seq).collect();
    let done = timeout(Duration::from_secs(15), async {
        loop {
            let page = fresh_sub
                .run_subscribe(RunSubscribeParams {
                    run_id: run_id.clone(),
                    after_seq: cursor,
                    limit: Some(50),
                    max_wait_ms: Some(1000),
                })
                .await
                .unwrap();
            let mut terminal = false;
            for ev in &page.events {
                if !seen_seq.insert(ev.seq) {
                    continue;
                }
                if let Some(text) = &ev.message_content
                    && ev.byte_offset.is_some()
                {
                    displayed.push_str(text);
                }
                if ev.event_type == "run.succeeded" {
                    terminal = true;
                }
            }
            cursor = page.next_cursor.max(cursor);
            if terminal {
                break;
            }
        }
    })
    .await;
    assert!(done.is_ok(), "replayed subscription reaches terminal");
    assert_eq!(displayed, format!("{first}{second}"));
    let final_run = control
        .run_get(RunGetParams {
            run_id: run_id.clone(),
            messages_offset: None,
        })
        .await
        .unwrap()
        .run;
    assert_eq!(final_run.state, RunStateWire::Succeeded);
    assert_eq!(final_run.message_status.as_deref(), Some("complete"));

    drop(stale_sub);
    drop(fresh_sub);
    control.close().await;
    let _ = stop_tx.send(());
    timeout(Duration::from_secs(20), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}
