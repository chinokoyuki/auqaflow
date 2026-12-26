#![cfg(windows)]

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use auqaflow_application::InMemoryCredentialVault;
use auqaflow_client::{ClientError, ClientOptions, DaemonClient, RpcConnection};
use auqaflow_daemon::{DaemonConfig, run_until};
use auqaflow_protocol::{
    ChatContextPreviewParams, ChatContextPreviewResult, ChatHistoryParams, ChatTurnLookupParams,
    ChatTurnStartParams, CredentialSetParams, HISTORY_CONSENT_REQUIRED, HistoryConsentParams,
    InitializeParams, InitializeResult, MAX_FRAME_BYTES, METHOD_NOT_FOUND, PROTOCOL_VERSION_1_3,
    PROTOCOL_VERSION_1_4, ProfileDeleteParams, ProfileImportParams, ProfileListParams,
    RunCancelParams, RunGetParams, RunInfo, RunOutputParams, RunStartParams, RunStateWire,
    STORE_IDENTITY_MISMATCH, SessionCreateParams, WorkspaceOpenParams,
};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use tokio::time::timeout;

const CANARY: &str = "sk-synthetic-aq007-rpc-canary-91ab42cd";
static NEXT: AtomicU64 = AtomicU64::new(1);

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
        let path = std::env::temp_dir().join(format!("aq007-rpc-{label}-{}", unique_id("t")));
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
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

fn client_options(endpoint: &str, data_dir: &Path) -> ClientOptions {
    ClientOptions {
        endpoint: endpoint.to_owned(),
        daemon_path: std::env::current_exe().unwrap(),
        startup_timeout: Duration::from_secs(10),
        request_timeout: Duration::from_secs(15),
        idle_grace: Duration::from_secs(60),
        data_dir: Some(data_dir.to_path_buf()),
        ..ClientOptions::default()
    }
}

struct CapturedBody {
    model: String,
    input: Value,
    max_output_tokens: Option<u64>,
    target: String,
    auth: Option<String>,
}

enum SseStep {
    Complete {
        text: String,
        in_tokens: u32,
        out_tokens: u32,
    },
    IncompleteMax {
        text: String,
    },
    GatedPartial {
        first: String,
    },
}

struct MultiFixture {
    base_url: String,
    requests: Arc<Mutex<Vec<CapturedBody>>>,
    plans: Arc<Mutex<VecDeque<SseStep>>>,
    closed_connections: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl MultiFixture {
    async fn start(steps: Vec<SseStep>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let plans = Arc::new(Mutex::new(VecDeque::from(steps)));
        let closed_connections = Arc::new(AtomicUsize::new(0));

        let req_t = Arc::clone(&requests);
        let plans_t = Arc::clone(&plans);
        let closed_t = Arc::clone(&closed_connections);
        let task = tokio::spawn(async move {
            let mut set: JoinSet<()> = JoinSet::new();
            loop {
                tokio::select! {
                    _ = set.join_next(), if !set.is_empty() => {}
                    accepted = listener.accept() => {
                        let Ok((mut socket, _)) = accepted else { break; };
                        let req_c = Arc::clone(&req_t);
                        let plans_c = Arc::clone(&plans_t);
                        let closed_c = Arc::clone(&closed_t);
                        set.spawn(async move {
                            handle_conn(&mut socket, req_c, plans_c).await;
                            closed_c.fetch_add(1, Ordering::SeqCst);
                        });
                    }
                }
            }
        });

        Self {
            base_url: format!("http://{addr}"),
            requests,
            plans,
            closed_connections,
            task,
        }
    }

    fn count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }

    async fn wait_count(&self, target: usize) {
        timeout(Duration::from_secs(10), async {
            while self.count() < target {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "fixture request count {} did not reach {target}",
                self.count()
            )
        });
    }

    fn push(&self, step: SseStep) {
        self.plans.lock().unwrap().push_back(step);
    }

    fn find_request_with_text(&self, needle: &str) -> Option<CapturedBody> {
        let all = self.requests.lock().unwrap();
        all.iter()
            .find(|r| r.input.to_string().contains(needle))
            .map(|r| CapturedBody {
                model: r.model.clone(),
                input: r.input.clone(),
                max_output_tokens: r.max_output_tokens,
                target: r.target.clone(),
                auth: r.auth.clone(),
            })
    }
}

impl Drop for MultiFixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn handle_conn(
    socket: &mut tokio::net::TcpStream,
    requests: Arc<Mutex<Vec<CapturedBody>>>,
    plans: Arc<Mutex<VecDeque<SseStep>>>,
) {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 8192];
    let head_end = loop {
        if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break p + 4;
        }
        if socket.read(&mut tmp).await.unwrap_or(0) == 0 {
            return;
        }
        buf.extend_from_slice(&tmp[..]);
        if buf.len() > 256 * 1024 {
            return;
        }
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
    let clen = head
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse::<usize>().ok())?
        })
        .unwrap_or(0);
    while buf.len() < head_end + clen {
        if socket.read(&mut tmp).await.unwrap_or(0) == 0 {
            return;
        }
        buf.extend_from_slice(&tmp[..]);
    }
    let target = head
        .lines()
        .next()
        .unwrap_or("")
        .split_whitespace()
        .nth(1)
        .unwrap_or("")
        .to_owned();
    let auth = head.lines().find_map(|l| {
        let (k, v) = l.split_once(':')?;
        k.eq_ignore_ascii_case("authorization")
            .then(|| v.trim().to_owned())
    });
    let body: Value =
        serde_json::from_slice(&buf[head_end..head_end + clen]).unwrap_or(Value::Null);
    requests.lock().unwrap().push(CapturedBody {
        model: body
            .get("model")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
        input: body.get("input").cloned().unwrap_or(Value::Null),
        max_output_tokens: body.get("max_output_tokens").and_then(Value::as_u64),
        target,
        auth,
    });

    let step = plans
        .lock()
        .unwrap()
        .pop_front()
        .unwrap_or(SseStep::Complete {
            text: "default".to_owned(),
            in_tokens: 3,
            out_tokens: 4,
        });
    if socket
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n")
        .await
        .is_err()
    {
        return;
    }
    match step {
        SseStep::Complete {
            text,
            in_tokens,
            out_tokens,
        } => {
            let item_id = "msg_chat";
            let delta = sse(
                &json!({"type":"response.output_text.delta","item_id":item_id,"output_index":0,"content_index":0,"delta":text}),
            );
            let done = sse(
                &json!({"type":"response.output_text.done","item_id":item_id,"output_index":0,"content_index":0,"text":text}),
            );
            let completed = sse(&json!({
                "type":"response.completed",
                "response": {
                    "status":"completed",
                    "output":[{"id":item_id,"type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":text,"annotations":[]}]}],
                    "usage":{"input_tokens":in_tokens,"output_tokens":out_tokens}
                }
            }));
            let tail = format!("{delta}{done}{completed}data: [DONE]\n\n");
            let _ = send_chunk(socket, tail.as_bytes()).await;
            let _ = socket.write_all(b"0\r\n\r\n").await;
            let _ = socket.flush().await;
        }
        SseStep::IncompleteMax { text } => {
            let item_id = "msg_max";
            let delta = sse(
                &json!({"type":"response.output_text.delta","item_id":item_id,"output_index":0,"content_index":0,"delta":text}),
            );
            let done = sse(
                &json!({"type":"response.output_text.done","item_id":item_id,"output_index":0,"content_index":0,"text":text}),
            );
            let incomplete = sse(&json!({
                "type":"response.incomplete",
                "response": {
                    "status":"incomplete",
                    "incomplete_details":{"reason":"max_output_tokens"},
                    "output":[{"id":item_id,"type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":text,"annotations":[]}]}],
                    "usage":{"input_tokens":13,"output_tokens":17}
                }
            }));
            let tail = format!("{delta}{done}{incomplete}data: [DONE]\n\n");
            let _ = send_chunk(socket, tail.as_bytes()).await;
            let _ = socket.write_all(b"0\r\n\r\n").await;
            let _ = socket.flush().await;
        }
        SseStep::GatedPartial { first } => {
            let item_id = "msg_part";
            let delta = sse(
                &json!({"type":"response.output_text.delta","item_id":item_id,"output_index":0,"content_index":0,"delta":first}),
            );
            if !send_chunk(socket, delta.as_bytes()).await {
                return;
            }
            let mut discard = [0u8; 1024];
            tokio::select! {
                _ = socket.read(&mut discard) => {}
                _ = tokio::time::sleep(Duration::from_secs(20)) => {}
            }
        }
    }
}

fn sse(v: &Value) -> String {
    format!("data: {v}\n\n")
}

async fn send_chunk(socket: &mut tokio::net::TcpStream, bytes: &[u8]) -> bool {
    let prefix = format!("{:x}\r\n", bytes.len());
    socket.write_all(prefix.as_bytes()).await.is_ok()
        && socket.write_all(bytes).await.is_ok()
        && socket.write_all(b"\r\n").await.is_ok()
        && socket.flush().await.is_ok()
}

async fn connect_client(endpoint: &str, data_dir: &Path) -> DaemonClient {
    DaemonClient::connect_or_start(&client_options(endpoint, data_dir))
        .await
        .unwrap()
}

async fn create_session(client: &mut DaemonClient, ws_dir: &Path) -> String {
    let ws = client
        .workspace_open(WorkspaceOpenParams {
            path: ws_dir.to_string_lossy().into_owned(),
        })
        .await
        .unwrap();
    client
        .session_create(SessionCreateParams {
            workspace_id: ws.workspace_id,
            title: Some("chat".to_owned()),
        })
        .await
        .unwrap()
        .session_id
}

async fn import_resp_profile(
    client: &mut DaemonClient,
    id: &str,
    base_url: &str,
    model: &str,
) -> auqaflow_protocol::ProfileInfo {
    let p = client
        .profile_import(ProfileImportParams {
            json: json!({
                "format": "auqaflow.profile/1",
                "id": id,
                "protocol": "openai-responses",
                "base_url": base_url,
                "model": model,
                "timeout_ms": 8000,
                "capabilities": {"streaming": true, "usage": true}
            })
            .to_string(),
            on_duplicate: None,
            expected_store_identity: client.expected_store_identity().to_owned(),
        })
        .await
        .unwrap()
        .profile;
    client
        .credential_set(CredentialSetParams {
            profile_id: p.id.clone(),
            secret: CANARY.to_owned(),
            expected_store_identity: client.expected_store_identity().to_owned(),
            expected_base_url: p.base_url.clone(),
            expected_revision: p.revision.clone(),
        })
        .await
        .unwrap();
    client
        .profile_list(ProfileListParams {
            limit: Some(1),
            id: Some(p.id.clone()),
            expected_store_identity: client.expected_store_identity().to_owned(),
        })
        .await
        .unwrap()
        .profiles
        .into_iter()
        .next()
        .unwrap()
}

fn chat_params(
    client: &DaemonClient,
    session_id: &str,
    key: &str,
    prompt: &str,
    profile: &auqaflow_protocol::ProfileInfo,
) -> ChatTurnStartParams {
    ChatTurnStartParams {
        session_id: session_id.to_owned(),
        request_key: key.to_owned(),
        prompt: prompt.to_owned(),
        profile_id: profile.id.clone(),
        expected_base_url: profile.base_url.clone(),
        expected_profile_revision: profile.revision.clone(),
        expected_store_identity: client.expected_store_identity().to_owned(),
        max_output_tokens: None,
        max_context_bytes: None,
        max_context_turns: None,
        max_estimated_tokens: None,
        expected_context_hash: None,
        expected_history_watermark: None,
        history_consent: None,
    }
}

fn rpc_consent(
    pv: &ChatContextPreviewResult,
    session_id: &str,
    store_identity: &str,
) -> HistoryConsentParams {
    HistoryConsentParams {
        confirm_share: true,
        context_hash: pv.context.context_hash.clone(),
        history_watermark: pv.context.history_watermark.clone(),
        session_id: session_id.to_owned(),
        target_profile_id: pv.profile_id.clone(),
        target_profile_revision: pv.profile_revision.clone(),
        target_protocol: pv.protocol.clone(),
        target_base_url: pv.base_url.clone(),
        target_model: pv.model.clone(),
        store_identity: store_identity.to_owned(),
    }
}

async fn wait_terminal(client: &mut DaemonClient, run_id: &str) -> RunInfo {
    timeout(Duration::from_secs(15), async {
        loop {
            let r = client
                .run_get(RunGetParams {
                    run_id: run_id.to_owned(),
                    messages_offset: None,
                })
                .await
                .unwrap()
                .run;
            if matches!(
                r.state,
                RunStateWire::Succeeded
                    | RunStateWire::Failed
                    | RunStateWire::Cancelled
                    | RunStateWire::Interrupted
            ) {
                return r;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("chat run terminal")
}

async fn raw_initialize(
    pipe: &str,
    version: auqaflow_protocol::ProtocolVersion,
    caps: Option<Value>,
) -> RpcConnection {
    let stream = tokio::net::windows::named_pipe::ClientOptions::new()
        .open(pipe)
        .unwrap();
    let mut conn = RpcConnection::new(stream, MAX_FRAME_BYTES, Duration::from_secs(5));
    let init: InitializeResult = conn
        .call(
            "initialize",
            Some(
                serde_json::to_value(InitializeParams {
                    protocol_version: version,
                    client_name: "raw-chat-test".to_owned(),
                    capabilities: caps.map(|v| serde_json::from_value(v).unwrap()),
                })
                .unwrap(),
            ),
        )
        .await
        .unwrap();
    assert_eq!(init.protocol_version.major, 1);
    conn
}

fn scan_canary_in_store(data_dir: &Path) {
    for entry in std::fs::read_dir(data_dir).into_iter().flatten().flatten() {
        if entry.file_name().to_string_lossy().starts_with("state.db") {
            let bytes = std::fs::read(entry.path()).unwrap();
            assert!(
                !String::from_utf8_lossy(&bytes).contains(CANARY),
                "canary leaked into store file"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn protocol_1_4_gates_chat_methods_and_store_identity_with_zero_escape() {
    let fixture = MultiFixture::start(vec![]).await;
    let tmp = TempDir::new("gates");
    let data_dir = tmp.path().join("data");
    let endpoint = format!("aq007-gate-{}", unique_id("e"));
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

    let mut client = connect_client(&endpoint, &data_dir).await;
    let pipe = client.pipe_name.clone();
    let ws_dir = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();
    let session_id = create_session(&mut client, &ws_dir).await;
    let profile = import_resp_profile(&mut client, "gate-p", &fixture.base_url, "m-gate").await;

    // 1.3 negotiated connection cannot call 1.4 methods.
    let mut c13 = raw_initialize(&pipe, PROTOCOL_VERSION_1_3, None).await;
    for method in [
        "chat.context_preview",
        "chat.turn_start",
        "chat.history",
        "chat.turn_lookup",
    ] {
        let params = match method {
            "chat.turn_start" => {
                serde_json::to_value(chat_params(&client, &session_id, "k13", "p", &profile))
                    .unwrap()
            }
            "chat.context_preview" => serde_json::to_value(ChatContextPreviewParams {
                session_id: session_id.clone(),
                prompt: "p".to_owned(),
                profile_id: profile.id.clone(),
                expected_base_url: profile.base_url.clone(),
                expected_profile_revision: profile.revision.clone(),
                expected_store_identity: client.expected_store_identity().to_owned(),
                max_context_bytes: None,
                max_context_turns: None,
                max_estimated_tokens: None,
            })
            .unwrap(),
            "chat.turn_lookup" => serde_json::to_value(ChatTurnLookupParams {
                session_id: session_id.clone(),
                request_key: "k13".to_owned(),
                expected_store_identity: client.expected_store_identity().to_owned(),
            })
            .unwrap(),
            _ => {
                json!({"session_id": session_id, "expected_store_identity": client.expected_store_identity()})
            }
        };
        let err = c13.call::<Value>(method, Some(params)).await.unwrap_err();
        assert!(
            matches!(err, ClientError::Rpc(ref e) if e.code == METHOD_NOT_FOUND),
            "{method}: {err:?}"
        );
    }
    drop(c13);

    // 1.4 negotiated WITHOUT chat capability cannot call chat methods.
    let mut no_cap = raw_initialize(
        &pipe,
        PROTOCOL_VERSION_1_4,
        Some(json!(["health", "run_stream"])),
    )
    .await;
    let err = no_cap
        .call::<Value>(
            "chat.turn_start",
            Some(
                serde_json::to_value(chat_params(&client, &session_id, "knocap", "p", &profile))
                    .unwrap(),
            ),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ClientError::Rpc(ref e) if e.code == METHOD_NOT_FOUND));
    drop(no_cap);

    // Wrong store identity on all 3 methods fails with -32007 and sends nothing.
    let mut bad_store = chat_params(&client, &session_id, "bad-store", "p", &profile);
    bad_store.expected_store_identity = "wrong-store-identity".to_owned();
    let err = client.chat_turn_start(bad_store).await.unwrap_err();
    assert!(matches!(err, ClientError::Rpc(ref e) if e.code == STORE_IDENTITY_MISMATCH));
    let err = client
        .chat_context_preview(ChatContextPreviewParams {
            session_id: session_id.clone(),
            prompt: "p".to_owned(),
            profile_id: profile.id.clone(),
            expected_base_url: profile.base_url.clone(),
            expected_profile_revision: profile.revision.clone(),
            expected_store_identity: "wrong-store-identity".to_owned(),
            max_context_bytes: None,
            max_context_turns: None,
            max_estimated_tokens: None,
        })
        .await
        .unwrap_err();
    assert!(matches!(err, ClientError::Rpc(ref e) if e.code == STORE_IDENTITY_MISMATCH));
    let err = client
        .chat_history(ChatHistoryParams {
            session_id: session_id.clone(),
            expected_store_identity: "wrong-store-identity".to_owned(),
            offset: None,
            limit: None,
        })
        .await
        .unwrap_err();
    assert!(matches!(err, ClientError::Rpc(ref e) if e.code == STORE_IDENTITY_MISMATCH));

    // Stale profile revision rejected with CONFLICT (-32005), no HTTP request.
    let mut stale = chat_params(&client, &session_id, "stale-rev", "p", &profile);
    stale.expected_profile_revision = "old-revision".to_owned();
    let err = client.chat_turn_start(stale).await.unwrap_err();
    assert!(matches!(err, ClientError::Rpc(ref e) if e.code == -32005));
    assert_eq!(fixture.count(), 0);

    client.close().await;
    let _ = stop_tx.send(());
    timeout(Duration::from_secs(20), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_turn_payload_consent_across_destinations_and_restart_replay() {
    let fixture_a = MultiFixture::start(vec![
        SseStep::Complete {
            text: "S2-其他会话的回复-不应串台".to_owned(),
            in_tokens: 5,
            out_tokens: 6,
        },
        SseStep::Complete {
            text: "第一完整回复🌊".to_owned(),
            in_tokens: 17,
            out_tokens: 23,
        },
        SseStep::Complete {
            text: "第二完整回复".to_owned(),
            in_tokens: 19,
            out_tokens: 29,
        },
    ])
    .await;
    let fixture_b = MultiFixture::start(vec![
        SseStep::Complete {
            text: "B目的地回复".to_owned(),
            in_tokens: 21,
            out_tokens: 31,
        },
        SseStep::Complete {
            text: "B第二回复".to_owned(),
            in_tokens: 22,
            out_tokens: 32,
        },
    ])
    .await;

    let tmp = TempDir::new("multi-rpc");
    let data_dir = tmp.path().join("data");
    let endpoint = format!("aq007-multi-{}", unique_id("e"));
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
    let s1 = create_session(&mut client, &ws_dir).await;
    let s2 = create_session(&mut client, &ws_dir).await;
    let profile_a =
        import_resp_profile(&mut client, "chat-a", &fixture_a.base_url, "bound-model-a").await;
    let profile_b =
        import_resp_profile(&mut client, "chat-b", &fixture_b.base_url, "bound-model-b").await;

    // Unrelated S2 profile-backed complete turn on fixture A (excluded from S1 by session scope).
    let s2_started = client
        .run_stream_start(auqaflow_protocol::RunStreamStartParams {
            session_id: s2.clone(),
            request_key: "s2-stream".to_owned(),
            prompt: "S2-其他会话私有提示词".to_owned(),
            profile_id: profile_a.id.clone(),
            expected_base_url: profile_a.base_url.clone(),
            expected_profile_revision: profile_a.revision.clone(),
            expected_store_identity: client.expected_store_identity().to_owned(),
            max_output_tokens: None,
        })
        .await
        .unwrap();
    wait_terminal(&mut client, &s2_started.run.run_id).await;
    fixture_a.wait_count(1).await;

    // Legacy run.start mock on S1 (must be labeled/excluded, never sent to remote).
    let legacy = client
        .run_start(RunStartParams {
            session_id: s1.clone(),
            request_key: "legacy-s1".to_owned(),
            prompt: "S1-legacy-mock-prompt".to_owned(),
            steps: Some(1),
            step_delay_ms: Some(1),
        })
        .await
        .unwrap();
    wait_terminal(&mut client, &legacy.run.run_id).await;

    // S1 turn 1.
    let p1 = "S1-第一用户提示-雪";
    let t1 = client
        .chat_turn_start(chat_params(&client, &s1, "s1-turn-1", p1, &profile_a))
        .await
        .unwrap();
    assert!(t1.created);
    assert_eq!(t1.context.included_run_ids.len(), 0);
    assert_eq!(t1.context.omitted_total, 1, "legacy mock run omitted");
    let done1 = wait_terminal(&mut client, &t1.run.run_id).await;
    assert_eq!(done1.message_status.as_deref(), Some("complete"));
    assert_eq!(
        done1
            .usage
            .as_ref()
            .map(|u| (u.input_tokens, u.output_tokens)),
        Some((17, 23))
    );

    let r_a1 = fixture_a
        .find_request_with_text(p1)
        .expect("S1 turn 1 reached fixture A");
    assert_eq!(r_a1.model, "bound-model-a");
    assert!(r_a1.target.ends_with("/responses"));
    assert_eq!(
        r_a1.auth.as_deref(),
        Some(format!("Bearer {CANARY}").as_str())
    );
    assert_eq!(r_a1.input, json!([{"role":"user","content":p1}]));
    assert_eq!(fixture_a.count(), 2);

    // S1 turn 2: preview + turn_start with bound context precondition.
    let pv2 = client
        .chat_context_preview(ChatContextPreviewParams {
            session_id: s1.clone(),
            prompt: "S1-第二用户提示".to_owned(),
            profile_id: profile_a.id.clone(),
            expected_base_url: profile_a.base_url.clone(),
            expected_profile_revision: profile_a.revision.clone(),
            expected_store_identity: client.expected_store_identity().to_owned(),
            max_context_bytes: None,
            max_context_turns: None,
            max_estimated_tokens: None,
        })
        .await
        .unwrap();
    assert_eq!(pv2.context.included_run_ids, vec![t1.run.run_id.clone()]);
    assert!(!pv2.requires_consent);

    let p2 = "S1-第二用户提示";
    let mut t2_params = chat_params(&client, &s1, "s1-turn-2", p2, &profile_a);
    t2_params.expected_context_hash = Some(pv2.context.context_hash.clone());
    t2_params.expected_history_watermark = Some(pv2.context.history_watermark.clone());
    let t2 = client.chat_turn_start(t2_params.clone()).await.unwrap();
    assert!(t2.created);
    assert_eq!(t2.context.context_hash, pv2.context.context_hash);
    assert_eq!(t2.context.included_run_ids, vec![t1.run.run_id.clone()]);
    let done2 = wait_terminal(&mut client, &t2.run.run_id).await;
    assert_eq!(done2.message_status.as_deref(), Some("complete"));

    let r_a2 = fixture_a
        .find_request_with_text(p2)
        .expect("S1 turn 2 reached fixture A");
    assert_eq!(r_a2.model, "bound-model-a");
    assert_eq!(
        r_a2.input,
        json!([
            {"role":"user","content":p1},
            {"role":"assistant","content":"第一完整回复🌊"},
            {"role":"user","content":p2}
        ]),
        "turn 2 payload has exact chronological roles, full reply and new prompt once"
    );
    assert!(!r_a2.input.to_string().contains("S2-其他会话私有提示词"));
    assert!(!r_a2.input.to_string().contains("S1-legacy-mock-prompt"));

    // Second client observes same durable history and context metadata.
    let mut observer = connect_client(&endpoint, &data_dir).await;
    let hist = observer
        .chat_history(ChatHistoryParams {
            session_id: s1.clone(),
            expected_store_identity: observer.expected_store_identity().to_owned(),
            offset: None,
            limit: None,
        })
        .await
        .unwrap();
    assert_eq!(hist.turns.len(), 3, "legacy mock + turn1 + turn2 on S1");
    let turn2_in_hist = hist
        .turns
        .iter()
        .find(|t| t.run_id == t2.run.run_id)
        .unwrap();
    assert_eq!(turn2_in_hist.message_status, "complete");
    assert_eq!(turn2_in_hist.context.as_ref().unwrap(), &t2.context);
    let out_page = observer
        .run_output(RunOutputParams {
            run_id: t2.run.run_id.clone(),
            after_byte: Some(0),
            max_bytes: Some(32768),
        })
        .await
        .unwrap();
    assert_eq!(out_page.text, "第二完整回复");
    assert_eq!(out_page.message_status, "complete");

    // Cross-destination switch A -> B without consent fails -32008 and sends NOTHING to B.
    let count_a_before_b = fixture_a.count();
    let mut to_b = chat_params(&client, &s1, "s1-to-b-1", "切到B的问题", &profile_b);
    let err = client.chat_turn_start(to_b.clone()).await.unwrap_err();
    let data = match err {
        ClientError::Rpc(ref e) if e.code == HISTORY_CONSENT_REQUIRED => e.data.clone().unwrap(),
        other => panic!("expected -32008 consent error, got {other:?}"),
    };
    assert_eq!(data["target_model"], json!("bound-model-b"));
    assert_eq!(data["target_base_url"], json!(profile_b.base_url));
    assert_eq!(
        fixture_b.count(),
        0,
        "unconsented destination received zero requests"
    );

    // Consent bound from fresh preview allows exact consented history on B.
    let pv_b = client
        .chat_context_preview(ChatContextPreviewParams {
            session_id: s1.clone(),
            prompt: "切到B的问题".to_owned(),
            profile_id: profile_b.id.clone(),
            expected_base_url: profile_b.base_url.clone(),
            expected_profile_revision: profile_b.revision.clone(),
            expected_store_identity: client.expected_store_identity().to_owned(),
            max_context_bytes: None,
            max_context_turns: None,
            max_estimated_tokens: None,
        })
        .await
        .unwrap();
    assert!(pv_b.requires_consent);
    to_b.history_consent = Some(rpc_consent(&pv_b, &s1, client.expected_store_identity()));
    to_b.expected_context_hash = Some(pv_b.context.context_hash.clone());
    to_b.expected_history_watermark = Some(pv_b.context.history_watermark.clone());
    let out_b = client.chat_turn_start(to_b.clone()).await.unwrap();
    wait_terminal(&mut client, &out_b.run.run_id).await;
    fixture_b.wait_count(1).await;
    let r_b1 = fixture_b.find_request_with_text("切到B的问题").unwrap();
    assert_eq!(r_b1.model, "bound-model-b");
    assert_eq!(
        r_b1.input,
        json!([
            {"role":"user","content":p1},
            {"role":"assistant","content":"第一完整回复🌊"},
            {"role":"user","content":p2},
            {"role":"assistant","content":"第二完整回复"},
            {"role":"user","content":"切到B的问题"},
        ])
    );
    assert_eq!(
        fixture_a.count(),
        count_a_before_b,
        "turn on B never goes to A"
    );

    // Stale consent (old context hash before B's first turn completed) fails closed on new key.
    let mut stale_consent = chat_params(&client, &s1, "s1-to-b-stale", "B的新问题", &profile_b);
    stale_consent.history_consent = to_b.history_consent.clone();
    let err = client.chat_turn_start(stale_consent).await.unwrap_err();
    assert!(matches!(
        err,
        ClientError::Rpc(ref e) if e.code == HISTORY_CONSENT_REQUIRED || e.code == -32005
    ));
    assert_eq!(
        fixture_b.count(),
        1,
        "stale consent dispatched zero requests to B"
    );
    assert!(
        client
            .run_get(RunGetParams {
                run_id: out_b.run.run_id.clone(),
                messages_offset: None
            })
            .await
            .is_ok()
    );

    // Cancel a gated turn 3 after visible output over RPC, then restart daemon and replay turn 1.
    fixture_a.push(SseStep::GatedPartial {
        first: "第三段可见部分".to_owned(),
    });
    let pv3 = client
        .chat_context_preview(ChatContextPreviewParams {
            session_id: s1.clone(),
            prompt: "取消的第三问".to_owned(),
            profile_id: profile_a.id.clone(),
            expected_base_url: profile_a.base_url.clone(),
            expected_profile_revision: profile_a.revision.clone(),
            expected_store_identity: client.expected_store_identity().to_owned(),
            max_context_bytes: None,
            max_context_turns: None,
            max_estimated_tokens: None,
        })
        .await
        .unwrap();
    let mut t3_params = chat_params(&client, &s1, "s1-turn-3", "取消的第三问", &profile_a);
    if pv3.requires_consent {
        t3_params.history_consent = Some(rpc_consent(&pv3, &s1, client.expected_store_identity()));
    }
    let t3 = client.chat_turn_start(t3_params).await.unwrap();
    timeout(Duration::from_secs(10), async {
        loop {
            let p = client
                .run_output(RunOutputParams {
                    run_id: t3.run.run_id.clone(),
                    after_byte: None,
                    max_bytes: Some(32768),
                })
                .await
                .unwrap();
            if p.text == "第三段可见部分" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();
    let closed_before_cancel = fixture_a.closed_connections.load(Ordering::SeqCst);
    client
        .run_cancel(RunCancelParams {
            run_id: t3.run.run_id.clone(),
        })
        .await
        .unwrap();
    let done3 = wait_terminal(&mut client, &t3.run.run_id).await;
    timeout(Duration::from_secs(5), async {
        while fixture_a.closed_connections.load(Ordering::SeqCst) <= closed_before_cancel {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("cancelled turn closed HTTP connection to fixture");
    assert_eq!(done3.state, RunStateWire::Cancelled);
    assert_eq!(done3.message_status.as_deref(), Some("partial"));
    assert!(
        fixture_a
            .find_request_with_text("取消的第三问")
            .unwrap()
            .input
            .to_string()
            .contains("取消的第三问")
    );

    // Save turn 1 exact params for replay after restart.
    let count_a_before_restart = fixture_a.count();
    let t1_exact = chat_params(&client, &s1, "s1-turn-1", p1, &profile_a);
    client.close().await;
    observer.close().await;
    let _ = stop_tx.send(());
    timeout(Duration::from_secs(20), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    // Restart daemon on same store.
    let (stop2_tx, stop2_rx) = tokio::sync::oneshot::channel::<()>();
    let server2 = tokio::spawn(run_until(
        DaemonConfig {
            endpoint: endpoint.clone(),
            idle_grace: Duration::from_secs(60),
            data_dir: Some(data_dir.clone()),
            vault: Some(Arc::new(InMemoryCredentialVault::new())),
            provider_registry: None,
            ..Default::default()
        },
        async move {
            let _ = stop2_rx.await;
        },
    ));
    let mut client2 = connect_client(&endpoint, &data_dir).await;

    // Exact replay of turn 1 after restart returns original context (empty included, omitted legacy=1).
    let replay1 = client2.chat_turn_start(t1_exact).await.unwrap();
    assert!(!replay1.created);
    assert_eq!(replay1.run.run_id, t1.run.run_id);
    assert_eq!(replay1.context.context_hash, t1.context.context_hash);
    assert_eq!(
        replay1.context.included_run_ids,
        t1.context.included_run_ids
    );
    assert_eq!(
        fixture_a.count(),
        count_a_before_restart,
        "replay after restart made zero model HTTP requests"
    );

    // Also replay turn 2 exact params -> original included turn 1, not B turns.
    let mut t2_replay = chat_params(&client2, &s1, "s1-turn-2", p2, &profile_a);
    t2_replay.expected_context_hash = None;
    t2_replay.expected_history_watermark = None;
    let r_t2 = client2.chat_turn_start(t2_replay).await.unwrap();
    assert!(!r_t2.created);
    assert_eq!(
        r_t2.context, t2.context,
        "turn 2 replay returns its original admitted context metadata"
    );

    // Turn 4 after cancelled turn 3: context includes only completed pairs on A (t1, t2) and excludes partial turn 3 and B turns on different destination? B turn is complete but different destination -> needs consent on A? Included B pair destination differs -> would require consent; verify that rule!
    fixture_a.push(SseStep::Complete {
        text: "重启后第四回复".to_owned(),
        in_tokens: 30,
        out_tokens: 40,
    });
    let pv4 = client2
        .chat_context_preview(ChatContextPreviewParams {
            session_id: s1.clone(),
            prompt: "第四新提示".to_owned(),
            profile_id: profile_a.id.clone(),
            expected_base_url: profile_a.base_url.clone(),
            expected_profile_revision: profile_a.revision.clone(),
            expected_store_identity: client2.expected_store_identity().to_owned(),
            max_context_bytes: None,
            max_context_turns: None,
            max_estimated_tokens: None,
        })
        .await
        .unwrap();
    assert!(
        pv4.context.included_run_ids.contains(&t1.run.run_id)
            && pv4.context.included_run_ids.contains(&t2.run.run_id)
    );
    assert!(
        !pv4.context.included_run_ids.contains(&t3.run.run_id),
        "cancelled partial turn 3 excluded from turn 4"
    );
    let reasons: Vec<&str> = pv4
        .context
        .omitted_by_reason
        .iter()
        .map(|c| c.reason.as_str())
        .collect();
    assert!(reasons.contains(&"cancelled"));

    let out_text_3 = client2
        .run_output(RunOutputParams {
            run_id: t3.run.run_id.clone(),
            after_byte: None,
            max_bytes: Some(32768),
        })
        .await
        .unwrap();
    assert_eq!(
        out_text_3.text, "第三段可见部分",
        "partial output survives restart and stays readable"
    );
    assert_eq!(out_text_3.message_status, "partial");
    scan_canary_in_store(&data_dir);
    assert!(!serde_json::to_string(&pv4).unwrap().contains(CANARY));

    // Cleanup profiles & close.
    client2
        .profile_delete(ProfileDeleteParams {
            id: profile_a.id.clone(),
            expected_store_identity: client2.expected_store_identity().to_owned(),
        })
        .await
        .unwrap();
    client2
        .profile_delete(ProfileDeleteParams {
            id: profile_b.id.clone(),
            expected_store_identity: client2.expected_store_identity().to_owned(),
        })
        .await
        .unwrap();
    client2.close().await;
    let _ = stop2_tx.send(());
    timeout(Duration::from_secs(20), server2)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn max_tokens_partial_turn_labeled_and_excluded_over_real_rpc() {
    let fixture = MultiFixture::start(vec![
        SseStep::IncompleteMax {
            text: "max-cap部分文本".to_owned(),
        },
        SseStep::Complete {
            text: "后续完整回复".to_owned(),
            in_tokens: 11,
            out_tokens: 12,
        },
    ])
    .await;
    let tmp = TempDir::new("maxtok-chat");
    let data_dir = tmp.path().join("data");
    let endpoint = format!("aq007-maxtok-{}", unique_id("e"));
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
    let session_id = create_session(&mut client, &ws_dir).await;
    let profile = import_resp_profile(&mut client, "maxtok-p", &fixture.base_url, "m-max").await;

    let t1 = client
        .chat_turn_start(chat_params(
            &client,
            &session_id,
            "mt-1",
            "max prompt",
            &profile,
        ))
        .await
        .unwrap();
    let done1 = wait_terminal(&mut client, &t1.run.run_id).await;
    assert_eq!(done1.state, RunStateWire::Succeeded);
    assert_eq!(done1.finish_reason.as_deref(), Some("max_tokens"));
    assert_eq!(done1.message_status.as_deref(), Some("partial"));

    let mut t2_params = chat_params(&client, &session_id, "mt-2", "after max prompt", &profile);
    t2_params.max_output_tokens = Some(64);
    let t2 = client.chat_turn_start(t2_params).await.unwrap();
    assert_eq!(
        t2.context.included_run_ids.len(),
        0,
        "max-token pair not included"
    );
    assert_eq!(t2.context.omitted_total, 1);
    let reasons: Vec<(&str, u32)> = t2
        .context
        .omitted_by_reason
        .iter()
        .map(|c| (c.reason.as_str(), c.count))
        .collect();
    assert!(reasons.iter().any(|(r, c)| *r == "max_tokens" && *c == 1));
    assert!(
        t2.context
            .omitted_sample
            .iter()
            .any(|o| o.reason == "max_tokens")
    );
    let done2 = wait_terminal(&mut client, &t2.run.run_id).await;
    assert_eq!(done2.message_status.as_deref(), Some("complete"));
    assert_eq!(done2.output_bytes.unwrap() as usize, "后续完整回复".len());

    fixture.wait_count(2).await;
    let r2 = fixture.find_request_with_text("after max prompt").unwrap();
    assert_eq!(
        r2.input,
        json!([{"role":"user","content":"after max prompt"}])
    );
    assert_eq!(r2.max_output_tokens, Some(64));

    // Also verify a subsequent turn has failed/cancelled labels excluded — already covered above by partial statuses.
    client.close().await;
    let _ = stop_tx.send(());
    timeout(Duration::from_secs(20), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reviewer_consent_for_profile_b_cannot_authorize_profile_c_with_same_endpoint_and_model() {
    let fixture_a = MultiFixture::start(vec![SseStep::Complete {
        text: "A reply one".to_owned(),
        in_tokens: 3,
        out_tokens: 4,
    }])
    .await;
    let fixture_bc = MultiFixture::start(Vec::new()).await;
    let tmp = TempDir::new("profile-consent-rpc");
    let data_dir = tmp.path().join("data");
    let endpoint = format!("aq007-pc-{}", unique_id("e"));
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
    let s1 = create_session(&mut client, &ws_dir).await;
    let s2 = create_session(&mut client, &ws_dir).await;
    let s3 = create_session(&mut client, &ws_dir).await;

    let pa = import_resp_profile(&mut client, "rpc-pa", &fixture_a.base_url, "m-a").await;
    let pb = import_resp_profile(&mut client, "rpc-pb", &fixture_bc.base_url, "m-shared").await;
    let pc = import_resp_profile(&mut client, "rpc-pc", &fixture_bc.base_url, "m-shared").await;
    assert_ne!(pb.id, pc.id);
    assert_eq!(pb.base_url, pc.base_url);
    assert_eq!(pb.model, pc.model);

    let ta = client
        .chat_turn_start(chat_params(&client, &s1, "a-1", "A first prompt", &pa))
        .await
        .unwrap();
    wait_terminal(&mut client, &ta.run.run_id).await;
    assert_eq!(fixture_a.count(), 1);

    // Preview for B, explicit consent from B's preview, submit to C with same prompt/preconditions.
    let prompt_bc = "cross profile prompt";
    let pv_b = client
        .chat_context_preview(ChatContextPreviewParams {
            session_id: s1.clone(),
            prompt: prompt_bc.to_owned(),
            profile_id: pb.id.clone(),
            expected_base_url: pb.base_url.clone(),
            expected_profile_revision: pb.revision.clone(),
            expected_store_identity: client.expected_store_identity().to_owned(),
            max_context_bytes: None,
            max_context_turns: None,
            max_estimated_tokens: None,
        })
        .await
        .unwrap();
    assert!(pv_b.requires_consent);
    let mut to_c = chat_params(&client, &s1, "c-review", prompt_bc, &pc);
    to_c.expected_context_hash = Some(pv_b.context.context_hash.clone());
    to_c.expected_history_watermark = Some(pv_b.context.history_watermark.clone());
    to_c.history_consent = Some(rpc_consent(&pv_b, &s1, client.expected_store_identity()));
    let err = client.chat_turn_start(to_c).await.unwrap_err();
    match err {
        ClientError::Rpc(ref e) if e.code == HISTORY_CONSENT_REQUIRED => {
            let data = e.data.clone().unwrap();
            assert_eq!(data["target_profile_id"], json!(pc.id));
            assert_eq!(data["target_profile_revision"], json!(pc.revision));
            assert_eq!(data["target_protocol"], json!(pc.protocol));
            assert_eq!(data["session_id"], json!(s1));
            assert_eq!(
                data["store_identity"],
                json!(client.expected_store_identity())
            );
            assert_eq!(
                data["history_watermark"],
                json!(pv_b.context.history_watermark)
            );
        }
        other => panic!("expected -32008 for profile B consent on C, got {other:?}"),
    }
    assert_eq!(fixture_bc.count(), 0, "profile C received zero requests");
    assert!(
        client
            .chat_turn_lookup(ChatTurnLookupParams {
                session_id: s1.clone(),
                request_key: "c-review".to_owned(),
                expected_store_identity: client.expected_store_identity().to_owned(),
            })
            .await
            .unwrap()
            .turn
            .is_none()
    );

    // B profile revision changes after preview: old consent's target_profile_revision is rejected
    // even when input.expected_profile_revision matches the new current revision.
    let prompt_rev = "revision-bound prompt";
    let pv_b_rev = client
        .chat_context_preview(ChatContextPreviewParams {
            session_id: s1.clone(),
            prompt: prompt_rev.to_owned(),
            profile_id: pb.id.clone(),
            expected_base_url: pb.base_url.clone(),
            expected_profile_revision: pb.revision.clone(),
            expected_store_identity: client.expected_store_identity().to_owned(),
            max_context_bytes: None,
            max_context_turns: None,
            max_estimated_tokens: None,
        })
        .await
        .unwrap();
    let old_rev_consent = rpc_consent(&pv_b_rev, &s1, client.expected_store_identity());
    let updated_b = client
        .profile_update(auqaflow_protocol::ProfileUpdateParams {
            id: pb.id.clone(),
            protocol: None,
            base_url: None,
            model: None,
            timeout_ms: Some(9123),
            capabilities: None,
            expected_store_identity: client.expected_store_identity().to_owned(),
        })
        .await
        .unwrap()
        .profile;
    assert_ne!(updated_b.revision, pb.revision);
    let mut b_new_rev_old_consent = chat_params(&client, &s1, "b-rev-mix", prompt_rev, &updated_b);
    b_new_rev_old_consent.expected_context_hash = Some(pv_b_rev.context.context_hash.clone());
    b_new_rev_old_consent.expected_history_watermark =
        Some(pv_b_rev.context.history_watermark.clone());
    b_new_rev_old_consent.history_consent = Some(old_rev_consent);
    assert!(matches!(
        client.chat_turn_start(b_new_rev_old_consent).await.unwrap_err(),
        ClientError::Rpc(ref e) if e.code == HISTORY_CONSENT_REQUIRED
    ));
    assert_eq!(fixture_bc.count(), 0);

    // Stale history precondition fails with -32005 before vault/consent acceptance.
    let prompt_stale = "stale history prompt";
    let pv_stale = client
        .chat_context_preview(ChatContextPreviewParams {
            session_id: s1.clone(),
            prompt: prompt_stale.to_owned(),
            profile_id: pb.id.clone(),
            expected_base_url: updated_b.base_url.clone(),
            expected_profile_revision: updated_b.revision.clone(),
            expected_store_identity: client.expected_store_identity().to_owned(),
            max_context_bytes: None,
            max_context_turns: None,
            max_estimated_tokens: None,
        })
        .await
        .unwrap();
    fixture_a.push(SseStep::Complete {
        text: "A reply two".to_owned(),
        in_tokens: 5,
        out_tokens: 6,
    });
    let ta2 = client
        .chat_turn_start(chat_params(&client, &s1, "a-2", "A second prompt", &pa))
        .await
        .unwrap();
    wait_terminal(&mut client, &ta2.run.run_id).await;
    let mut stale_hist = chat_params(&client, &s1, "b-stale-hist", prompt_stale, &updated_b);
    stale_hist.expected_context_hash = Some(pv_stale.context.context_hash.clone());
    stale_hist.expected_history_watermark = Some(pv_stale.context.history_watermark.clone());
    stale_hist.history_consent = Some(rpc_consent(
        &pv_stale,
        &s1,
        client.expected_store_identity(),
    ));
    assert!(matches!(
        client.chat_turn_start(stale_hist).await.unwrap_err(),
        ClientError::Rpc(ref e) if e.code == -32005
    ));
    assert_eq!(fixture_bc.count(), 0);

    // Session mismatch isolated: two empty sessions share context_hash/watermark for same prompt.
    let prompt_sess = "empty session prompt";
    let pv_s2 = client
        .chat_context_preview(ChatContextPreviewParams {
            session_id: s2.clone(),
            prompt: prompt_sess.to_owned(),
            profile_id: pc.id.clone(),
            expected_base_url: pc.base_url.clone(),
            expected_profile_revision: pc.revision.clone(),
            expected_store_identity: client.expected_store_identity().to_owned(),
            max_context_bytes: None,
            max_context_turns: None,
            max_estimated_tokens: None,
        })
        .await
        .unwrap();
    let pv_s3 = client
        .chat_context_preview(ChatContextPreviewParams {
            session_id: s3.clone(),
            prompt: prompt_sess.to_owned(),
            profile_id: pc.id.clone(),
            expected_base_url: pc.base_url.clone(),
            expected_profile_revision: pc.revision.clone(),
            expected_store_identity: client.expected_store_identity().to_owned(),
            max_context_bytes: None,
            max_context_turns: None,
            max_estimated_tokens: None,
        })
        .await
        .unwrap();
    assert_eq!(pv_s2.context.context_hash, pv_s3.context.context_hash);
    assert_eq!(
        pv_s2.context.history_watermark,
        pv_s3.context.history_watermark
    );
    let mut s3_with_s2_consent = chat_params(&client, &s3, "s3-session-mix", prompt_sess, &pc);
    s3_with_s2_consent.expected_context_hash = Some(pv_s3.context.context_hash.clone());
    s3_with_s2_consent.expected_history_watermark = Some(pv_s3.context.history_watermark.clone());
    s3_with_s2_consent.history_consent =
        Some(rpc_consent(&pv_s2, &s2, client.expected_store_identity()));
    assert!(matches!(
        client.chat_turn_start(s3_with_s2_consent).await.unwrap_err(),
        ClientError::Rpc(ref e) if e.code == -32005
    ));
    assert_eq!(fixture_bc.count(), 0);

    // Read-only chat.turn_lookup returns original preconditions and persisted context.
    let found = client
        .chat_turn_lookup(ChatTurnLookupParams {
            session_id: s1.clone(),
            request_key: "a-1".to_owned(),
            expected_store_identity: client.expected_store_identity().to_owned(),
        })
        .await
        .unwrap()
        .turn
        .expect("admitted run found by lookup");
    assert_eq!(found.run.run_id, ta.run.run_id);
    assert_eq!(found.expected_profile_revision, pa.revision);
    assert_eq!(found.expected_base_url, pa.base_url);
    assert_eq!(found.context.context_hash, ta.context.context_hash);

    for pid in [&pa.id, &pb.id, &pc.id] {
        client
            .profile_delete(ProfileDeleteParams {
                id: pid.clone(),
                expected_store_identity: client.expected_store_identity().to_owned(),
            })
            .await
            .unwrap();
    }
    scan_canary_in_store(&data_dir);
    client.close().await;
    let _ = stop_tx.send(());
    timeout(Duration::from_secs(20), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reviewer_mock_to_responses_protocol_change_requires_history_consent() {
    let fixture = MultiFixture::start(vec![SseStep::Complete {
        text: "remote responses reply".to_owned(),
        in_tokens: 7,
        out_tokens: 8,
    }])
    .await;
    let tmp = TempDir::new("protocol-switch-consent");
    let data_dir = tmp.path().join("data");
    let endpoint = format!("aq007-ps-{}", unique_id("e"));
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
    let s1 = create_session(&mut client, &ws_dir).await;

    let mock_profile = client
        .profile_import(ProfileImportParams {
            json: json!({
                "format": "auqaflow.profile/1",
                "id": "review-switch",
                "protocol": "mock",
                "base_url": fixture.base_url,
                "model": "unchanged-model",
                "timeout_ms": 8000,
                "capabilities": {"streaming": true, "usage": true}
            })
            .to_string(),
            on_duplicate: None,
            expected_store_identity: client.expected_store_identity().to_owned(),
        })
        .await
        .unwrap()
        .profile;

    let mock_turn = client
        .chat_turn_start(chat_params(
            &client,
            &s1,
            "mock-local-turn",
            "synthetic local-only prompt",
            &mock_profile,
        ))
        .await
        .unwrap();
    let mock_done = wait_terminal(&mut client, &mock_turn.run.run_id).await;
    assert_eq!(mock_done.state, RunStateWire::Succeeded);
    assert_eq!(mock_done.message_status.as_deref(), Some("complete"));
    assert_eq!(fixture.count(), 0, "local mock turn made zero HTTP calls");

    // Change ONLY protocol to openai-responses, bind synthetic credential, reload revision.
    let switched = client
        .profile_update(auqaflow_protocol::ProfileUpdateParams {
            id: mock_profile.id.clone(),
            protocol: Some("openai-responses".to_owned()),
            base_url: None,
            model: None,
            timeout_ms: None,
            capabilities: None,
            expected_store_identity: client.expected_store_identity().to_owned(),
        })
        .await
        .unwrap()
        .profile;
    client
        .credential_set(CredentialSetParams {
            profile_id: switched.id.clone(),
            secret: CANARY.to_owned(),
            expected_store_identity: client.expected_store_identity().to_owned(),
            expected_base_url: switched.base_url.clone(),
            expected_revision: switched.revision.clone(),
        })
        .await
        .unwrap();
    let current = client
        .profile_list(ProfileListParams {
            limit: Some(1),
            id: Some(switched.id.clone()),
            expected_store_identity: client.expected_store_identity().to_owned(),
        })
        .await
        .unwrap()
        .profiles
        .into_iter()
        .next()
        .unwrap();
    assert_eq!(current.id, mock_profile.id);
    assert_eq!(current.model, mock_profile.model);
    assert_eq!(current.base_url, mock_profile.base_url);
    assert_eq!(current.protocol, "openai-responses");

    let new_prompt = "prompt after protocol switch";
    let pv = client
        .chat_context_preview(ChatContextPreviewParams {
            session_id: s1.clone(),
            prompt: new_prompt.to_owned(),
            profile_id: current.id.clone(),
            expected_base_url: current.base_url.clone(),
            expected_profile_revision: current.revision.clone(),
            expected_store_identity: client.expected_store_identity().to_owned(),
            max_context_bytes: None,
            max_context_turns: None,
            max_estimated_tokens: None,
        })
        .await
        .unwrap();
    assert_eq!(pv.protocol, "openai-responses");
    assert!(pv.destination_changed && pv.requires_consent);
    assert_eq!(
        pv.context.included_run_ids,
        vec![mock_turn.run.run_id.clone()]
    );

    // Refusal: no consent -> -32008 before vault/provider/dispatch, zero HTTP calls, no run row.
    let mut refused = chat_params(&client, &s1, "after-switch-refused", new_prompt, &current);
    refused.expected_context_hash = Some(pv.context.context_hash.clone());
    refused.expected_history_watermark = Some(pv.context.history_watermark.clone());
    assert!(matches!(
        client.chat_turn_start(refused.clone()).await.unwrap_err(),
        ClientError::Rpc(ref e) if e.code == HISTORY_CONSENT_REQUIRED
    ));
    assert_eq!(
        fixture.count(),
        0,
        "unconsented protocol switch made zero HTTP calls"
    );
    assert!(
        client
            .chat_turn_lookup(ChatTurnLookupParams {
                session_id: s1.clone(),
                request_key: "after-switch-refused".to_owned(),
                expected_store_identity: client.expected_store_identity().to_owned(),
            })
            .await
            .unwrap()
            .turn
            .is_none(),
        "refused protocol switch created no admitted row"
    );

    // Positive path with explicit bound consent sends prior mock pair to Responses once.
    let mut allowed = ChatTurnStartParams {
        request_key: "after-switch-allowed".to_owned(),
        ..refused.clone()
    };
    allowed.history_consent = Some(rpc_consent(&pv, &s1, client.expected_store_identity()));
    let ok_turn = client.chat_turn_start(allowed).await.unwrap();
    assert!(ok_turn.created);
    assert_eq!(
        wait_terminal(&mut client, &ok_turn.run.run_id).await.state,
        RunStateWire::Succeeded
    );
    fixture.wait_count(1).await;
    assert_eq!(fixture.count(), 1);
    let req = fixture.find_request_with_text(new_prompt).unwrap();
    assert_eq!(req.model, "unchanged-model");
    assert_eq!(req.input[0]["role"], json!("user"));
    assert_eq!(
        req.input[0]["content"],
        json!("synthetic local-only prompt")
    );
    assert_eq!(req.input[1]["role"], json!("assistant"));
    assert_eq!(req.input[2]["role"], json!("user"));
    assert_eq!(req.input[2]["content"], json!(new_prompt));
    assert_eq!(req.input.as_array().map(|a| a.len()), Some(3));

    // Timeout-only revision edit with unchanged protocol/model/endpoint stays no-consent.
    let timeout_only = client
        .profile_update(auqaflow_protocol::ProfileUpdateParams {
            id: current.id.clone(),
            protocol: None,
            base_url: None,
            model: None,
            timeout_ms: Some(9001),
            capabilities: None,
            expected_store_identity: client.expected_store_identity().to_owned(),
        })
        .await
        .unwrap()
        .profile;
    assert_ne!(timeout_only.revision, current.revision);
    let pv_timeout = client
        .chat_context_preview(ChatContextPreviewParams {
            session_id: s1.clone(),
            prompt: "timeout only edit prompt".to_owned(),
            profile_id: timeout_only.id.clone(),
            expected_base_url: timeout_only.base_url.clone(),
            expected_profile_revision: timeout_only.revision.clone(),
            expected_store_identity: client.expected_store_identity().to_owned(),
            max_context_bytes: None,
            max_context_turns: Some(1),
            max_estimated_tokens: None,
        })
        .await
        .unwrap();
    assert_eq!(pv_timeout.context.included_run_ids.len(), 1);
    assert!(!pv_timeout.destination_changed && !pv_timeout.requires_consent);

    client
        .profile_delete(ProfileDeleteParams {
            id: current.id.clone(),
            expected_store_identity: client.expected_store_identity().to_owned(),
        })
        .await
        .unwrap();
    scan_canary_in_store(&data_dir);
    client.close().await;
    let _ = stop_tx.send(());
    timeout(Duration::from_secs(20), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}
