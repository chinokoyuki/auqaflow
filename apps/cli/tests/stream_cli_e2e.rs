#![cfg(windows)]

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use auqaflow_client::{ClientOptions, DaemonClient};
use auqaflow_protocol::{
    ProfileImportParams, ProfileListParams, RunGetParams, SessionCreateParams, WorkspaceOpenParams,
};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::process::{Child, ChildStdout, Command};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::timeout;

const CANARY: &str = "sk-synthetic-aq006-cli-canary-31b9e4d2";
const KEY_ENV_VAR: &str = "AQ006_TEST_SYNTHETIC_KEY";

fn unique_id(label: &str) -> String {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{label}-{}-{nanos}-{n}", std::process::id())
}

struct TempDir(PathBuf);

impl TempDir {
    fn path(&self) -> &Path {
        &self.0
    }
}

impl TempDir {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!("aq006-cli-{label}-{}", unique_id("t")));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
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

fn cli_exe() -> &'static str {
    env!("CARGO_BIN_EXE_auqaflow")
}

fn daemon_exe() -> PathBuf {
    PathBuf::from(cli_exe())
        .parent()
        .unwrap()
        .join("auqaflowd.exe")
}

fn options(endpoint: &str, data_dir: &Path) -> ClientOptions {
    ClientOptions {
        endpoint: endpoint.to_owned(),
        daemon_path: daemon_exe(),
        startup_timeout: Duration::from_secs(10),
        request_timeout: Duration::from_secs(15),
        idle_grace: Duration::from_secs(60),
        data_dir: Some(data_dir.to_path_buf()),
        ..ClientOptions::default()
    }
}

fn conn_args(endpoint: &str, data_dir: &Path) -> Vec<String> {
    vec![
        "--endpoint".to_owned(),
        endpoint.to_owned(),
        "--data-dir".to_owned(),
        data_dir.to_string_lossy().into_owned(),
        "--idle-grace-ms".to_owned(),
        "60000".to_owned(),
        "--startup-timeout-ms".to_owned(),
        "15000".to_owned(),
    ]
}

struct DaemonChild(Child);

impl Drop for DaemonChild {
    fn drop(&mut self) {
        let _ = self.0.start_kill();
    }
}

async fn spawn_daemon(endpoint: &str, data_dir: &Path) -> DaemonChild {
    let child = Command::new(daemon_exe())
        .args([
            "--endpoint",
            endpoint,
            "--idle-grace-ms",
            "60000",
            "--data-dir",
            data_dir.to_string_lossy().as_ref(),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let guard = DaemonChild(child);
    timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(c) = DaemonClient::connect_existing(&options(endpoint, data_dir)).await {
                c.close().await;
                break;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .expect("daemon starts");
    let _ = guard.0.id();
    guard
}

struct SetupCtx {
    session_id: String,
    profile_id: String,
    vault_refs: Vec<auqaflow_core::CredentialRef>,
}

impl Drop for SetupCtx {
    fn drop(&mut self) {
        use auqaflow_core::CredentialStore as _;
        let vault = auqaflow_platform::WindowsCredentialVault::new();
        for reference in &self.vault_refs {
            let _ = vault.clear(reference);
        }
    }
}

struct ProfileSpec {
    id: &'static str,
    protocol: &'static str,
    base_url: String,
    model: &'static str,
    secret: Option<&'static str>,
}

async fn setup_profile(
    endpoint: &str,
    data_dir: &Path,
    ws_dir: &Path,
    spec: ProfileSpec,
) -> SetupCtx {
    let ProfileSpec {
        id: profile_id,
        protocol,
        base_url,
        model,
        secret,
    } = spec;
    let mut client = DaemonClient::connect_existing(&options(endpoint, data_dir))
        .await
        .unwrap();
    let ws = client
        .workspace_open(WorkspaceOpenParams {
            path: ws_dir.to_string_lossy().into_owned(),
        })
        .await
        .unwrap();
    let session = client
        .session_create(SessionCreateParams {
            workspace_id: ws.workspace_id,
            title: Some("cli-stream".to_owned()),
        })
        .await
        .unwrap();
    let profile = client
        .profile_import(ProfileImportParams {
            json: json!({
                "format": "auqaflow.profile/1",
                "id": profile_id,
                "protocol": protocol,
                "base_url": &base_url,
                "model": model,
                "timeout_ms": 10000,
                "capabilities": {"streaming": true, "usage": true}
            })
            .to_string(),
            on_duplicate: None,
            expected_store_identity: client.expected_store_identity().to_owned(),
        })
        .await
        .unwrap()
        .profile;
    client.close().await;

    if let Some(secret) = secret {
        let mut set_cmd = Command::new(cli_exe());
        set_cmd
            .arg("credential")
            .arg("set")
            .arg("--profile-id")
            .arg(&profile.id)
            .arg("--from-env")
            .arg(KEY_ENV_VAR)
            .args(conn_args(endpoint, data_dir))
            .env(KEY_ENV_VAR, secret)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let output = set_cmd.output().await.unwrap();
        assert!(
            output.status.success(),
            "credential set failed: {:?}",
            String::from_utf8_lossy(&output.stderr)
        );
        let so = String::from_utf8(output.stdout).unwrap();
        let se = String::from_utf8(output.stderr).unwrap();
        assert!(!so.contains(CANARY) && !se.contains(CANARY));
        let set_json: Value = serde_json::from_str(&so).expect("credential set JSON output");
        assert_eq!(
            set_json["profile"]["credential_configured"],
            json!(true),
            "credential set must persist binding"
        );
    }

    let mut client = DaemonClient::connect_existing(&options(endpoint, data_dir))
        .await
        .unwrap();
    let listed = client
        .profile_list(ProfileListParams {
            limit: Some(1),
            id: Some(profile.id.clone()),
            expected_store_identity: client.expected_store_identity().to_owned(),
        })
        .await
        .unwrap()
        .profiles
        .into_iter()
        .find(|p| p.id == profile.id)
        .expect("profile present after setup");
    client.close().await;

    let mut vault_refs = Vec::new();
    if let Some(expected_secret) = secret {
        use auqaflow_core::CredentialStore as _;
        assert!(
            listed.credential_configured,
            "profile must report credential_configured after set"
        );
        let canonical_dir = auqaflow_platform::canonical_store_dir(data_dir).unwrap();
        let store_key = auqaflow_platform::store_identity(&canonical_dir).unwrap();
        let conn = rusqlite::Connection::open_with_flags(
            canonical_dir.join("state.db"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let credential_ref: Option<String> = conn
            .query_row(
                "SELECT credential_ref FROM provider_profiles WHERE id = ?1",
                rusqlite::params![profile.id],
                |row| row.get(0),
            )
            .unwrap();
        let credential_ref = credential_ref.expect("credential_ref bound in database");
        let target =
            auqaflow_application::vault_target_for(&store_key, &profile.id, &credential_ref);
        let reference = auqaflow_core::CredentialRef::new(target);
        vault_refs.push(reference.clone());
        let vault = auqaflow_platform::WindowsCredentialVault::new();
        let loaded = vault.resolve(&reference).unwrap();
        assert!(
            loaded
                .as_ref()
                .is_some_and(|c| c.expose_secret() == expected_secret),
            "expected synthetic vault entry must be readable before starting run"
        );
    }

    SetupCtx {
        session_id: session.session_id,
        profile_id: profile.id,
        vault_refs,
    }
}

struct RunningCli {
    child: Child,
    stdout: BufReader<ChildStdout>,
    stderr_shared: Arc<Mutex<String>>,
    stderr_task: JoinHandle<()>,
}

impl RunningCli {
    fn spawn(mut cmd: Command) -> Self {
        cmd.stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut child = cmd.spawn().unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        let mut stderr = child.stderr.take().unwrap();
        let stderr_shared = Arc::new(Mutex::new(String::new()));
        let stderr_buf = Arc::clone(&stderr_shared);
        let stderr_task = tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            loop {
                match stderr.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        stderr_buf
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .push_str(&String::from_utf8_lossy(&buf[..n]));
                    }
                }
            }
        });
        Self {
            child,
            stdout,
            stderr_shared,
            stderr_task,
        }
    }

    async fn next_json_line(&mut self, bound: Duration) -> Value {
        let mut line = String::new();
        let read = timeout(bound, self.stdout.read_line(&mut line)).await;
        if !matches!(read, Ok(Ok(n)) if n > 0) {
            let status = self.child.wait().await.ok();
            let stderr = self
                .stderr_shared
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone();
            panic!(
                "stdout closed or timed out early (read={read:?}); child status={status:?}; stderr={stderr}"
            );
        }
        assert!(!line.contains(CANARY), "canary on CLI stdout");
        serde_json::from_str(line.trim())
            .unwrap_or_else(|e| panic!("invalid JSON line {line:?}: {e}"))
    }

    async fn finish(mut self, bound: Duration) -> (std::process::ExitStatus, String, String) {
        let mut rest_stdout = String::new();
        let read_rest = async {
            let _ = self.stdout.read_to_string(&mut rest_stdout).await;
        };
        let _ = timeout(Duration::from_secs(2), read_rest).await;
        let status = timeout(bound, self.child.wait())
            .await
            .expect("CLI process exits within bound")
            .unwrap();
        let _ = timeout(Duration::from_secs(2), &mut self.stderr_task).await;
        let stderr = self
            .stderr_shared
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        assert!(
            !rest_stdout.contains(CANARY) && !stderr.contains(CANARY),
            "canary leaked in CLI output"
        );
        (status, rest_stdout, stderr)
    }
}

async fn run_one_shot_cli(
    args: Vec<String>,
    endpoint: &str,
    data_dir: &Path,
) -> (std::process::ExitStatus, String, String) {
    let mut full = args;
    full.extend(conn_args(endpoint, data_dir));
    let mut cmd = Command::new(cli_exe());
    cmd.args(&full)
        .env(KEY_ENV_VAR, CANARY)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let out = timeout(Duration::from_secs(20), cmd.output())
        .await
        .expect("one-shot CLI completes")
        .unwrap();
    let stdout = String::from_utf8(out.stdout).unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(!stdout.contains(CANARY) && !stderr.contains(CANARY));
    (out.status, stdout, stderr)
}

async fn send_sse_chunk(socket: &mut tokio::net::TcpStream, payload: String) -> bool {
    let s = format!("data: {payload}\n\n");
    let raw = format!("{:x}\r\n{s}\r\n", s.len());
    socket.write_all(raw.as_bytes()).await.is_ok() && socket.flush().await.is_ok()
}

struct SseFixture {
    base_url: String,
    requests: Arc<Mutex<Vec<(String, Value)>>>,
    release: Arc<Notify>,
    task: JoinHandle<()>,
}

impl Drop for SseFixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn start_gated_fixture(
    first: &'static str,
    second: &'static str,
    full: &'static str,
) -> SseFixture {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let release = Arc::new(Notify::new());
    let reqs_for_task = Arc::clone(&requests);
    let release_for_task = Arc::clone(&release);

    let task = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let reqs = Arc::clone(&reqs_for_task);
            let release = Arc::clone(&release_for_task);
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 8192];
                let head_end = loop {
                    if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break p + 4;
                    }
                    if socket.read(&mut chunk).await.unwrap_or(0) == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..]);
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
                    if socket.read(&mut chunk).await.unwrap_or(0) == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..]);
                }
                let target = head
                    .lines()
                    .next()
                    .unwrap_or("")
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or("")
                    .to_owned();
                let has_auth = head
                    .lines()
                    .any(|l| l.to_ascii_lowercase().starts_with("authorization: bearer "));
                let body: Value = serde_json::from_slice(&buf[head_end..head_end + clen]).unwrap();
                reqs.lock()
                    .unwrap()
                    .push((format!("{target}|auth={has_auth}"), body));

                let head_ok = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
                if socket.write_all(head_ok).await.is_err() {
                    return;
                }
                if !send_sse_chunk(&mut socket, json!({"type":"response.output_text.delta","item_id":"msg_cli","output_index":0,"content_index":0,"delta":first}).to_string()).await {
                    return;
                }
                release.notified().await;
                if !send_sse_chunk(&mut socket, json!({"type":"response.output_text.delta","item_id":"msg_cli","output_index":0,"content_index":0,"delta":second}).to_string()).await {
                    return;
                }
                let done_text = json!({"type":"response.output_text.done","item_id":"msg_cli","output_index":0,"content_index":0,"text":full}).to_string();
                let completed = json!({
                    "type":"response.completed",
                    "response": {
                        "status":"completed",
                        "output":[{"id":"msg_cli","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":full}]}],
                        "usage":{"input_tokens":21,"output_tokens":13}
                    }
                }).to_string();
                let tail = format!("data: {done_text}\n\ndata: {completed}\n\ndata: [DONE]\n\n");
                let raw = format!("{:x}\r\n{}\r\n0\r\n\r\n", tail.len(), tail);
                let _ = socket.write_all(raw.as_bytes()).await;
                let _ = socket.flush().await;
            });
        }
    });

    SseFixture {
        base_url: format!("http://{addr}"),
        requests,
        release,
        task,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_stream_receives_delta_before_terminal_then_watch_resume_and_output_paging() {
    let tmp = TempDir::new("stream-e2e");
    let data_dir = tmp.path().join("data");
    let endpoint = format!("aq006-cli-{}", unique_id("e"));
    let ws_dir = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();

    let fixture = start_gated_fixture("增量甲-", "-增量乙🌊", "增量甲--增量乙🌊").await;
    let mut daemon = spawn_daemon(&endpoint, &data_dir).await;
    let ctx = setup_profile(
        &endpoint,
        &data_dir,
        &ws_dir,
        ProfileSpec {
            id: "cli-resp",
            protocol: "openai-responses",
            base_url: fixture.base_url.clone(),
            model: "cli-selected-model",
            secret: Some(CANARY),
        },
    )
    .await;

    let mut stream_cmd = Command::new(cli_exe());
    stream_cmd
        .arg("run")
        .arg("stream")
        .arg("--session-id")
        .arg(&ctx.session_id)
        .arg("--request-key")
        .arg("cli-e2e-req-1")
        .arg("--prompt")
        .arg("synthetic CLI prompt")
        .arg("--profile-id")
        .arg(&ctx.profile_id)
        .arg("--json")
        .args(conn_args(&endpoint, &data_dir));
    let mut running = RunningCli::spawn(stream_cmd);

    let started_line = running.next_json_line(Duration::from_secs(10)).await;
    assert_eq!(started_line["kind"], json!("started"));
    let run_id = started_line["run_id"].as_str().unwrap().to_owned();

    // Before releasing server terminal, read deltas from CLI stdout.
    let mut live_text = String::new();
    let mut last_live_seq = 0u64;
    while live_text != "增量甲-" {
        let line = running.next_json_line(Duration::from_secs(8)).await;
        assert_eq!(
            line["kind"],
            json!("delta"),
            "expected delta before terminal: {line}; fixture reqs: {:?}",
            fixture
                .requests
                .lock()
                .unwrap()
                .iter()
                .map(|(t, b)| (t.clone(), b.clone()))
                .collect::<Vec<_>>()
        );
        assert!(line["byte_offset"].is_u64());
        last_live_seq = last_live_seq.max(line["seq"].as_u64().unwrap());
        live_text.push_str(line["text"].as_str().unwrap());
        if live_text != "增量甲-" && live_text != "增量甲--增量乙🌊" {
            // Server is gated so no second part can arrive before release.
            panic!("unexpected delta text before gate release: {live_text}");
        }
    }
    assert_eq!(live_text, "增量甲-");

    let mut verify_client = DaemonClient::connect_existing(&options(&endpoint, &data_dir))
        .await
        .unwrap();
    let during = verify_client
        .run_get(RunGetParams {
            run_id: run_id.clone(),
            messages_offset: None,
        })
        .await
        .unwrap()
        .run;
    assert_eq!(during.state.as_str(), "running");
    assert_eq!(
        during.selection.as_ref().unwrap().model,
        "cli-selected-model"
    );
    verify_client.close().await;

    // Resume via `run watch` from last emitted live seq in a second CLI process while releasing terminal.
    let release_handle = fixture.release.clone();
    let release_timer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        release_handle.notify_waiters();
    });

    let (watch_status, watch_stdout, _watch_stderr) = run_one_shot_cli(
        vec![
            "run".into(),
            "watch".into(),
            "--run-id".into(),
            run_id.clone(),
            "--after-seq".into(),
            last_live_seq.to_string(),
            "--json".into(),
        ],
        &endpoint,
        &data_dir,
    )
    .await;
    release_timer.await.unwrap();
    assert!(watch_status.success(), "watch exited with {watch_status}");
    let mut watch_delta_text = String::new();
    for line in watch_stdout.lines() {
        let v: Value = serde_json::from_str(line).unwrap();
        if v["kind"] == json!("delta") {
            watch_delta_text.push_str(v["text"].as_str().unwrap());
        }
    }
    assert_eq!(watch_delta_text, "-增量乙🌊");
    assert_eq!(format!("{live_text}{watch_delta_text}"), "增量甲--增量乙🌊");

    let (status, rest_stdout, stderr) = running.finish(Duration::from_secs(10)).await;
    assert_eq!(status.code(), Some(0));
    assert!(
        stderr.contains("cli-selected-model"),
        "CLI must display selected model: {stderr}"
    );
    assert!(
        stderr.contains(&fixture.base_url),
        "CLI must display endpoint: {stderr}"
    );
    let mut terminal_seen = false;
    for line in rest_stdout.lines().filter(|l| !l.trim().is_empty()) {
        let v: Value = serde_json::from_str(line).unwrap();
        if v["kind"] == json!("terminal") {
            terminal_seen = true;
            assert_eq!(v["state"], json!("succeeded"));
            assert_eq!(v["finish_reason"], json!("stop"));
            assert_eq!(v["usage"]["input_tokens"], json!(21));
            assert_eq!(v["usage"]["output_tokens"], json!(13));
        }
    }
    assert!(terminal_seen, "terminal summary emitted: {rest_stdout}");

    let (out_status, out_stdout, _) = run_one_shot_cli(
        vec![
            "run".into(),
            "output".into(),
            "--run-id".into(),
            run_id.clone(),
        ],
        &endpoint,
        &data_dir,
    )
    .await;
    assert!(out_status.success());
    let out_json: Value = serde_json::from_str(&out_stdout).unwrap();
    assert_eq!(out_json["text"], json!("增量甲--增量乙🌊"));

    let (out_small_status, out_small, _) = run_one_shot_cli(
        vec![
            "run".into(),
            "output".into(),
            "--run-id".into(),
            run_id.clone(),
            "--after-byte".into(),
            "0".into(),
            "--max-bytes".into(),
            "4".into(),
        ],
        &endpoint,
        &data_dir,
    )
    .await;
    assert!(out_small_status.success());
    let small_json: Value = serde_json::from_str(&out_small).unwrap();
    assert_eq!(small_json["byte_offset"], json!(0));
    assert_eq!(small_json["text"], json!("增"));
    assert_eq!(small_json["next_byte"], json!(3));

    let (mid_char_status, _, _) = run_one_shot_cli(
        vec![
            "run".into(),
            "output".into(),
            "--run-id".into(),
            run_id.clone(),
            "--after-byte".into(),
            "2".into(),
        ],
        &endpoint,
        &data_dir,
    )
    .await;
    assert!(
        !mid_char_status.success(),
        "mid-character byte cursor rejected cleanly"
    );

    // Identical replay after completion returns created=false without a second HTTP request.
    let (replay_status, replay_stdout, _) = run_one_shot_cli(
        vec![
            "run".into(),
            "stream".into(),
            "--session-id".into(),
            ctx.session_id.clone(),
            "--request-key".into(),
            "cli-e2e-req-1".into(),
            "--prompt".into(),
            "synthetic CLI prompt".into(),
            "--profile-id".into(),
            ctx.profile_id.clone(),
            "--no-wait".into(),
            "--json".into(),
        ],
        &endpoint,
        &data_dir,
    )
    .await;
    assert!(replay_status.success());
    let replay_json: Value = serde_json::from_str(&replay_stdout).unwrap();
    assert_eq!(replay_json["created"], json!(false));
    assert_eq!(replay_json["run"]["run_id"], json!(run_id));
    assert_eq!(fixture.requests.lock().unwrap().len(), 1);

    cleanup_profile(&endpoint, &data_dir, &ctx.profile_id).await;
    daemon.0.kill().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_mock_stream_works_and_profile_selection_is_required() {
    let tmp = TempDir::new("mock-cli");
    let data_dir = tmp.path().join("data");
    let endpoint = format!("aq006-mock-{}", unique_id("e"));
    let ws_dir = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();
    let mut daemon = spawn_daemon(&endpoint, &data_dir).await;
    let ctx = setup_profile(
        &endpoint,
        &data_dir,
        &ws_dir,
        ProfileSpec {
            id: "cli-mock",
            protocol: "mock",
            base_url: "http://127.0.0.1:19250".to_owned(),
            model: "mock-model",
            secret: None,
        },
    )
    .await;

    let (status, stdout, _) = run_one_shot_cli(
        vec![
            "run".into(),
            "stream".into(),
            "--session-id".into(),
            ctx.session_id.clone(),
            "--request-key".into(),
            "mock-stream-req".into(),
            "--prompt".into(),
            "hello mock".into(),
            "--profile-id".into(),
            ctx.profile_id.clone(),
            "--json".into(),
        ],
        &endpoint,
        &data_dir,
    )
    .await;
    assert!(status.success(), "mock stream failed: {stdout}");
    let mut text = String::new();
    let mut saw_terminal = false;
    for line in stdout.lines() {
        let v: Value = serde_json::from_str(line).unwrap();
        if v["kind"] == json!("delta") {
            text.push_str(v["text"].as_str().unwrap());
        }
        if v["kind"] == json!("terminal") {
            saw_terminal = true;
            assert_eq!(v["state"], json!("succeeded"));
            assert!(v["usage"]["input_tokens"].as_u64().unwrap() > 0);
        }
    }
    assert_eq!(text, "mock: hello mock", "full stdout: {stdout}");
    assert!(saw_terminal);

    // Legacy synchronous mock start path still works on the same daemon.
    let (legacy_status, legacy_stdout, _) = run_one_shot_cli(
        vec![
            "run".into(),
            "start".into(),
            "--session-id".into(),
            ctx.session_id.clone(),
            "--request-key".into(),
            "legacy-mock-req".into(),
            "--prompt".into(),
            "legacy".into(),
        ],
        &endpoint,
        &data_dir,
    )
    .await;
    assert!(legacy_status.success());
    assert_eq!(
        serde_json::from_str::<Value>(&legacy_stdout).unwrap()["created"],
        json!(true)
    );

    // Explicit --profile-id is mandatory (never falls back to env or default provider).
    let (missing_status, _, missing_stderr) = run_one_shot_cli(
        vec![
            "run".into(),
            "stream".into(),
            "--session-id".into(),
            ctx.session_id.clone(),
            "--request-key".into(),
            "no-profile-key".into(),
            "--prompt".into(),
            "p".into(),
        ],
        &endpoint,
        &data_dir,
    )
    .await;
    assert_eq!(missing_status.code(), Some(2));
    assert!(missing_stderr.contains("profile-id"));

    daemon.0.kill().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_second_process_cancel_keeps_partial_text_and_never_leaks_key() {
    let tmp = TempDir::new("cli-cancel");
    let data_dir = tmp.path().join("data");
    let endpoint = format!("aq006-cc-{}", unique_id("e"));
    let ws_dir = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();
    let fixture = start_gated_fixture(
        "partial-cli-段",
        "should-never-emit",
        "partial-cli-段should-never-emit",
    )
    .await;
    let mut daemon = spawn_daemon(&endpoint, &data_dir).await;
    let ctx = setup_profile(
        &endpoint,
        &data_dir,
        &ws_dir,
        ProfileSpec {
            id: "cli-cancel-p",
            protocol: "openai-responses",
            base_url: fixture.base_url.clone(),
            model: "cli-cancel-model",
            secret: Some(CANARY),
        },
    )
    .await;

    let mut stream_cmd = Command::new(cli_exe());
    stream_cmd
        .arg("run")
        .arg("stream")
        .arg("--session-id")
        .arg(&ctx.session_id)
        .arg("--request-key")
        .arg("cancel-cli-req")
        .arg("--prompt")
        .arg("synthetic cancel prompt")
        .arg("--profile-id")
        .arg(&ctx.profile_id)
        .arg("--json")
        .args(conn_args(&endpoint, &data_dir));
    let mut running = RunningCli::spawn(stream_cmd);
    let started_line = running.next_json_line(Duration::from_secs(10)).await;
    let run_id = started_line["run_id"].as_str().unwrap().to_owned();

    let mut partial = String::new();
    while partial != "partial-cli-段" {
        let line = running.next_json_line(Duration::from_secs(8)).await;
        assert_eq!(line["kind"], json!("delta"));
        partial.push_str(line["text"].as_str().unwrap());
    }

    let (cancel_status, _, _) = run_one_shot_cli(
        vec![
            "run".into(),
            "cancel".into(),
            "--run-id".into(),
            run_id.clone(),
        ],
        &endpoint,
        &data_dir,
    )
    .await;
    assert!(cancel_status.success());

    let (stream_exit, rest_stdout, _) = running.finish(Duration::from_secs(10)).await;
    assert_eq!(
        stream_exit.code(),
        Some(6),
        "cancelled stream exits with non-success code"
    );
    let combined = rest_stdout.as_str();
    assert!(
        combined.contains("\"state\":\"cancelled\"")
            || combined.contains("\"state\": \"cancelled\""),
        "cancelled terminal emitted: {combined}"
    );

    let (out_status, out_stdout, _) = run_one_shot_cli(
        vec!["run".into(), "output".into(), "--run-id".into(), run_id],
        &endpoint,
        &data_dir,
    )
    .await;
    assert!(out_status.success());
    assert_eq!(
        serde_json::from_str::<Value>(&out_stdout).unwrap()["text"],
        json!("partial-cli-段")
    );

    cleanup_profile(&endpoint, &data_dir, &ctx.profile_id).await;
    daemon.0.kill().await.unwrap();
}

async fn cleanup_profile(endpoint: &str, data_dir: &Path, profile_id: &str) {
    let mut client = DaemonClient::connect_existing(&options(endpoint, data_dir))
        .await
        .unwrap();
    client
        .profile_delete(auqaflow_protocol::ProfileDeleteParams {
            id: profile_id.to_owned(),
            expected_store_identity: client.expected_store_identity().to_owned(),
        })
        .await
        .unwrap();
    client.close().await;
}

async fn cli_profile_info(
    endpoint: &str,
    data_dir: &Path,
    profile_id: &str,
) -> auqaflow_protocol::ProfileInfo {
    let mut client = DaemonClient::connect_existing(&options(endpoint, data_dir))
        .await
        .unwrap();
    let profile = client
        .profile_list(ProfileListParams {
            limit: Some(1),
            id: Some(profile_id.to_owned()),
            expected_store_identity: client.expected_store_identity().to_owned(),
        })
        .await
        .unwrap()
        .profiles
        .into_iter()
        .next()
        .unwrap();
    client.close().await;
    profile
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_exact_retry_after_edit_delete_restart_and_conflicting_key() {
    let tmp = TempDir::new("cli-replay-precond");
    let data_dir = tmp.path().join("data");
    let endpoint = format!("aq006-replay-{}", unique_id("e"));
    let ws_dir = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();

    let fixture = start_gated_fixture("重放甲", "-重放乙", "重放甲-重放乙").await;
    let mut daemon = spawn_daemon(&endpoint, &data_dir).await;
    let ctx = setup_profile(
        &endpoint,
        &data_dir,
        &ws_dir,
        ProfileSpec {
            id: "cli-replay-p",
            protocol: "openai-responses",
            base_url: fixture.base_url.clone(),
            model: "orig-cli-model",
            secret: Some(CANARY),
        },
    )
    .await;
    let original = cli_profile_info(&endpoint, &data_dir, &ctx.profile_id).await;

    let retry_args = |key: &str, prompt: &str| {
        vec![
            "run".to_owned(),
            "stream".to_owned(),
            "--session-id".to_owned(),
            ctx.session_id.clone(),
            "--request-key".to_owned(),
            key.to_owned(),
            "--prompt".to_owned(),
            prompt.to_owned(),
            "--profile-id".to_owned(),
            ctx.profile_id.clone(),
            "--expected-base-url".to_owned(),
            original.base_url.clone(),
            "--expected-revision".to_owned(),
            original.revision.clone(),
            "--no-wait".to_owned(),
            "--json".to_owned(),
        ]
    };

    let (first_status, first_stdout, first_stderr) = run_one_shot_cli(
        retry_args("cli-replay-key", "replay prompt"),
        &endpoint,
        &data_dir,
    )
    .await;
    assert!(first_status.success(), "first start failed: {first_stderr}");
    let first_json: Value = serde_json::from_str(&first_stdout).unwrap();
    assert_eq!(first_json["created"], json!(true));
    assert_eq!(
        first_json["expected_profile_revision"],
        json!(original.revision)
    );
    let run_id = first_json["run"]["run_id"].as_str().unwrap().to_owned();

    timeout(Duration::from_secs(10), async {
        while fixture.requests.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    fixture.release.notify_one();

    let mut client = DaemonClient::connect_existing(&options(&endpoint, &data_dir))
        .await
        .unwrap();
    timeout(Duration::from_secs(15), async {
        loop {
            let r = client
                .run_get(RunGetParams {
                    run_id: run_id.clone(),
                    messages_offset: None,
                })
                .await
                .unwrap()
                .run;
            if r.state.as_str() == "succeeded" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("first run succeeded");
    assert_eq!(fixture.requests.lock().unwrap().len(), 1);

    let updated = client
        .profile_update(auqaflow_protocol::ProfileUpdateParams {
            id: ctx.profile_id.clone(),
            protocol: None,
            base_url: None,
            model: Some("edited-cli-model".to_owned()),
            timeout_ms: None,
            capabilities: None,
            expected_store_identity: client.expected_store_identity().to_owned(),
        })
        .await
        .unwrap()
        .profile;
    assert_ne!(updated.revision, original.revision);
    assert_ne!(updated.model, original.model);

    // Exact retry after profile edit.
    let (edit_status, edit_stdout, edit_stderr) = run_one_shot_cli(
        retry_args("cli-replay-key", "replay prompt"),
        &endpoint,
        &data_dir,
    )
    .await;
    assert!(edit_status.success(), "edit retry failed: {edit_stderr}");
    let edit_json: Value = serde_json::from_str(&edit_stdout).unwrap();
    assert_eq!(edit_json["created"], json!(false));
    assert_eq!(edit_json["run"]["run_id"], json!(run_id));
    assert_eq!(
        edit_json["run"]["selection"]["model"],
        json!("orig-cli-model")
    );
    assert!(
        edit_stderr.contains("orig-cli-model"),
        "stderr: {edit_stderr}"
    );
    assert!(
        !edit_stderr.contains("edited-cli-model"),
        "stderr: {edit_stderr}"
    );
    assert!(edit_stderr.contains(&format!("revision={}", original.revision)));

    // Exact retry after profile deletion (also drops bound credential).
    client
        .profile_delete(auqaflow_protocol::ProfileDeleteParams {
            id: ctx.profile_id.clone(),
            expected_store_identity: client.expected_store_identity().to_owned(),
        })
        .await
        .unwrap();
    client.close().await;

    let (del_status, del_stdout, del_stderr) = run_one_shot_cli(
        retry_args("cli-replay-key", "replay prompt"),
        &endpoint,
        &data_dir,
    )
    .await;
    assert!(del_status.success(), "delete retry failed: {del_stderr}");
    let del_json: Value = serde_json::from_str(&del_stdout).unwrap();
    assert_eq!(del_json["created"], json!(false));
    assert_eq!(del_json["run"]["run_id"], json!(run_id));
    assert_eq!(
        del_json["run"]["selection"]["base_url"],
        json!(original.base_url)
    );

    // Exact retry after daemon restart.
    daemon.0.kill().await.unwrap();
    let mut daemon2 = spawn_daemon(&endpoint, &data_dir).await;
    let (restart_status, restart_stdout, restart_stderr) = run_one_shot_cli(
        retry_args("cli-replay-key", "replay prompt"),
        &endpoint,
        &data_dir,
    )
    .await;
    assert!(
        restart_status.success(),
        "restart retry failed: {restart_stderr}"
    );
    let restart_json: Value = serde_json::from_str(&restart_stdout).unwrap();
    assert_eq!(restart_json["created"], json!(false));
    assert_eq!(restart_json["run"]["run_id"], json!(run_id));
    assert_eq!(fixture.requests.lock().unwrap().len(), 1);

    // Conflicting payload on same request key still fails and dispatches nothing.
    let (conflict_status, _, conflict_stderr) = run_one_shot_cli(
        retry_args("cli-replay-key", "DIFFERENT prompt"),
        &endpoint,
        &data_dir,
    )
    .await;
    assert!(!conflict_status.success(), "conflicting key must fail");
    assert_eq!(conflict_status.code(), Some(3), "stderr: {conflict_stderr}");

    // Fresh request key with deleted profile reaches backend and fails without model request.
    let (fresh_status, _, fresh_stderr) = run_one_shot_cli(
        retry_args("cli-fresh-missing-key", "replay prompt"),
        &endpoint,
        &data_dir,
    )
    .await;
    assert!(!fresh_status.success());
    assert_eq!(fresh_status.code(), Some(3), "stderr: {fresh_stderr}");
    assert!(fresh_stderr.to_lowercase().contains("not found"));
    assert_eq!(fixture.requests.lock().unwrap().len(), 1);

    daemon2.0.kill().await.unwrap();
}

async fn start_max_tokens_fixture(full: &'static str) -> SseFixture {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let release = Arc::new(Notify::new());
    let reqs_for_task = Arc::clone(&requests);

    let task = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let reqs = Arc::clone(&reqs_for_task);
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 8192];
                let head_end = loop {
                    if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break p + 4;
                    }
                    if socket.read(&mut chunk).await.unwrap_or(0) == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..]);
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
                    if socket.read(&mut chunk).await.unwrap_or(0) == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..]);
                }
                let target = head
                    .lines()
                    .next()
                    .unwrap_or("")
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or("")
                    .to_owned();
                let body: Value = serde_json::from_slice(&buf[head_end..head_end + clen]).unwrap();
                reqs.lock().unwrap().push((target, body));

                let head_ok = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
                if socket.write_all(head_ok).await.is_err()
                    || !send_sse_chunk(&mut socket, json!({"type":"response.output_text.delta","item_id":"msg_mt","output_index":0,"content_index":0,"delta":full}).to_string()).await
                {
                    return;
                }
                let done_text = json!({"type":"response.output_text.done","item_id":"msg_mt","output_index":0,"content_index":0,"text":full}).to_string();
                let incomplete = json!({
                    "type":"response.incomplete",
                    "response": {
                        "status":"incomplete",
                        "incomplete_details":{"reason":"max_output_tokens"},
                        "output":[{"id":"msg_mt","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":full,"annotations":[]}]}],
                        "usage":{"input_tokens":11,"output_tokens":5}
                    }
                }).to_string();
                let tail = format!("data: {done_text}\n\ndata: {incomplete}\n\ndata: [DONE]\n\n");
                let raw = format!("{:x}\r\n{}\r\n0\r\n\r\n", tail.len(), tail);
                let _ = socket.write_all(raw.as_bytes()).await;
                let _ = socket.flush().await;
            });
        }
    });

    SseFixture {
        base_url: format!("http://{addr}"),
        requests,
        release,
        task,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_max_tokens_labels_partial_and_exits_nonzero() {
    let prefix = "token-capped-部分";
    let full = "token-capped-部分🌊";
    let tmp = TempDir::new("cli-maxtok");
    let data_dir = tmp.path().join("data");
    let endpoint = format!("aq006-climt-{}", unique_id("e"));
    let ws_dir = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();

    let fixture = start_max_tokens_fixture(full).await;
    let mut daemon = spawn_daemon(&endpoint, &data_dir).await;
    let ctx = setup_profile(
        &endpoint,
        &data_dir,
        &ws_dir,
        ProfileSpec {
            id: "cli-maxtok-p",
            protocol: "openai-responses",
            base_url: fixture.base_url.clone(),
            model: "cli-maxtok-model",
            secret: Some(CANARY),
        },
    )
    .await;

    let (status, stdout, stderr) = run_one_shot_cli(
        vec![
            "run".to_owned(),
            "stream".to_owned(),
            "--session-id".to_owned(),
            ctx.session_id.clone(),
            "--request-key".to_owned(),
            "cli-maxtok-key".to_owned(),
            "--prompt".to_owned(),
            "cap me".to_owned(),
            "--profile-id".to_owned(),
            ctx.profile_id.clone(),
            "--max-output-tokens".to_owned(),
            "5".to_owned(),
            "--json".to_owned(),
        ],
        &endpoint,
        &data_dir,
    )
    .await;
    assert_eq!(
        status.code(),
        Some(6),
        "partial max-token run exits 6: {stderr}"
    );
    let mut delta_text = String::new();
    let mut run_id = String::new();
    let mut terminal = None;
    for line in stdout.lines().filter(|l| !l.trim().is_empty()) {
        let v: Value = serde_json::from_str(line).unwrap();
        match v["kind"].as_str() {
            Some("started") => run_id = v["run_id"].as_str().unwrap().to_owned(),
            Some("delta") => delta_text.push_str(v["text"].as_str().unwrap()),
            Some("terminal") => terminal = Some(v),
            _ => {}
        }
    }
    assert_eq!(delta_text, full);
    let terminal = terminal.expect("terminal summary line");
    assert_eq!(terminal["state"], json!("succeeded"));
    assert_eq!(terminal["message_status"], json!("partial"));
    assert_eq!(terminal["finish_reason"], json!("max_tokens"));
    assert_eq!(terminal["usage"]["output_tokens"], json!(5));
    assert!(stderr.contains(&fixture.base_url));

    let (watch_status, watch_stdout, watch_stderr) = run_one_shot_cli(
        vec![
            "run".to_owned(),
            "watch".to_owned(),
            "--run-id".to_owned(),
            run_id,
        ],
        &endpoint,
        &data_dir,
    )
    .await;
    assert_eq!(watch_status.code(), Some(6));
    assert!(watch_stdout.contains(prefix), "watch text: {watch_stdout}");
    assert!(
        watch_stderr.contains("message_status=partial"),
        "watch stderr: {watch_stderr}"
    );
    assert!(
        watch_stderr.contains("max_output_tokens"),
        "watch stderr: {watch_stderr}"
    );

    cleanup_profile(&endpoint, &data_dir, &ctx.profile_id).await;
    daemon.0.kill().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_ctrl_break_cancels_subscription_safely_without_duplicating_prefix() {
    use windows_sys::Win32::System::Console::{CTRL_BREAK_EVENT, GenerateConsoleCtrlEvent};
    use windows_sys::Win32::System::Threading::CREATE_NEW_PROCESS_GROUP;

    let tmp = TempDir::new("cli-ctrl-c-sub");
    let data_dir = tmp.path().join("data");
    let endpoint = format!("aq006-clictrl-{}", unique_id("e"));
    let ws_dir = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();

    let fixture =
        start_gated_fixture("信号前缀甲", "-后续不应显示", "信号前缀甲-后续不应显示").await;
    let mut daemon = spawn_daemon(&endpoint, &data_dir).await;
    let ctx = setup_profile(
        &endpoint,
        &data_dir,
        &ws_dir,
        ProfileSpec {
            id: "cli-ctrl-p",
            protocol: "openai-responses",
            base_url: fixture.base_url.clone(),
            model: "cli-ctrl-model",
            secret: Some(CANARY),
        },
    )
    .await;

    let mut stream_cmd = Command::new(cli_exe());
    stream_cmd
        .arg("run")
        .arg("stream")
        .arg("--session-id")
        .arg(&ctx.session_id)
        .arg("--request-key")
        .arg("ctrl-break-req")
        .arg("--prompt")
        .arg("synthetic signal prompt")
        .arg("--profile-id")
        .arg(&ctx.profile_id)
        .arg("--json")
        .args(conn_args(&endpoint, &data_dir));
    stream_cmd.creation_flags(CREATE_NEW_PROCESS_GROUP);
    let mut running = RunningCli::spawn(stream_cmd);
    let started_line = running.next_json_line(Duration::from_secs(10)).await;
    let run_id = started_line["run_id"].as_str().unwrap().to_owned();

    let mut live_text = String::new();
    while live_text != "信号前缀甲" {
        let line = running.next_json_line(Duration::from_secs(8)).await;
        assert_eq!(line["kind"], json!("delta"));
        live_text.push_str(line["text"].as_str().unwrap());
    }

    // Deliver CTRL_BREAK_EVENT to this child process group only (never to test runner).
    let pid = running.child.id().expect("child pid");
    let sent = unsafe { GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT, pid) };
    assert_ne!(
        sent,
        0,
        "GenerateConsoleCtrlEvent failed: {}",
        std::io::Error::last_os_error()
    );

    let (status, rest_stdout, stderr) = running.finish(Duration::from_secs(15)).await;
    assert_eq!(
        status.code(),
        Some(6),
        "cancelled stream must exit 6 (not broken-connection code 1); stderr={stderr} stdout={rest_stdout}"
    );
    assert!(
        !stderr.contains("ConnectionUnusable") && !stderr.contains("RPC response"),
        "must not surface reused broken subscription errors: {stderr}"
    );

    let mut resumed_delta = String::new();
    let mut terminal = None;
    for line in rest_stdout.lines().filter(|l| !l.trim().is_empty()) {
        let v: Value = serde_json::from_str(line).unwrap();
        if v["kind"] == json!("delta") {
            resumed_delta.push_str(v["text"].as_str().unwrap());
        } else if v["kind"] == json!("terminal") {
            terminal = Some(v);
        }
    }
    assert_eq!(
        format!("{live_text}{resumed_delta}"),
        "信号前缀甲",
        "reconnect from committed cursor must not duplicate or add uncommitted bytes"
    );
    let terminal = terminal.expect("cancelled terminal summary emitted");
    assert_eq!(terminal["state"], json!("cancelled"));
    assert_eq!(terminal["message_status"], json!("partial"));

    let (out_status, out_stdout, _) = run_one_shot_cli(
        vec!["run".into(), "output".into(), "--run-id".into(), run_id],
        &endpoint,
        &data_dir,
    )
    .await;
    assert!(out_status.success());
    assert_eq!(
        serde_json::from_str::<Value>(&out_stdout).unwrap()["text"],
        json!("信号前缀甲")
    );

    cleanup_profile(&endpoint, &data_dir, &ctx.profile_id).await;
    daemon.0.kill().await.unwrap();
}
