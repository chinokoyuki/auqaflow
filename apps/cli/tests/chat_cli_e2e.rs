#![cfg(windows)]

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use auqaflow_client::{ClientOptions, DaemonClient};
use auqaflow_core::CredentialStore;
use auqaflow_protocol::{
    ChatTurnStartParams, CredentialSetParams, ProfileDeleteParams, ProfileImportParams,
    ProfileListParams, WorkspaceOpenParams,
};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::task::JoinHandle;
use tokio::time::timeout;

const CANARY: &str = "sk-synthetic-aq007-cli-canary-44dd8811";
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
        let path = std::env::temp_dir().join(format!("aq007-cli-{label}-{}", unique_id("t")));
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

struct DaemonGuard(Child);
impl Drop for DaemonGuard {
    fn drop(&mut self) {
        let _ = self.0.start_kill();
    }
}

async fn spawn_daemon(endpoint: &str, data_dir: &Path) -> DaemonGuard {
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
    let guard = DaemonGuard(child);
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
    guard
}

async fn run_one_shot_cli(
    mut args: Vec<String>,
    endpoint: &str,
    data_dir: &Path,
) -> (std::process::ExitStatus, String, String) {
    args.extend(conn_args(endpoint, data_dir));
    let mut cmd = Command::new(cli_exe());
    cmd.args(&args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let out = timeout(Duration::from_secs(20), cmd.output())
        .await
        .expect("one-shot CLI completes")
        .unwrap();
    let stdout = String::from_utf8(out.stdout).unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(
        !stdout.contains(CANARY) && !stderr.contains(CANARY),
        "canary leaked in CLI output"
    );
    (out.status, stdout, stderr)
}

struct VaultRefs(Vec<auqaflow_core::CredentialRef>);
impl Drop for VaultRefs {
    fn drop(&mut self) {
        let vault = auqaflow_platform::WindowsCredentialVault::new();
        for r in &self.0 {
            let _ = vault.clear(r);
        }
    }
}

async fn setup_session_and_profile(
    endpoint: &str,
    data_dir: &Path,
    ws_dir: &Path,
    profile_id: &str,
    base_url: &str,
    model: &str,
) -> (String, VaultRefs) {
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
        .session_create(auqaflow_protocol::SessionCreateParams {
            workspace_id: ws.workspace_id,
            title: Some("chat-e2e".to_owned()),
        })
        .await
        .unwrap();
    let p = client
        .profile_import(ProfileImportParams {
            json: json!({
                "format": "auqaflow.profile/1",
                "id": profile_id,
                "protocol": "openai-responses",
                "base_url": base_url,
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
    client.close().await;

    let canonical_dir = auqaflow_platform::canonical_store_dir(data_dir).unwrap();
    let store_key = auqaflow_platform::store_identity(&canonical_dir).unwrap();
    let conn = rusqlite::Connection::open_with_flags(
        canonical_dir.join("state.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let cref: Option<String> = conn
        .query_row(
            "SELECT credential_ref FROM provider_profiles WHERE id = ?1",
            rusqlite::params![profile_id],
            |row| row.get(0),
        )
        .unwrap();
    let target = auqaflow_application::vault_target_for(&store_key, profile_id, &cref.unwrap());
    (
        session.session_id,
        VaultRefs(vec![auqaflow_core::CredentialRef::new(target)]),
    )
}

async fn delete_profile(endpoint: &str, data_dir: &Path, profile_id: &str) {
    let mut client = DaemonClient::connect_existing(&options(endpoint, data_dir))
        .await
        .unwrap();
    let _ = client
        .profile_delete(ProfileDeleteParams {
            id: profile_id.to_owned(),
            expected_store_identity: client.expected_store_identity().to_owned(),
        })
        .await;
    client.close().await;
}

fn scan_store_canary(data_dir: &Path) {
    for entry in std::fs::read_dir(data_dir).into_iter().flatten().flatten() {
        if entry.file_name().to_string_lossy().starts_with("state.db") {
            let bytes = std::fs::read(entry.path()).unwrap();
            assert!(
                !String::from_utf8_lossy(&bytes).contains(CANARY),
                "canary leaked in store file"
            );
        }
    }
}

enum SseStep {
    Complete {
        text: String,
        in_tokens: u32,
        out_tokens: u32,
    },
    GatedPartial {
        first: String,
    },
}

struct CliFixture {
    base_url: String,
    requests: Arc<Mutex<Vec<Value>>>,
    task: JoinHandle<()>,
}

impl CliFixture {
    async fn start(steps: Vec<SseStep>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let plans = Arc::new(Mutex::new(VecDeque::from(steps)));
        let rt = Arc::clone(&requests);
        let pt = Arc::clone(&plans);
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let rq = Arc::clone(&rt);
                let pl = Arc::clone(&pt);
                tokio::spawn(async move {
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
                    let body: Value = serde_json::from_slice(&buf[head_end..head_end + clen])
                        .unwrap_or(Value::Null);
                    let req_index = {
                        let mut all = rq.lock().unwrap();
                        all.push(body);
                        all.len()
                    };
                    let step = pl.lock().unwrap().pop_front().unwrap_or(SseStep::Complete {
                        text: "extra-default".to_owned(),
                        in_tokens: 2,
                        out_tokens: 3,
                    });
                    let _ = socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n").await;
                    let item_id = format!("msg_{req_index}");
                    match step {
                        SseStep::Complete {
                            text,
                            in_tokens,
                            out_tokens,
                        } => {
                            let d = sse(
                                &json!({"type":"response.output_text.delta","item_id":item_id,"output_index":0,"content_index":0,"delta":text}),
                            );
                            let done = sse(
                                &json!({"type":"response.output_text.done","item_id":item_id,"output_index":0,"content_index":0,"text":text}),
                            );
                            let comp = sse(&json!({
                                "type":"response.completed",
                                "response": {
                                    "status":"completed",
                                    "output":[{"id":item_id,"type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":text,"annotations":[]}]}],
                                    "usage":{"input_tokens":in_tokens,"output_tokens":out_tokens}
                                }
                            }));
                            let tail = format!("{d}{done}{comp}data: [DONE]\n\n");
                            let _ = send_chunk(&mut socket, tail.as_bytes()).await;
                            let _ = socket.write_all(b"0\r\n\r\n").await;
                            let _ = socket.flush().await;
                        }
                        SseStep::GatedPartial { first } => {
                            let d = sse(
                                &json!({"type":"response.output_text.delta","item_id":item_id,"output_index":0,"content_index":0,"delta":first}),
                            );
                            if !send_chunk(&mut socket, d.as_bytes()).await {
                                return;
                            }
                            let mut discard = [0u8; 512];
                            let _ =
                                timeout(Duration::from_secs(20), socket.read(&mut discard)).await;
                        }
                    }
                });
            }
        });
        Self {
            base_url: format!("http://{addr}"),
            requests,
            task,
        }
    }

    fn count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }

    fn request_matching(&self, needle: &str) -> Option<Value> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .find(|b| {
                b.get("input")
                    .unwrap_or(&Value::Null)
                    .to_string()
                    .contains(needle)
            })
            .cloned()
    }

    fn last_request(&self) -> Value {
        self.requests
            .lock()
            .unwrap()
            .last()
            .cloned()
            .expect("fixture received request")
    }
}

impl Drop for CliFixture {
    fn drop(&mut self) {
        self.task.abort();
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

struct InteractiveChat {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    stderr_shared: Arc<Mutex<String>>,
}

impl InteractiveChat {
    fn spawn(mut cmd: Command) -> Self {
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut child = cmd.spawn().unwrap();
        let stdin = child.stdin.take().unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        let mut stderr = child.stderr.take().unwrap();
        let stderr_shared = Arc::new(Mutex::new(String::new()));
        let sb = Arc::clone(&stderr_shared);
        tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            loop {
                match stderr.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => sb
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .push_str(&String::from_utf8_lossy(&buf[..n])),
                }
            }
        });
        Self {
            child,
            stdin: Some(stdin),
            stdout,
            stderr_shared,
        }
    }

    async fn write_line(&mut self, line: &str) {
        let stdin = self.stdin.as_mut().expect("stdin open");
        stdin
            .write_all(format!("{line}\n").as_bytes())
            .await
            .unwrap();
        stdin.flush().await.unwrap();
    }

    fn close_stdin(&mut self) {
        let _ = self.stdin.take();
    }

    async fn next_json(&mut self, bound: Duration) -> Value {
        let mut line = String::new();
        let res = timeout(bound, self.stdout.read_line(&mut line)).await;
        if !matches!(res, Ok(Ok(n)) if n > 0) {
            let status = self.child.try_wait().ok().flatten();
            let stderr = self
                .stderr_shared
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone();
            panic!(
                "chat stdout closed/timed out (res={res:?}); status={status:?}; stderr={stderr}"
            );
        }
        assert!(!line.contains(CANARY));
        serde_json::from_str(line.trim()).unwrap_or_else(|e| panic!("invalid JSON {line:?}: {e}"))
    }

    async fn finish(mut self, bound: Duration) -> (std::process::ExitStatus, String, String) {
        self.close_stdin();
        let mut rest = String::new();
        let _ = timeout(
            Duration::from_secs(3),
            self.stdout.read_to_string(&mut rest),
        )
        .await;
        let status = timeout(bound, self.child.wait())
            .await
            .expect("chat child exits")
            .unwrap();
        tokio::time::sleep(Duration::from_millis(60)).await;
        let stderr = self
            .stderr_shared
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        assert!(
            !rest.contains(CANARY) && !stderr.contains(CANARY),
            "canary leaked on chat exit"
        );
        (status, rest, stderr)
    }
}

fn chat_cmd(endpoint: &str, data_dir: &Path, session_id: &str, profile_id: &str) -> Command {
    let mut cmd = Command::new(cli_exe());
    cmd.arg("chat")
        .arg("--session-id")
        .arg(session_id)
        .arg("--profile-id")
        .arg(profile_id)
        .arg("--json")
        .args(conn_args(endpoint, data_dir));
    cmd
}

async fn read_until_terminal(chat: &mut InteractiveChat) -> (Vec<Value>, Value) {
    let mut lines = Vec::new();
    timeout(Duration::from_secs(20), async {
        loop {
            let line = chat.next_json(Duration::from_secs(15)).await;
            let is_term = line.get("kind") == Some(&json!("terminal"));
            lines.push(line.clone());
            if is_term {
                break;
            }
        }
    })
    .await
    .expect("terminal event received before timeout");
    let terminal = lines.last().unwrap().clone();
    (lines, terminal)
}

fn delta_text(lines: &[Value]) -> String {
    lines
        .iter()
        .filter(|l| l.get("kind") == Some(&json!("delta")))
        .map(|l| l["text"].as_str().unwrap_or_default())
        .collect()
}

fn started_line(lines: &[Value]) -> &Value {
    lines
        .iter()
        .find(|l| l.get("kind") == Some(&json!("turn_started")))
        .expect("turn_started line present")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interactive_chat_two_turns_cancel_third_restart_resume_fourth_and_second_client() {
    let fixture = CliFixture::start(vec![
        SseStep::Complete {
            text: "第一回复🌊".to_owned(),
            in_tokens: 17,
            out_tokens: 23,
        },
        SseStep::Complete {
            text: "第二完整回复".to_owned(),
            in_tokens: 21,
            out_tokens: 29,
        },
        SseStep::GatedPartial {
            first: "第三段部分".to_owned(),
        },
        SseStep::Complete {
            text: "第四回复🌊".to_owned(),
            in_tokens: 33,
            out_tokens: 37,
        },
    ])
    .await;

    let tmp = TempDir::new("chat-flow");
    let data_dir = tmp.path().join("data");
    let ws_dir = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();
    let endpoint = format!("aq007-flow-{}", unique_id("e"));
    let mut daemon = spawn_daemon(&endpoint, &data_dir).await;
    let (session_id, _vault_guard) = setup_session_and_profile(
        &endpoint,
        &data_dir,
        &ws_dir,
        "cli-flow-p",
        &fixture.base_url,
        "chat-bound-model",
    )
    .await;

    // CLI process #1.
    let mut chat1 =
        InteractiveChat::spawn(chat_cmd(&endpoint, &data_dir, &session_id, "cli-flow-p"));
    // Startup emits history_page then session.
    let first = chat1.next_json(Duration::from_secs(10)).await;
    assert_eq!(first["kind"], json!("session"));
    assert_eq!(first["session_id"], json!(session_id));
    let second = chat1.next_json(Duration::from_secs(10)).await;
    assert_eq!(second["kind"], json!("history_page"));

    // Turn 1.
    chat1.write_line("第一用户提示-雪").await;
    let (lines1, term1) = read_until_terminal(&mut chat1).await;
    assert_eq!(term1["state"], json!("succeeded"));
    assert_eq!(term1["message_status"], json!("complete"));
    assert_eq!(delta_text(&lines1), "第一回复🌊");
    assert_eq!(term1["usage"]["input_tokens"], json!(17));
    assert_eq!(term1["usage"]["output_tokens"], json!(23));
    let r1 = started_line(&lines1)["run_id"].as_str().unwrap().to_owned();

    // Turn 2.
    chat1.write_line("第二用户提示-海").await;
    let (lines2, term2) = read_until_terminal(&mut chat1).await;
    assert_eq!(term2["state"], json!("succeeded"));
    let r2 = started_line(&lines2)["run_id"].as_str().unwrap().to_owned();
    assert_ne!(r1, r2);
    let ctx2 = lines2
        .iter()
        .find(|l| l.get("kind") == Some(&json!("context")))
        .unwrap();
    assert_eq!(ctx2["context"]["included_run_ids"], json!([r1]));
    assert_eq!(delta_text(&lines2), "第二完整回复");

    let req2 = fixture.request_matching("第二用户提示-海").unwrap();
    assert_eq!(req2["model"], json!("chat-bound-model"));
    assert_eq!(
        req2["input"],
        json!([
            {"role":"user","content":"第一用户提示-雪"},
            {"role":"assistant","content":"第一回复🌊"},
            {"role":"user","content":"第二用户提示-海"},
        ])
    );

    // Second process observes existing run via `run watch` and `run output`.
    let (watch_status, watch_out, _) = run_one_shot_cli(
        vec![
            "run".into(),
            "watch".into(),
            "--run-id".into(),
            r2.clone(),
            "--json".into(),
        ],
        &endpoint,
        &data_dir,
    )
    .await;
    assert!(watch_status.success());
    let mut watch_text = String::new();
    for line in watch_out.lines().filter(|l| !l.trim().is_empty()) {
        let v: Value = serde_json::from_str(line).unwrap();
        if v["kind"] == json!("delta") {
            watch_text.push_str(v["text"].as_str().unwrap_or_default());
        }
    }
    assert_eq!(watch_text, "第二完整回复");

    // Turn 3: incremental partial visible before cancel from a second process.
    chat1.write_line("第三用户提示-取消我").await;
    let mut turn3_text = String::new();
    let mut r3 = String::new();
    loop {
        let line = chat1.next_json(Duration::from_secs(10)).await;
        match line["kind"].as_str() {
            Some("context") => {}
            Some("turn_started") => r3 = line["run_id"].as_str().unwrap().to_owned(),
            Some("delta") => {
                turn3_text.push_str(line["text"].as_str().unwrap_or_default());
                if turn3_text == "第三段部分" {
                    break;
                }
            }
            other => panic!("unexpected line before turn 3 delta: {line} ({other:?})"),
        }
    }
    assert!(!r3.is_empty());

    let (cancel_status, _, _) = run_one_shot_cli(
        vec!["run".into(), "cancel".into(), "--run-id".into(), r3.clone()],
        &endpoint,
        &data_dir,
    )
    .await;
    assert!(cancel_status.success());

    let mut cancel_lines = Vec::new();
    let term3 = timeout(Duration::from_secs(15), async {
        loop {
            let l = chat1.next_json(Duration::from_secs(10)).await;
            if l["kind"] == json!("delta") {
                turn3_text.push_str(l["text"].as_str().unwrap_or_default());
            }
            let term = l["kind"] == json!("terminal");
            cancel_lines.push(l.clone());
            if term {
                break l;
            }
        }
    })
    .await
    .expect("cancelled terminal arrives");
    assert_eq!(
        turn3_text, "第三段部分",
        "partial output not duplicated on cancel"
    );
    assert_eq!(term3["state"], json!("cancelled"));
    assert_eq!(term3["message_status"], json!("partial"));

    // Orderly exit of CLI #1.
    chat1.write_line("/exit").await;
    let (status1, _, _) = chat1.finish(Duration::from_secs(10)).await;
    assert!(status1.success(), "CLI #1 exited with {status1}");

    // Restart daemon, then reopen CLI #2 and resume same session.
    daemon.0.kill().await.unwrap();
    let mut daemon2 = spawn_daemon(&endpoint, &data_dir).await;

    let mut chat2 =
        InteractiveChat::spawn(chat_cmd(&endpoint, &data_dir, &session_id, "cli-flow-p"));
    assert_eq!(
        chat2.next_json(Duration::from_secs(10)).await["kind"],
        json!("session")
    );
    let mut history_turns = Vec::new();
    while history_turns.len() < 3 {
        let line = chat2.next_json(Duration::from_secs(10)).await;
        if line["kind"] == json!("history_turn") {
            history_turns.push(line);
        } else {
            assert_eq!(line["kind"], json!("history_page"));
        }
    }
    assert_eq!(
        history_turns.len(),
        3,
        "three prior turns restored on reopen"
    );
    let h3 = history_turns
        .iter()
        .find(|h| h["run_id"] == json!(r3))
        .unwrap();
    assert_eq!(h3["message_status"], json!("partial"));
    assert_eq!(h3["finish_reason"], json!("cancelled"));
    assert_eq!(h3["display_text"], json!("第三段部分"));
    assert!(h3["status_label"].as_str().unwrap().contains("partial"));
    let h1 = history_turns
        .iter()
        .find(|h| h["run_id"] == json!(r1))
        .unwrap();
    assert_eq!(h1["message_status"], json!("complete"));
    assert_eq!(h1["display_text"], json!("第一回复🌊"));

    // Turn 4 after resume.
    chat2.write_line("第四用户提示-恢复").await;
    let (lines4, term4) = read_until_terminal(&mut chat2).await;
    assert_eq!(term4["state"], json!("succeeded"));
    assert_eq!(term4["message_status"], json!("complete"));
    assert_eq!(delta_text(&lines4), "第四回复🌊");
    let r4 = started_line(&lines4)["run_id"].as_str().unwrap().to_owned();
    assert!(r4 != r1 && r4 != r2 && r4 != r3);

    let ctx4 = lines4
        .iter()
        .find(|l| l.get("kind") == Some(&json!("context")))
        .unwrap();
    assert_eq!(
        ctx4["context"]["included_run_ids"],
        json!([r1, r2]),
        "turn 4 context includes only completed pairs t1 and t2"
    );
    let has_cancelled_reason = ctx4["context"]["omitted_by_reason"]
        .as_array()
        .unwrap()
        .iter()
        .any(|c| c["reason"] == json!("cancelled") && c["count"].as_u64().unwrap() >= 1);
    assert!(has_cancelled_reason, "cancelled omission reason surfaced");

    let req4 = fixture.request_matching("第四用户提示-恢复").unwrap();
    assert_eq!(
        req4["input"],
        json!([
            {"role":"user","content":"第一用户提示-雪"},
            {"role":"assistant","content":"第一回复🌊"},
            {"role":"user","content":"第二用户提示-海"},
            {"role":"assistant","content":"第二完整回复"},
            {"role":"user","content":"第四用户提示-恢复"},
        ]),
        "turn 4 HTTP payload excludes cancelled pair/prompt and repeats nothing"
    );
    assert_eq!(req4["model"], json!("chat-bound-model"));

    // Independent typed client also sees consistent durable history & partial output.
    let mut observer = DaemonClient::connect_existing(&options(&endpoint, &data_dir))
        .await
        .unwrap();
    let hpage = observer
        .chat_history(auqaflow_protocol::ChatHistoryParams {
            session_id: session_id.clone(),
            expected_store_identity: observer.expected_store_identity().to_owned(),
            offset: None,
            limit: Some(10),
        })
        .await
        .unwrap();
    assert_eq!(hpage.turns.len(), 4);
    let r3_turn = hpage.turns.iter().find(|t| t.run_id == r3).unwrap();
    assert_eq!(r3_turn.message_status, "partial");
    let r3_out = observer
        .run_output(auqaflow_protocol::RunOutputParams {
            run_id: r3.clone(),
            after_byte: None,
            max_bytes: Some(32768),
        })
        .await
        .unwrap();
    assert_eq!(r3_out.text, "第三段部分");
    observer.close().await;

    chat2.write_line("/exit").await;
    let (status2, _, _) = chat2.finish(Duration::from_secs(10)).await;
    assert!(status2.success());

    scan_store_canary(&data_dir);
    delete_profile(&endpoint, &data_dir, "cli-flow-p").await;
    daemon2.0.kill().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_chat_ctrl_break_cancels_turn_and_loop_continues_without_duplicates() {
    use windows_sys::Win32::System::Console::{CTRL_BREAK_EVENT, GenerateConsoleCtrlEvent};
    use windows_sys::Win32::System::Threading::CREATE_NEW_PROCESS_GROUP;

    let fixture = CliFixture::start(vec![
        SseStep::GatedPartial {
            first: "键盘中断段".to_owned(),
        },
        SseStep::Complete {
            text: "中断后继续答复".to_owned(),
            in_tokens: 9,
            out_tokens: 10,
        },
    ])
    .await;
    let tmp = TempDir::new("chat-ctrl");
    let data_dir = tmp.path().join("data");
    let ws_dir = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();
    let endpoint = format!("aq007-ctrl-{}", unique_id("e"));
    let mut daemon = spawn_daemon(&endpoint, &data_dir).await;
    let (session_id, _vg) = setup_session_and_profile(
        &endpoint,
        &data_dir,
        &ws_dir,
        "ctrl-p",
        &fixture.base_url,
        "ctrl-model",
    )
    .await;

    let mut cmd = chat_cmd(&endpoint, &data_dir, &session_id, "ctrl-p");
    cmd.creation_flags(CREATE_NEW_PROCESS_GROUP);
    let mut chat = InteractiveChat::spawn(cmd);
    assert_eq!(
        chat.next_json(Duration::from_secs(10)).await["kind"],
        json!("session")
    );
    assert_eq!(
        chat.next_json(Duration::from_secs(10)).await["kind"],
        json!("history_page")
    );

    chat.write_line("第一键盘提示").await;
    let mut text_seen = String::new();
    let mut run_id = String::new();
    loop {
        let line = chat.next_json(Duration::from_secs(10)).await;
        if line["kind"] == json!("turn_started") {
            run_id = line["run_id"].as_str().unwrap().to_owned();
        } else if line["kind"] == json!("delta") {
            text_seen.push_str(line["text"].as_str().unwrap_or_default());
            if text_seen == "键盘中断段" {
                break;
            }
        }
    }

    let pid = chat.child.id().unwrap();
    assert_ne!(
        unsafe { GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT, pid) },
        0
    );

    // CLI cancels current turn, prints cancelled terminal and stays in loop for next prompt.
    let mut after_break_text = text_seen.clone();
    let term = timeout(Duration::from_secs(15), async {
        loop {
            let l = chat.next_json(Duration::from_secs(10)).await;
            if l["kind"] == json!("delta") {
                after_break_text.push_str(l["text"].as_str().unwrap_or_default());
            }
            if l["kind"] == json!("terminal") {
                break l;
            }
        }
    })
    .await
    .expect("Ctrl+Break cancelled turn terminal");
    assert_eq!(term["state"], json!("cancelled"));
    assert_eq!(term["message_status"], json!("partial"));
    assert_eq!(
        after_break_text, "键盘中断段",
        "reconnected subscription did not duplicate bytes"
    );

    // Next prompt in SAME CLI process succeeds.
    chat.write_line("中断后继续提问-Unicode雪🌊").await;
    let (lines2, term2) = read_until_terminal(&mut chat).await;
    assert_eq!(term2["state"], json!("succeeded"));
    assert_eq!(delta_text(&lines2), "中断后继续答复");
    let req2 = fixture
        .request_matching("中断后继续提问-Unicode雪🌊")
        .unwrap();
    assert_eq!(
        req2["input"],
        json!([{"role":"user","content":"中断后继续提问-Unicode雪🌊"}]),
        "cancelled first turn excluded from next request context"
    );
    assert!(fixture.request_matching("第一键盘提示").is_some());

    // Idle prompt Ctrl+Break exits cleanly WITHOUT closing stdin (no hang on reader thread).
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_ne!(
        unsafe { GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT, pid) },
        0
    );
    let idle_status = timeout(Duration::from_secs(5), chat.child.wait())
        .await
        .expect("idle Ctrl+Break exits chat process promptly without closing stdin")
        .unwrap();
    assert!(
        idle_status.success(),
        "idle interrupt exit status {idle_status}"
    );
    chat.close_stdin();
    let (_status, _, _stderr) = chat.finish(Duration::from_secs(5)).await;
    assert!(!run_id.is_empty());
    scan_store_canary(&data_dir);
    delete_profile(&endpoint, &data_dir, "ctrl-p").await;
    daemon.0.kill().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_chat_destination_consent_decline_accept_slash_profile_and_one_shot_replay() {
    let fixture_a = CliFixture::start(vec![
        SseStep::Complete {
            text: "A的完整答案".to_owned(),
            in_tokens: 5,
            out_tokens: 7,
        },
        SseStep::Complete {
            text: "A第二答案".to_owned(),
            in_tokens: 8,
            out_tokens: 9,
        },
    ])
    .await;
    let fixture_b = CliFixture::start(vec![
        SseStep::Complete {
            text: "B的完整答案".to_owned(),
            in_tokens: 11,
            out_tokens: 13,
        },
        SseStep::Complete {
            text: "B第二答案".to_owned(),
            in_tokens: 12,
            out_tokens: 14,
        },
    ])
    .await;
    let tmp = TempDir::new("chat-consent");
    let data_dir = tmp.path().join("data");
    let ws_dir = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();
    let endpoint = format!("aq007-cc-{}", unique_id("e"));
    let mut daemon = spawn_daemon(&endpoint, &data_dir).await;
    let ws_path_str = ws_dir.to_string_lossy().to_string();

    // Create session + profile A via setup helper; profile B via a second profile import on same client.
    let (session_id, _vg_a) = setup_session_and_profile(
        &endpoint,
        &data_dir,
        &ws_dir,
        "consent-pa",
        &fixture_a.base_url,
        "model-cli-a",
    )
    .await;
    let mut client = DaemonClient::connect_existing(&options(&endpoint, &data_dir))
        .await
        .unwrap();
    let p_b = client
        .profile_import(ProfileImportParams {
            json: json!({
                "format": "auqaflow.profile/1",
                "id": "consent-pb",
                "protocol": "openai-responses",
                "base_url": fixture_b.base_url,
                "model": "model-cli-b",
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
    client
        .credential_set(CredentialSetParams {
            profile_id: p_b.id.clone(),
            secret: CANARY.to_owned(),
            expected_store_identity: client.expected_store_identity().to_owned(),
            expected_base_url: p_b.base_url.clone(),
            expected_revision: p_b.revision.clone(),
        })
        .await
        .unwrap();
    client.close().await;
    let _ = ws_path_str;

    // One-shot --prompt exact retry with fixed --request-key on profile A.
    let one_args = vec![
        "chat".to_string(),
        "--session-id".into(),
        session_id.clone(),
        "--profile-id".into(),
        "consent-pa".into(),
        "--prompt".into(),
        "A的第一问".into(),
        "--request-key".into(),
        "cli-fixed-key-1".into(),
        "--no-restore".into(),
        "--json".into(),
    ];
    let (s_a1, out_a1, err_a1) = run_one_shot_cli(one_args.clone(), &endpoint, &data_dir).await;
    assert!(s_a1.success(), "one-shot turn 1 failed: {err_a1}\n{out_a1}");
    let (s_a2, out_a2, err_a2) = run_one_shot_cli(one_args, &endpoint, &data_dir).await;
    assert!(s_a2.success(), "one-shot exact replay failed: {err_a2}");
    let started_a1: Vec<Value> = out_a1
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    let started_a2: Vec<Value> = out_a2
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    assert_eq!(
        started_line(&started_a1)["run_id"],
        started_line(&started_a2)["run_id"]
    );
    assert_eq!(started_line(&started_a1)["created"], json!(true));
    assert_eq!(started_line(&started_a2)["created"], json!(false));
    assert_eq!(
        fixture_a.count(),
        1,
        "one-shot idempotent replay dispatched once"
    );

    // Interactive session on A with /profile switch to B, consent decline then accept.
    let mut chat =
        InteractiveChat::spawn(chat_cmd(&endpoint, &data_dir, &session_id, "consent-pa"));
    assert_eq!(
        chat.next_json(Duration::from_secs(10)).await["kind"],
        json!("session")
    );
    let mut saw_history_turn = false;
    while !saw_history_turn {
        let line = chat.next_json(Duration::from_secs(10)).await;
        if line["kind"] == json!("history_turn") {
            saw_history_turn = true;
        } else {
            assert_eq!(line["kind"], json!("history_page"));
        }
    }

    chat.write_line("/profile consent-pb").await;
    // Slash command produces no stdout line; send first B turn prompt next.
    chat.write_line("切到B的问题-一").await;
    let ctx_decline = loop {
        let l = chat.next_json(Duration::from_secs(10)).await;
        if l["kind"] == json!("context") {
            break l;
        }
    };
    assert_eq!(ctx_decline["requires_consent"], json!(true));
    chat.write_line("n").await; // decline history share
    let declined = chat.next_json(Duration::from_secs(10)).await;
    assert_eq!(
        declined["kind"],
        json!("consent_declined"),
        "expected consent_declined, got {declined}"
    );
    assert_eq!(fixture_b.count(), 0, "declined consent sent nothing to B");

    // Try again and accept via 'y'.
    chat.write_line("切到B的问题-二").await;
    let ctx_accept = loop {
        let l = chat.next_json(Duration::from_secs(10)).await;
        if l["kind"] == json!("context") {
            assert_eq!(l["requires_consent"], json!(true));
            break l;
        }
    };
    assert_eq!(
        ctx_accept["context"]["included_run_ids"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    chat.write_line("y").await;
    let (lines_b, term_b) = read_until_terminal(&mut chat).await;
    assert_eq!(term_b["state"], json!("succeeded"));
    assert_eq!(delta_text(&lines_b), "B的完整答案");
    assert_eq!(fixture_b.count(), 1);
    let req_b = fixture_b.last_request();
    assert_eq!(req_b["model"], json!("model-cli-b"));
    assert_eq!(
        req_b["input"],
        json!([
            {"role":"user","content":"A的第一问"},
            {"role":"assistant","content":"A的完整答案"},
            {"role":"user","content":"切到B的问题-二"},
        ])
    );

    chat.write_line("/exit").await;
    let (status, _, stderr) = chat.finish(Duration::from_secs(10)).await;
    assert!(
        status.success(),
        "interactive consent chat exit {status}: {stderr}"
    );

    // Explicit --yes-history flag path: session now has a completed B pair, so switching back to A
    // includes a cross-destination pair and requires consent; flag authorizes it explicitly.
    let count_a_before_yes = fixture_a.count();
    let yes_args = vec![
        "chat".to_string(),
        "--session-id".into(),
        session_id.clone(),
        "--profile-id".into(),
        "consent-pa".into(),
        "--prompt".into(),
        "带yes标志回A的问题".into(),
        "--yes-history".into(),
        "--no-restore".into(),
        "--json".into(),
    ];
    let (yes_status, yes_out, yes_err) = run_one_shot_cli(yes_args, &endpoint, &data_dir).await;
    assert!(
        yes_status.success(),
        "--yes-history failed: {yes_err}\n{yes_out}"
    );
    assert_eq!(fixture_a.count(), count_a_before_yes + 1);
    assert!(yes_out.contains("\"message_status\":\"complete\""));

    // Clean profiles.
    delete_profile(&endpoint, &data_dir, "consent-pa").await;
    delete_profile(&endpoint, &data_dir, "consent-pb").await;
    scan_store_canary(&data_dir);
    daemon.0.kill().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reviewer_cli_exact_retry_after_profile_deletion_and_later_cross_dest_history() {
    let fixture_a = CliFixture::start(vec![
        SseStep::Complete {
            text: "original admitted reply".to_owned(),
            in_tokens: 4,
            out_tokens: 5,
        },
        SseStep::Complete {
            text: "later same-profile reply".to_owned(),
            in_tokens: 6,
            out_tokens: 7,
        },
    ])
    .await;
    let fixture_b = CliFixture::start(vec![SseStep::Complete {
        text: "cross-destination reply".to_owned(),
        in_tokens: 8,
        out_tokens: 9,
    }])
    .await;

    let tmp = TempDir::new("cli-exact-replay");
    let data_dir = tmp.path().join("data");
    let ws_dir = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();
    let endpoint = format!("aq007-replay-{}", unique_id("e"));
    let mut daemon = spawn_daemon(&endpoint, &data_dir).await;
    let (session_id, mut vault_guard) = setup_session_and_profile(
        &endpoint,
        &data_dir,
        &ws_dir,
        "review-profile",
        &fixture_a.base_url,
        "orig-model",
    )
    .await;

    let mut client = DaemonClient::connect_existing(&options(&endpoint, &data_dir))
        .await
        .unwrap();
    let store_id = client.expected_store_identity().to_owned();
    let orig_profile = client
        .profile_list(ProfileListParams {
            limit: Some(1),
            id: Some("review-profile".to_owned()),
            expected_store_identity: store_id.clone(),
        })
        .await
        .unwrap()
        .profiles
        .into_iter()
        .next()
        .unwrap();

    // Cross-destination profile B added to session history AFTER original admission.
    let pb = client
        .profile_import(ProfileImportParams {
            json: json!({
                "format": "auqaflow.profile/1",
                "id": "review-profile-b",
                "protocol": "openai-responses",
                "base_url": fixture_b.base_url,
                "model": "model-b",
                "timeout_ms": 10000,
                "capabilities": {"streaming": true, "usage": true}
            })
            .to_string(),
            on_duplicate: None,
            expected_store_identity: store_id.clone(),
        })
        .await
        .unwrap()
        .profile;
    client
        .credential_set(CredentialSetParams {
            profile_id: pb.id.clone(),
            secret: CANARY.to_owned(),
            expected_store_identity: store_id.clone(),
            expected_base_url: pb.base_url.clone(),
            expected_revision: pb.revision.clone(),
        })
        .await
        .unwrap();
    let canonical_dir = auqaflow_platform::canonical_store_dir(&data_dir).unwrap();
    let store_key = auqaflow_platform::store_identity(&canonical_dir).unwrap();
    {
        let conn = rusqlite::Connection::open_with_flags(
            canonical_dir.join("state.db"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let cref: String = conn
            .query_row(
                "SELECT credential_ref FROM provider_profiles WHERE id = 'review-profile-b'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let target = auqaflow_application::vault_target_for(&store_key, "review-profile-b", &cref);
        vault_guard
            .0
            .push(auqaflow_core::CredentialRef::new(target));
    }
    client.close().await;

    let replay_args = vec![
        "chat".to_string(),
        "--session-id".into(),
        session_id.clone(),
        "--profile-id".into(),
        "review-profile".into(),
        "--prompt".into(),
        "synthetic replay prompt".into(),
        "--request-key".into(),
        "review-cli-key".into(),
        "--no-restore".into(),
        "--json".into(),
    ];

    let (s1, out1, err1) = run_one_shot_cli(replay_args.clone(), &endpoint, &data_dir).await;
    assert!(s1.success(), "first run failed: {err1}\n{out1}");
    let lines1: Vec<Value> = out1
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    let started1 = started_line(&lines1);
    assert_eq!(started1["created"], json!(true));
    let run_id = started1["run_id"].as_str().unwrap().to_owned();
    let context1 = lines1
        .iter()
        .find(|l| l.get("kind") == Some(&json!("context")))
        .unwrap()["context"]
        .clone();
    assert_eq!(context1["included_run_ids"], json!([]));
    assert_eq!(fixture_a.count(), 1);

    // Identical typed chat.turn_start with original selection returns created:false.
    {
        let mut typed = DaemonClient::connect_existing(&options(&endpoint, &data_dir))
            .await
            .unwrap();
        let out = typed
            .chat_turn_start(ChatTurnStartParams {
                session_id: session_id.clone(),
                request_key: "review-cli-key".to_owned(),
                prompt: "synthetic replay prompt".to_owned(),
                profile_id: orig_profile.id.clone(),
                expected_base_url: orig_profile.base_url.clone(),
                expected_profile_revision: orig_profile.revision.clone(),
                expected_store_identity: store_id.clone(),
                max_output_tokens: None,
                max_context_bytes: None,
                max_context_turns: None,
                max_estimated_tokens: None,
                expected_context_hash: None,
                expected_history_watermark: None,
                history_consent: None,
            })
            .await
            .unwrap();
        assert!(!out.created && out.run.run_id == run_id);
        typed.close().await;
    }

    // Later turn on same profile.
    let mut later_args = replay_args.clone();
    later_args[6] = "later prompt".to_owned();
    later_args[8] = "later-key".to_owned();
    let (ls, _, lerr) = run_one_shot_cli(later_args, &endpoint, &data_dir).await;
    assert!(ls.success(), "later turn failed: {lerr}");
    assert_eq!(fixture_a.count(), 2);

    // Cross-destination completed turn on profile B adds cross-destination history.
    let (bs, _, berr) = run_one_shot_cli(
        vec![
            "chat".into(),
            "--session-id".into(),
            session_id.clone(),
            "--profile-id".into(),
            "review-profile-b".into(),
            "--prompt".into(),
            "cross destination prompt".into(),
            "--request-key".into(),
            "cross-dest-key".into(),
            "--yes-history".into(),
            "--no-restore".into(),
            "--json".into(),
        ],
        &endpoint,
        &data_dir,
    )
    .await;
    assert!(bs.success(), "cross-dest turn failed: {berr}");
    assert_eq!(fixture_b.count(), 1);

    // Edit profile A model/revision -> identical retry without --yes-history still replays original.
    {
        let mut c = DaemonClient::connect_existing(&options(&endpoint, &data_dir))
            .await
            .unwrap();
        c.profile_update(auqaflow_protocol::ProfileUpdateParams {
            id: orig_profile.id.clone(),
            protocol: None,
            base_url: None,
            model: Some("edited-model".to_owned()),
            timeout_ms: None,
            capabilities: None,
            expected_store_identity: store_id.clone(),
        })
        .await
        .unwrap();
        c.close().await;
    }
    let (es, eout, eerr) = run_one_shot_cli(replay_args.clone(), &endpoint, &data_dir).await;
    assert!(es.success(), "retry after edit failed: {eerr}\n{eout}");
    let elines: Vec<Value> = eout
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    assert_eq!(started_line(&elines)["run_id"], json!(run_id));
    assert_eq!(started_line(&elines)["created"], json!(false));
    let ectx_line = elines
        .iter()
        .find(|l| l.get("kind") == Some(&json!("context")))
        .unwrap();
    assert_eq!(ectx_line["replayed"], json!(true));
    assert_eq!(
        ectx_line["context"], context1,
        "renders original admitted context"
    );
    assert_eq!(ectx_line["model"], json!("orig-model"));
    assert_eq!(fixture_a.count(), 2);

    // Daemon restart -> identical retry.
    daemon.0.kill().await.unwrap();
    let mut daemon2 = spawn_daemon(&endpoint, &data_dir).await;
    let (rs, rout, rerr) = run_one_shot_cli(replay_args.clone(), &endpoint, &data_dir).await;
    assert!(rs.success(), "retry after restart failed: {rerr}");
    assert!(rout.contains(&run_id) && rout.contains("\"created\":false"));
    assert_eq!(fixture_a.count(), 2);

    // Delete both profiles -> profile list empty -> identical CLI command still replays.
    delete_profile(&endpoint, &data_dir, "review-profile-b").await;
    delete_profile(&endpoint, &data_dir, "review-profile").await;
    {
        let mut c = DaemonClient::connect_existing(&options(&endpoint, &data_dir))
            .await
            .unwrap();
        let list = c
            .profile_list(ProfileListParams {
                limit: Some(10),
                id: None,
                expected_store_identity: store_id.clone(),
            })
            .await
            .unwrap();
        assert!(
            list.profiles.is_empty(),
            "profile list empty after deletion"
        );
        c.close().await;
    }
    let (ds, dout, derr) = run_one_shot_cli(replay_args.clone(), &endpoint, &data_dir).await;
    assert!(
        ds.success(),
        "exact retry after deletion failed: {derr}\n{dout}"
    );
    let dlines: Vec<Value> = dout
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    assert_eq!(started_line(&dlines)["run_id"], json!(run_id));
    assert_eq!(started_line(&dlines)["created"], json!(false));
    assert_eq!(
        dlines
            .iter()
            .find(|l| l.get("kind") == Some(&json!("context")))
            .unwrap()["context"],
        context1
    );
    assert_eq!(fixture_a.count(), 2);
    assert_eq!(fixture_b.count(), 1);

    // Explicit selection preconditions path also works.
    let mut explicit_args = replay_args.clone();
    explicit_args.extend([
        "--expected-base-url".to_owned(),
        orig_profile.base_url.clone(),
        "--expected-revision".to_owned(),
        orig_profile.revision.clone(),
    ]);
    let (xs, _, xerr) = run_one_shot_cli(explicit_args, &endpoint, &data_dir).await;
    assert!(xs.success(), "explicit precondition replay failed: {xerr}");

    // Conflicting intent on same key fails with exit code 3 and zero new HTTP requests.
    let mut changed_prompt = replay_args.clone();
    changed_prompt[6] = "changed intent prompt".to_owned();
    let (cp_status, _, _) = run_one_shot_cli(changed_prompt, &endpoint, &data_dir).await;
    assert_eq!(cp_status.code(), Some(3), "changed prompt must exit 3");
    for flags in [
        vec!["--max-context-bytes".to_owned(), "2048".to_owned()],
        vec!["--max-output-tokens".to_owned(), "64".to_owned()],
    ] {
        let mut cmd_args = replay_args.clone();
        cmd_args.extend(flags);
        let (cs, _, _) = run_one_shot_cli(cmd_args, &endpoint, &data_dir).await;
        assert_eq!(cs.code(), Some(3), "conflicting intent must exit 3");
    }
    let mut other_profile = replay_args.clone();
    other_profile[4] = "some-other-profile".to_owned();
    let (ops, _, _) = run_one_shot_cli(other_profile, &endpoint, &data_dir).await;
    assert_eq!(ops.code(), Some(3));

    // Fresh request key with deleted profile fails in backend without HTTP dispatch.
    let mut fresh_missing = replay_args;
    fresh_missing[8] = "fresh-after-delete-key".to_owned();
    let (fs, _, _) = run_one_shot_cli(fresh_missing, &endpoint, &data_dir).await;
    assert_eq!(
        fs.code(),
        Some(3),
        "fresh missing profile must fail via RPC"
    );
    assert_eq!(fixture_a.count(), 2);

    scan_store_canary(&data_dir);
    daemon2.0.kill().await.unwrap();
}
