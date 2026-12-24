#![cfg(windows)]

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use auqaflow_client::{ClientError, ClientOptions, DaemonClient};
use auqaflow_daemon::EXIT_STORE_LOCKED;
use auqaflow_platform::{process_identity, terminate_process_by_id};
use auqaflow_protocol::{
    CONFLICT, INVALID_CURSOR, INVALID_PARAMS, NOT_FOUND, RunCancelParams, RunGetParams, RunInfo,
    RunStartParams, RunStartResult, RunStateWire, RunSubscribeParams, SessionCreateParams,
    SessionGetParams, SessionListParams, WorkspaceOpenParams,
};
use serde_json::Value;
use tokio::process::{Child, Command};
use tokio::time::timeout;

static NEXT_TEST: AtomicU64 = AtomicU64::new(1);

fn unique_id(label: &str) -> String {
    let n = NEXT_TEST.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{label}-{}-{nanos}-{n}", std::process::id())
}

fn cli_exe() -> &'static str {
    env!("CARGO_BIN_EXE_auqaflow")
}

fn daemon_exe() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_auqaflow"))
        .parent()
        .expect("cli has parent dir")
        .join("auqaflowd.exe")
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!("aq003-{label}-{}", unique_id("t")));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        for _ in 0..20 {
            if std::fs::remove_dir_all(&self.0).is_ok() || !self.0.exists() {
                return;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }
}

struct ChildGuard(Option<Child>);

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self(Some(child))
    }

    async fn wait(&mut self, bound: Duration) -> std::process::ExitStatus {
        let child = self.0.as_mut().expect("child present");
        timeout(bound, child.wait())
            .await
            .expect("child exited within bound")
            .expect("wait succeeded")
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(child) = self.0.as_mut() {
            let _ = child.start_kill();
        }
    }
}

fn spawn_daemon_proc(endpoint: &str, data_dir: &Path, idle_grace_ms: u64) -> ChildGuard {
    let mut cmd = Command::new(daemon_exe());
    cmd.args([
        "--endpoint",
        endpoint,
        "--idle-grace-ms",
        &idle_grace_ms.to_string(),
        "--data-dir",
        data_dir.to_str().unwrap(),
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .kill_on_drop(true);
    ChildGuard::new(cmd.spawn().unwrap())
}

fn options(endpoint: &str, data_dir: &Path) -> ClientOptions {
    ClientOptions {
        endpoint: endpoint.to_owned(),
        daemon_path: daemon_exe(),
        startup_timeout: Duration::from_secs(8),
        request_timeout: Duration::from_secs(4),
        idle_grace: Duration::from_millis(500),
        data_dir: Some(data_dir.to_path_buf()),
        ..ClientOptions::default()
    }
}

async fn connect_existing_wait(endpoint: &str, data_dir: &Path) -> DaemonClient {
    let opts = options(endpoint, data_dir);
    timeout(Duration::from_secs(8), async {
        loop {
            if let Ok(client) = DaemonClient::connect_existing(&opts).await {
                return client;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("daemon ready for existing connections")
}

async fn collect_all_events(
    client: &mut DaemonClient,
    run_id: &str,
) -> Vec<auqaflow_protocol::EventInfo> {
    let mut cursor = 0u64;
    let mut out = Vec::new();
    for _ in 0..50 {
        let page = client
            .run_subscribe(RunSubscribeParams {
                run_id: run_id.to_owned(),
                after_seq: cursor,
                limit: Some(4),
                max_wait_ms: Some(200),
            })
            .await
            .unwrap();
        for event in page.events {
            assert!(event.seq > cursor);
            cursor = event.seq;
            out.push(event);
        }
        if !page.has_more {
            break;
        }
    }
    out
}

async fn create_ws_session(client: &mut DaemonClient, ws_root: &Path) -> (String, String) {
    let ws = client
        .workspace_open(WorkspaceOpenParams {
            path: ws_root.to_string_lossy().into_owned(),
        })
        .await
        .unwrap();
    let session = client
        .session_create(SessionCreateParams {
            workspace_id: ws.workspace_id.clone(),
            title: Some("e2e session".to_owned()),
        })
        .await
        .unwrap();
    (ws.workspace_id, session.session_id)
}

async fn wait_run_terminal(client: &mut DaemonClient, run_id: &str) -> RunInfo {
    timeout(Duration::from_secs(8), async {
        loop {
            let result = client
                .run_get(RunGetParams {
                    run_id: run_id.to_owned(),
                    messages_offset: None,
                })
                .await
                .unwrap();
            if result.run.state != RunStateWire::Queued && result.run.state != RunStateWire::Running
            {
                return result.run;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("run reached terminal state")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_clients_share_run_and_disconnect_keeps_work_alive_and_blocks_idle_exit() {
    let endpoint = format!("ep-{}", unique_id("two-client"));
    let data_tmp = TempDir::new("two-client-data");
    let ws_tmp = TempDir::new("ws");
    let ws_root = ws_tmp.path().join("workspace 中文 with spaces");
    std::fs::create_dir_all(&ws_root).unwrap();

    // Short idle grace (300 ms); run takes ~800 ms so active-run tracking is what keeps it alive.
    let mut daemon_guard = spawn_daemon_proc(&endpoint, data_tmp.path(), 300);

    let mut client_a = connect_existing_wait(&endpoint, data_tmp.path()).await;
    let (_ws_id, session_id) = create_ws_session(&mut client_a, &ws_root).await;

    // Metadata check: workspace info must not expose full machine path.
    let ws_info = client_a
        .workspace_open(WorkspaceOpenParams {
            path: ws_root.to_string_lossy().into_owned(),
        })
        .await
        .unwrap();
    assert_eq!(ws_info.display_name, "workspace 中文 with spaces");
    let serialized_ws = serde_json::to_string(&ws_info).unwrap();
    assert!(!serialized_ws.contains(data_tmp.path().to_string_lossy().as_ref()));
    assert!(!serialized_ws.contains("root_path"));

    let started = client_a
        .run_start(RunStartParams {
            session_id: session_id.clone(),
            request_key: "shared-run-1".to_owned(),
            prompt: "shared offline prompt".to_owned(),
            steps: Some(16),
            step_delay_ms: Some(50),
        })
        .await
        .unwrap();
    assert!(started.created);
    let run_id = started.run.run_id.clone();

    // Client A disconnects while run is running; daemon must neither cancel run nor idle-exit.
    client_a.close().await;

    // Dedicated client B on a separate connection reads and resumes events.
    let mut client_b = connect_existing_wait(&endpoint, data_tmp.path()).await;
    let daemon_pid = daemon_guard.0.as_ref().unwrap().id().unwrap();
    assert_eq!(client_b.initialize.process_id, daemon_pid);
    let terminal = wait_run_terminal(&mut client_b, &run_id).await;
    assert_eq!(terminal.state, RunStateWire::Succeeded);
    assert_eq!(
        terminal.result_text.as_deref(),
        Some("mock: shared offline prompt")
    );
    assert_eq!(terminal.last_event_seq, 19); // 1 queued + 1 running + 16 progress + 1 succeeded

    let events = collect_all_events(&mut client_b, &run_id).await;
    let seqs: Vec<u64> = events.iter().map(|e| e.seq).collect();
    assert_eq!(seqs, (1..=terminal.last_event_seq).collect::<Vec<_>>());
    assert_eq!(events.last().unwrap().event_type, "run.succeeded");
    assert_eq!(
        events.last().unwrap().message_content.as_deref(),
        Some("mock: shared offline prompt")
    );

    let session_get = client_b
        .session_get(SessionGetParams {
            session_id: session_id.clone(),
            runs_offset: None,
            messages_offset: None,
        })
        .await
        .unwrap();
    assert_eq!(session_get.session.session_id, session_id);
    assert_eq!(session_get.runs.len(), 1);
    assert!(session_get.messages.iter().any(|m| m.role == "assistant"));

    let list = client_b
        .session_list(SessionListParams {
            workspace_id: None,
            limit: Some(10),
        })
        .await
        .unwrap();
    assert_eq!(list.sessions.len(), 1);
    client_b.close().await;

    // After all clients close and no active runs remain, daemon exits after its idle grace.
    let status = daemon_guard.wait(Duration::from_secs(5)).await;
    assert!(status.success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_real_cli_processes_idempotent_conflict_and_validation() {
    let endpoint = format!("ep-{}", unique_id("cli-procs"));
    let data_tmp = TempDir::new("cli-data");
    let ws_tmp = TempDir::new("cli-ws");

    let mut daemon_guard = spawn_daemon_proc(&endpoint, data_tmp.path(), 3000);
    let mut admin = connect_existing_wait(&endpoint, data_tmp.path()).await;
    let (ws_id, session_id) = create_ws_session(&mut admin, ws_tmp.path()).await;
    admin.close().await;

    let mut jobs = Vec::new();
    for _ in 0..4 {
        let mut cmd = Command::new(cli_exe());
        cmd.args([
            "run",
            "start",
            "--session-id",
            &session_id,
            "--request-key",
            "cli-shared-key",
            "--prompt",
            "cli offline prompt",
            "--steps",
            "2",
            "--step-delay-ms",
            "5",
            "--endpoint",
            &endpoint,
            "--daemon-path",
            daemon_exe().to_str().unwrap(),
            "--data-dir",
            data_tmp.path().to_str().unwrap(),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
        let child = cmd.spawn().unwrap();
        jobs.push(tokio::spawn(async move {
            ChildGuard::new(child).output(Duration::from_secs(10)).await
        }));
    }

    let mut created_count = 0;
    let mut run_ids = BTreeSet::new();
    for job in jobs {
        let out = job.await.unwrap();
        assert!(
            out.status.success(),
            "cli failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let parsed: RunStartResult = serde_json::from_slice(&out.stdout).unwrap();
        if parsed.created {
            created_count += 1;
        }
        run_ids.insert(parsed.run.run_id);
    }
    assert_eq!(created_count, 1);
    assert_eq!(run_ids.len(), 1);
    let run_id = run_ids.into_iter().next().unwrap();

    // Same request key with different prompt through CLI exits with RPC conflict code 3.
    let mut conflict_cmd = Command::new(cli_exe());
    conflict_cmd.args([
        "run",
        "start",
        "--session-id",
        &session_id,
        "--request-key",
        "cli-shared-key",
        "--prompt",
        "different prompt",
        "--endpoint",
        &endpoint,
        "--daemon-path",
        daemon_exe().to_str().unwrap(),
        "--data-dir",
        data_tmp.path().to_str().unwrap(),
    ]);
    let conflict_out = timeout(
        Duration::from_secs(5),
        conflict_cmd
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(conflict_out.status.code(), Some(3));

    // Invalid id format and missing entity produce structured RPC errors (exit 3).
    let mut invalid_cmd = Command::new(cli_exe());
    invalid_cmd.args([
        "session",
        "get",
        "--session-id",
        "invalid id with spaces!",
        "--endpoint",
        &endpoint,
        "--daemon-path",
        daemon_exe().to_str().unwrap(),
        "--data-dir",
        data_tmp.path().to_str().unwrap(),
    ]);
    let invalid_out = invalid_cmd.stdout(Stdio::null()).output().await.unwrap();
    assert_eq!(invalid_out.status.code(), Some(3));

    let mut missing_cmd = Command::new(cli_exe());
    missing_cmd.args([
        "session",
        "get",
        "--session-id",
        "ses_valid_but_missing",
        "--endpoint",
        &endpoint,
        "--daemon-path",
        daemon_exe().to_str().unwrap(),
        "--data-dir",
        data_tmp.path().to_str().unwrap(),
    ]);
    let missing_out = missing_cmd.stdout(Stdio::null()).output().await.unwrap();
    assert_eq!(missing_out.status.code(), Some(3));

    let mut sub_cmd = Command::new(cli_exe());
    sub_cmd.args([
        "run",
        "subscribe",
        "--run-id",
        &run_id,
        "--after-seq",
        "99999",
        "--endpoint",
        &endpoint,
        "--daemon-path",
        daemon_exe().to_str().unwrap(),
        "--data-dir",
        data_tmp.path().to_str().unwrap(),
    ]);
    let sub_out = sub_cmd.stdout(Stdio::null()).output().await.unwrap();
    assert_eq!(sub_out.status.code(), Some(3));

    // Workspace list command works via CLI.
    let mut list_cmd = Command::new(cli_exe());
    list_cmd.args([
        "session",
        "list",
        "--workspace-id",
        &ws_id,
        "--endpoint",
        &endpoint,
        "--daemon-path",
        daemon_exe().to_str().unwrap(),
        "--data-dir",
        data_tmp.path().to_str().unwrap(),
    ]);
    let list_out = list_cmd.output().await.unwrap();
    assert!(list_out.status.success());
    let list_json: Value = serde_json::from_slice(&list_out.stdout).unwrap();
    assert_eq!(list_json["sessions"].as_array().unwrap().len(), 1);

    // Client-side structured error codes check for cursor and not-found codes.
    let mut check_client = connect_existing_wait(&endpoint, data_tmp.path()).await;
    let cursor_err = check_client
        .run_subscribe(RunSubscribeParams {
            run_id: run_id.clone(),
            after_seq: 12345,
            limit: Some(10),
            max_wait_ms: Some(0),
        })
        .await
        .unwrap_err();
    assert!(matches!(cursor_err, ClientError::Rpc(ref e) if e.code == INVALID_CURSOR));
    let not_found = check_client
        .run_get(RunGetParams {
            run_id: "run_nonexistent_123".to_owned(),
            messages_offset: None,
        })
        .await
        .unwrap_err();
    assert!(matches!(not_found, ClientError::Rpc(ref e) if e.code == NOT_FOUND));
    let bad_param = check_client
        .run_subscribe(RunSubscribeParams {
            run_id,
            after_seq: 0,
            limit: Some(0),
            max_wait_ms: Some(0),
        })
        .await
        .unwrap_err();
    assert!(matches!(bad_param, ClientError::Rpc(ref e) if e.code == INVALID_PARAMS));
    check_client.close().await;

    let _ = ws_id;
    daemon_guard.wait(Duration::from_secs(6)).await;
}

impl ChildGuard {
    async fn output(self, bound: Duration) -> std::process::Output {
        let mut guard = self;
        let child = guard.0.take().unwrap();
        timeout(bound, child.wait_with_output())
            .await
            .expect("child output within bound")
            .unwrap()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reconnect_restart_cursor_resume_and_idempotent_start_across_restart() {
    let endpoint = format!("ep-{}", unique_id("restart"));
    let data_tmp = TempDir::new("restart-data");
    let ws_tmp = TempDir::new("restart-ws");

    let mut daemon1 = spawn_daemon_proc(&endpoint, data_tmp.path(), 5000);
    let mut control = connect_existing_wait(&endpoint, data_tmp.path()).await;
    let (_ws_id, session_id) = create_ws_session(&mut control, ws_tmp.path()).await;

    let started = control
        .run_start(RunStartParams {
            session_id: session_id.clone(),
            request_key: "restart-key-1".to_owned(),
            prompt: "durable across restart".to_owned(),
            steps: Some(6),
            step_delay_ms: Some(20),
        })
        .await
        .unwrap();
    let run_id = started.run.run_id.clone();
    let done = wait_run_terminal(&mut control, &run_id).await;
    assert_eq!(done.state, RunStateWire::Succeeded);

    // Dedicated subscription connection resumes from an intermediate cursor.
    let mut subscriber1 = connect_existing_wait(&endpoint, data_tmp.path()).await;
    let first_page = subscriber1
        .run_subscribe(RunSubscribeParams {
            run_id: run_id.clone(),
            after_seq: 3,
            limit: Some(3),
            max_wait_ms: Some(100),
        })
        .await
        .unwrap();
    assert_eq!(first_page.events.first().map(|e| e.seq), Some(4));
    let intermediate_cursor = first_page.next_cursor;
    subscriber1.close().await;

    // Reconnect a fresh subscription client mid-cursor and finish collecting.
    let mut subscriber2 = connect_existing_wait(&endpoint, data_tmp.path()).await;
    let next_page = subscriber2
        .run_subscribe(RunSubscribeParams {
            run_id: run_id.clone(),
            after_seq: intermediate_cursor,
            limit: Some(20),
            max_wait_ms: Some(100),
        })
        .await
        .unwrap();
    assert!(next_page.events.first().map(|e| e.seq) > Some(intermediate_cursor));

    control.close().await;
    drop(subscriber2);
    daemon1.wait(Duration::from_secs(8)).await;

    // Restart daemon on the same endpoint and data directory.
    let mut daemon2 = spawn_daemon_proc(&endpoint, data_tmp.path(), 5000);
    let mut after_restart = connect_existing_wait(&endpoint, data_tmp.path()).await;
    let fetched = after_restart
        .run_get(RunGetParams {
            run_id: run_id.clone(),
            messages_offset: None,
        })
        .await
        .unwrap();
    assert_eq!(fetched.run.state, RunStateWire::Succeeded);
    assert_eq!(fetched.run.prompt, "durable across restart");

    // Duplicate start after daemon restart still returns the existing run and does not re-execute.
    let duplicate = after_restart
        .run_start(RunStartParams {
            session_id: session_id.clone(),
            request_key: "restart-key-1".to_owned(),
            prompt: "durable across restart".to_owned(),
            steps: Some(6),
            step_delay_ms: Some(20),
        })
        .await
        .unwrap();
    assert!(!duplicate.created);
    assert_eq!(duplicate.run.run_id, run_id);

    let dup_conflict = after_restart
        .run_start(RunStartParams {
            session_id: session_id.clone(),
            request_key: "restart-key-1".to_owned(),
            prompt: "changed after restart".to_owned(),
            steps: Some(6),
            step_delay_ms: Some(20),
        })
        .await
        .unwrap_err();
    assert!(matches!(dup_conflict, ClientError::Rpc(ref e) if e.code == CONFLICT));

    // Resume subscription across restart from intermediate cursor; all events present once after dedup.
    let mut resume_client = connect_existing_wait(&endpoint, data_tmp.path()).await;
    let mut cursor = 0u64;
    let mut all_seqs = BTreeSet::new();
    loop {
        let page = resume_client
            .run_subscribe(RunSubscribeParams {
                run_id: run_id.clone(),
                after_seq: cursor,
                limit: Some(3),
                max_wait_ms: Some(100),
            })
            .await
            .unwrap();
        for ev in &page.events {
            all_seqs.insert(ev.seq);
        }
        cursor = page.next_cursor;
        if !page.has_more {
            break;
        }
    }
    assert_eq!(all_seqs, (1..=done.last_event_seq).collect::<BTreeSet<_>>());

    // Resume from saved intermediate cursor after restart sees the exact remaining suffix.
    let suffix = resume_client
        .run_subscribe(RunSubscribeParams {
            run_id: run_id.clone(),
            after_seq: intermediate_cursor,
            limit: Some(50),
            max_wait_ms: Some(0),
        })
        .await
        .unwrap();
    assert_eq!(suffix.next_cursor, done.last_event_seq);
    assert!(suffix.events.iter().all(|e| e.seq > intermediate_cursor));

    after_restart.close().await;
    resume_client.close().await;
    daemon2.wait(Duration::from_secs(8)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn abrupt_crash_recovers_incomplete_runs_once_and_store_lock_protects_live_daemon() {
    let endpoint_a = format!("ep-{}", unique_id("crash-a"));
    let endpoint_b = format!("ep-{}", unique_id("crash-b"));
    let data_tmp = TempDir::new("crash-data");
    let ws_tmp = TempDir::new("crash-ws");

    let mut daemon_a = spawn_daemon_proc(&endpoint_a, data_tmp.path(), 60000);
    let mut client_a = connect_existing_wait(&endpoint_a, data_tmp.path()).await;
    let (_ws_id, session_id) = create_ws_session(&mut client_a, ws_tmp.path()).await;

    let started = client_a
        .run_start(RunStartParams {
            session_id: session_id.clone(),
            request_key: "crash-incomplete-run".to_owned(),
            prompt: "will be interrupted".to_owned(),
            steps: Some(40),
            step_delay_ms: Some(60),
        })
        .await
        .unwrap();
    let run_id = started.run.run_id.clone();

    // Wait until run is running and has produced progress events.
    let mut before_crash_tail = 0u64;
    timeout(Duration::from_secs(3), async {
        loop {
            let info = client_a
                .run_get(RunGetParams {
                    run_id: run_id.clone(),
                    messages_offset: None,
                })
                .await
                .unwrap();
            if info.run.state == RunStateWire::Running && info.run.last_event_seq >= 4 {
                before_crash_tail = info.run.last_event_seq;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("run progressed before crash");

    // While daemon A is alive on this store, daemon B on a DIFFERENT endpoint pointing at the same store must refuse to supervise it.
    let mut guard_b = spawn_daemon_proc(&endpoint_b, data_tmp.path(), 60000);
    let status_b = guard_b.wait(Duration::from_secs(4)).await;
    assert_eq!(status_b.code(), Some(EXIT_STORE_LOCKED));

    // Daemon A is still healthy and its run was NOT misclassified as interrupted.
    let still_running = client_a
        .run_get(RunGetParams {
            run_id: run_id.clone(),
            messages_offset: None,
        })
        .await
        .unwrap();
    assert_ne!(still_running.run.state, RunStateWire::Interrupted);

    // Abruptly kill daemon A (simulates crash without graceful shutdown).
    let pid_a = daemon_a.0.as_ref().unwrap().id().unwrap();
    terminate_process_by_id(pid_a).unwrap();
    daemon_a.wait(Duration::from_secs(4)).await;
    client_a.close().await;

    // Restart daemon on endpoint A with same store -> recovery emits interrupted event once.
    let mut daemon_a2 = spawn_daemon_proc(&endpoint_a, data_tmp.path(), 800);
    let mut client_after = connect_existing_wait(&endpoint_a, data_tmp.path()).await;
    let recovered = client_after
        .run_get(RunGetParams {
            run_id: run_id.clone(),
            messages_offset: None,
        })
        .await
        .unwrap();
    assert_eq!(recovered.run.state, RunStateWire::Interrupted);
    assert_eq!(
        recovered.run.stop_reason.as_deref(),
        Some("interrupted_by_daemon_restart")
    );

    let events = collect_all_events(&mut client_after, &run_id).await;
    let seqs: Vec<u64> = events.iter().map(|e| e.seq).collect();
    assert_eq!(seqs, (1..=recovered.run.last_event_seq).collect::<Vec<_>>());
    assert!(
        events[..events.len() - 1]
            .iter()
            .all(|e| matches!(e.state, RunStateWire::Queued | RunStateWire::Running))
    );
    assert_eq!(events.last().unwrap().event_type, "run.interrupted");
    assert_eq!(events.last().unwrap().state, RunStateWire::Interrupted);
    assert!(recovered.run.last_event_seq > before_crash_tail);

    // Never re-executed after recovery: subsequent polls return empty and state unchanged.
    let later_page = client_after
        .run_subscribe(RunSubscribeParams {
            run_id: run_id.clone(),
            after_seq: recovered.run.last_event_seq,
            limit: Some(10),
            max_wait_ms: Some(100),
        })
        .await
        .unwrap();
    assert!(later_page.events.is_empty());
    let unchanged = client_after
        .run_get(RunGetParams {
            run_id: run_id.clone(),
            messages_offset: None,
        })
        .await
        .unwrap();
    assert_eq!(unchanged.run.last_event_seq, recovered.run.last_event_seq);

    client_after.close().await;
    daemon_a2.wait(Duration::from_secs(6)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn run_cancel_rpc_over_pipe_is_terminal_and_wakes_subscriber() {
    let endpoint = format!("ep-{}", unique_id("cancel-rpc"));
    let data_tmp = TempDir::new("cancel-data");
    let ws_tmp = TempDir::new("cancel-ws");
    let daemon_guard = spawn_daemon_proc(&endpoint, data_tmp.path(), 60000);

    let mut control = connect_existing_wait(&endpoint, data_tmp.path()).await;
    let (_ws_id, session_id) = create_ws_session(&mut control, ws_tmp.path()).await;
    let started = control
        .run_start(RunStartParams {
            session_id,
            request_key: "cancel-me".to_owned(),
            prompt: "cancel this run".to_owned(),
            steps: Some(30),
            step_delay_ms: Some(50),
        })
        .await
        .unwrap();
    let run_id = started.run.run_id.clone();

    let mut sub_client = connect_existing_wait(&endpoint, data_tmp.path()).await;
    let sub_run_id = run_id.clone();
    let poll = tokio::spawn(async move {
        let mut cursor = 1u64;
        for _ in 0..20 {
            let page = sub_client
                .run_subscribe(RunSubscribeParams {
                    run_id: sub_run_id.clone(),
                    after_seq: cursor,
                    limit: Some(50),
                    max_wait_ms: Some(1000),
                })
                .await
                .unwrap();
            if page.events.iter().any(|e| e.event_type == "run.cancelled") {
                return true;
            }
            if let Some(last) = page.events.last() {
                cursor = last.seq;
            }
            if !page.has_more && page.events.is_empty() {
                return false;
            }
        }
        false
    });
    tokio::time::sleep(Duration::from_millis(120)).await;
    let cancelled = control
        .run_cancel(RunCancelParams {
            run_id: run_id.clone(),
        })
        .await
        .unwrap();
    assert_eq!(cancelled.run.state, RunStateWire::Cancelled);

    let found_cancel = poll.await.unwrap();
    assert!(found_cancel, "subscriber observed run.cancelled event");

    tokio::time::sleep(Duration::from_millis(200)).await;
    let final_run = control
        .run_get(RunGetParams {
            run_id: run_id.clone(),
            messages_offset: None,
        })
        .await
        .unwrap()
        .run;
    assert_eq!(final_run.state, RunStateWire::Cancelled);

    let pid = daemon_guard.0.as_ref().unwrap().id().unwrap();
    terminate_process_by_id(pid).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dedicated_subscription_long_poll_wakes_on_commit_and_bounds_page_sizes() {
    let endpoint = format!("ep-{}", unique_id("longpoll"));
    let data_tmp = TempDir::new("longpoll-data");
    let ws_tmp = TempDir::new("longpoll-ws");
    let daemon_guard = spawn_daemon_proc(&endpoint, data_tmp.path(), 60000);
    let pid = daemon_guard.0.as_ref().unwrap().id().unwrap();

    let mut control = connect_existing_wait(&endpoint, data_tmp.path()).await;
    let (_ws_id, session_id) = create_ws_session(&mut control, ws_tmp.path()).await;
    let started = control
        .run_start(RunStartParams {
            session_id: session_id.clone(),
            request_key: "poll-race".to_owned(),
            prompt: "race prompt".to_owned(),
            steps: Some(10),
            step_delay_ms: Some(2000),
        })
        .await
        .unwrap();
    let run_id = started.run.run_id.clone();

    tokio::time::sleep(Duration::from_millis(150)).await;
    let snapshot = control
        .run_get(RunGetParams {
            run_id: run_id.clone(),
            messages_offset: None,
        })
        .await
        .unwrap()
        .run;
    let cursor_at_start = snapshot.last_event_seq;

    let mut sub_client = connect_existing_wait(&endpoint, data_tmp.path()).await;
    let sub_run_id = run_id.clone();
    let poll_task = tokio::spawn(async move {
        let t0 = tokio::time::Instant::now();
        let page = sub_client
            .run_subscribe(RunSubscribeParams {
                run_id: sub_run_id,
                after_seq: cursor_at_start,
                limit: Some(10),
                max_wait_ms: Some(3000),
            })
            .await
            .unwrap();
        (page, t0.elapsed())
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    let cancelled = control
        .run_cancel(RunCancelParams {
            run_id: run_id.clone(),
        })
        .await
        .unwrap();
    assert_eq!(cancelled.run.state, RunStateWire::Cancelled);

    let (woken_page, wake_elapsed) = timeout(Duration::from_millis(1200), poll_task)
        .await
        .expect("long poll woke well before max_wait_ms")
        .unwrap();
    assert!(
        wake_elapsed < Duration::from_millis(900),
        "wake took {wake_elapsed:?}"
    );
    assert!(woken_page.events.iter().all(|e| e.seq > cursor_at_start));
    assert!(
        woken_page
            .events
            .iter()
            .any(|e| e.event_type == "run.cancelled")
    );
    assert!(woken_page.next_cursor <= cancelled.run.last_event_seq);

    // Empty tail poll returns bounded empty page on max_wait without hanging.
    let mut tail_client = connect_existing_wait(&endpoint, data_tmp.path()).await;
    let t1 = tokio::time::Instant::now();
    let empty_page = tail_client
        .run_subscribe(RunSubscribeParams {
            run_id: run_id.clone(),
            after_seq: cancelled.run.last_event_seq,
            limit: Some(10),
            max_wait_ms: Some(120),
        })
        .await
        .unwrap();
    assert!(empty_page.events.is_empty());
    assert_eq!(empty_page.next_cursor, cancelled.run.last_event_seq);
    assert!(t1.elapsed() < Duration::from_millis(900));

    // Oversized prompt and out-of-range page limit are rejected with structured INVALID_PARAMS.
    let too_long = control
        .run_start(RunStartParams {
            session_id: session_id.clone(),
            request_key: "oversized-prompt".to_owned(),
            prompt: "x".repeat(20_000),
            steps: Some(1),
            step_delay_ms: Some(0),
        })
        .await
        .unwrap_err();
    assert!(matches!(too_long, ClientError::Rpc(ref e) if e.code == INVALID_PARAMS));
    let bad_limit = control
        .run_subscribe(RunSubscribeParams {
            run_id,
            after_seq: 0,
            limit: Some(500),
            max_wait_ms: Some(0),
        })
        .await
        .unwrap_err();
    assert!(matches!(bad_limit, ClientError::Rpc(ref e) if e.code == INVALID_PARAMS));

    terminate_process_by_id(pid).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn data_dir_b_requests_never_touch_daemon_a_store_via_cli() {
    let endpoint = format!("ep-{}", unique_id("dirmismatch"));
    let dir_a = TempDir::new("dir-a");
    let dir_b = TempDir::new("dir-b");
    std::fs::remove_dir_all(dir_b.path()).unwrap();
    let ws_tmp = TempDir::new("dir-ws");

    let mut daemon_a = spawn_daemon_proc(&endpoint, dir_a.path(), 60000);
    let pid_a = daemon_a.0.as_ref().unwrap().id().unwrap();

    let mut client_a = connect_existing_wait(&endpoint, dir_a.path()).await;
    let (_ws_a, session_a) = create_ws_session(&mut client_a, ws_tmp.path()).await;
    client_a.close().await;

    let mut health_b = Command::new(cli_exe());
    health_b
        .args([
            "health",
            "--no-start",
            "--endpoint",
            &endpoint,
            "--daemon-path",
            daemon_exe().to_str().unwrap(),
            "--data-dir",
            dir_b.path().to_str().unwrap(),
            "--startup-timeout-ms",
            "400",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let out_health_b = timeout(Duration::from_secs(5), health_b.output())
        .await
        .unwrap()
        .unwrap();
    assert!(!out_health_b.status.success());

    let mut list_b = Command::new(cli_exe());
    list_b
        .args([
            "session",
            "list",
            "--endpoint",
            &endpoint,
            "--daemon-path",
            daemon_exe().to_str().unwrap(),
            "--data-dir",
            dir_b.path().to_str().unwrap(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let list_b_out = timeout(Duration::from_secs(15), list_b.output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        list_b_out.status.success(),
        "list for B failed: {}",
        String::from_utf8_lossy(&list_b_out.stderr)
    );
    let parsed_b: Value = serde_json::from_slice(&list_b_out.stdout).unwrap();
    assert_eq!(
        parsed_b["sessions"].as_array().map(Vec::len),
        Some(0),
        "B must not see A's sessions"
    );
    assert!(
        dir_b.path().exists(),
        "directory B created for its own daemon"
    );

    assert!(process_identity(pid_a).is_ok());
    let mut start_b = Command::new(cli_exe());
    start_b.args([
        "run",
        "start",
        "--session-id",
        &session_a,
        "--request-key",
        "k-from-b",
        "--prompt",
        "should not run on A",
        "--endpoint",
        &endpoint,
        "--daemon-path",
        daemon_exe().to_str().unwrap(),
        "--data-dir",
        dir_b.path().to_str().unwrap(),
    ]);
    let start_b_out = start_b
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .await
        .unwrap();
    assert_eq!(start_b_out.status.code(), Some(3));

    let mut client_a2 = connect_existing_wait(&endpoint, dir_a.path()).await;
    let listed_a = client_a2
        .session_list(SessionListParams {
            workspace_id: None,
            limit: Some(10),
        })
        .await
        .unwrap();
    assert_eq!(listed_a.sessions.len(), 1);
    assert_eq!(listed_a.sessions[0].session_id, session_a);
    let a_runs = client_a2
        .session_get(SessionGetParams {
            session_id: session_a,
            runs_offset: None,
            messages_offset: None,
        })
        .await
        .unwrap();
    assert!(a_runs.runs.is_empty());
    client_a2.close().await;

    let client_b_cleanup = connect_existing_wait(&endpoint, dir_b.path()).await;
    let pid_b = client_b_cleanup.initialize.process_id;
    client_b_cleanup.close().await;

    terminate_process_by_id(pid_a).unwrap();
    daemon_a.wait(Duration::from_secs(5)).await;
    if let Ok(info_b) = process_identity(pid_b)
        && info_b
            .image_path
            .file_name()
            .is_some_and(|n| n == "auqaflowd.exe")
    {
        let _ = terminate_process_by_id(pid_b);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn escape_heavy_and_multibyte_session_snapshots_paginate_without_exceeding_frame() {
    let endpoint = format!("ep-{}", unique_id("escape-pages"));
    let data_tmp = TempDir::new("escape-data");
    let ws_tmp = TempDir::new("escape-ws");
    let daemon_guard = spawn_daemon_proc(&endpoint, data_tmp.path(), 60000);
    let pid = daemon_guard.0.as_ref().unwrap().id().unwrap();

    let mut client = connect_existing_wait(&endpoint, data_tmp.path()).await;
    let (_ws_id, session_id) = create_ws_session(&mut client, ws_tmp.path()).await;

    let escape_prompt = format!("x{}", "\u{1}".repeat(16_380));
    let multi_prompt_raw = "中文内容多字节字符".repeat(1500);
    let mut multi_prompt = String::new();
    for ch in multi_prompt_raw.chars() {
        if multi_prompt.len() + ch.len_utf8() > 16_380 {
            break;
        }
        multi_prompt.push(ch);
    }

    let mut run_ids = Vec::new();
    for (i, prompt) in [escape_prompt.clone(), escape_prompt, multi_prompt]
        .into_iter()
        .enumerate()
    {
        let started = client
            .run_start(RunStartParams {
                session_id: session_id.clone(),
                request_key: format!("escape-run-{i}"),
                prompt,
                steps: Some(1),
                step_delay_ms: Some(0),
            })
            .await
            .unwrap();
        run_ids.push(started.run.run_id.clone());
    }
    for rid in &run_ids {
        let done = wait_run_terminal(&mut client, rid).await;
        assert_eq!(done.state, RunStateWire::Succeeded);
    }

    let mut runs_cursor = 0u32;
    let mut msgs_cursor = 0u32;
    let mut all_run_ids = BTreeSet::new();
    let mut all_message_ids = BTreeSet::new();
    let mut page_count = 0;

    loop {
        let page = client
            .session_get(SessionGetParams {
                session_id: session_id.clone(),
                runs_offset: Some(runs_cursor),
                messages_offset: Some(msgs_cursor),
            })
            .await
            .expect("bounded session snapshot returns structured page");
        let wire_bytes = serde_json::to_vec(&page).unwrap().len();
        assert!(wire_bytes < 1_000_000, "page wire size was {wire_bytes}");

        for r in page.runs {
            assert!(all_run_ids.insert(r.run_id));
        }
        for m in page.messages {
            assert!(all_message_ids.insert(m.message_id));
        }

        let runs_more = page.has_more_runs;
        let msgs_more = page.has_more_messages;
        page_count += 1;
        assert!(page_count < 30, "pagination terminated in bounded pages");

        if runs_more {
            runs_cursor = page.runs_next_offset.expect("next runs offset");
        }
        if msgs_more {
            msgs_cursor = page.messages_next_offset.expect("next messages offset");
        }
        if !runs_more && !msgs_more {
            break;
        }
    }

    assert_eq!(all_run_ids.len(), 3, "all 3 runs retrievable across pages");
    assert_eq!(
        all_message_ids.len(),
        6,
        "all 6 user+assistant messages retrievable"
    );

    for rid in &run_ids {
        let mut m_cursor = 0u32;
        let mut seen_msgs = BTreeSet::new();
        loop {
            let rget = client
                .run_get(RunGetParams {
                    run_id: rid.clone(),
                    messages_offset: Some(m_cursor),
                })
                .await
                .unwrap();
            assert!(serde_json::to_vec(&rget).unwrap().len() < 1_000_000);
            for m in rget.messages {
                seen_msgs.insert(m.message_id);
            }
            if !rget.has_more_messages {
                break;
            }
            m_cursor = rget.messages_next_offset.unwrap();
        }
        assert_eq!(seen_msgs.len(), 2);
    }

    client.close().await;
    terminate_process_by_id(pid).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unicode_fold_colliding_dirs_do_not_share_pipe_or_store_via_cli() {
    let base = TempDir::new("unicode-fold");
    let dir_a = base.path().join("\u{130}");
    let dir_b = base.path().join("i\u{307}");
    std::fs::create_dir(&dir_a).unwrap();
    std::fs::create_dir(&dir_b).unwrap();

    let canon_a = auqaflow_platform::canonical_store_dir(&dir_a).unwrap();
    let canon_b = auqaflow_platform::canonical_store_dir(&dir_b).unwrap();
    assert_ne!(canon_a, canon_b);
    assert_eq!(
        canon_a.to_string_lossy().to_lowercase(),
        canon_b.to_string_lossy().to_lowercase(),
        "test premise: Unicode lowercase folds both names to the same string"
    );

    let endpoint = format!("ep-{}", unique_id("unicodefold"));
    let logon = auqaflow_platform::current_logon_session().unwrap();
    assert_ne!(
        auqaflow_platform::pipe_name(&endpoint, logon.luid, &canon_a),
        auqaflow_platform::pipe_name(&endpoint, logon.luid, &canon_b),
        "pipe names for fold-colliding directories must differ"
    );

    let err_file = std::fs::File::create(base.path().join("daemon_a.err")).unwrap();
    let mut cmd = Command::new(daemon_exe());
    cmd.args([
        "--endpoint",
        endpoint.as_str(),
        "--idle-grace-ms",
        "60000",
        "--data-dir",
        dir_a.to_str().unwrap(),
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::null())
    .stderr(Stdio::from(err_file))
    .kill_on_drop(true);
    let mut daemon_a = ChildGuard::new(cmd.spawn().unwrap());
    let pid_a = daemon_a.0.as_ref().unwrap().id().unwrap();

    let mut client_a = connect_existing_wait(&endpoint, &dir_a).await;
    let ws_tmp = TempDir::new("unicode-ws");
    let (_ws_a, session_a) = create_ws_session(&mut client_a, ws_tmp.path()).await;
    client_a.close().await;

    let mut health_b = Command::new(cli_exe());
    health_b
        .args([
            "health",
            "--no-start",
            "--endpoint",
            &endpoint,
            "--daemon-path",
            daemon_exe().to_str().unwrap(),
            "--data-dir",
            dir_b.to_str().unwrap(),
            "--startup-timeout-ms",
            "400",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let out_health_b = timeout(Duration::from_secs(5), health_b.output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        !out_health_b.status.success(),
        "health for B must not hit daemon A on fold-colliding directory"
    );

    let mut list_b = Command::new(cli_exe());
    list_b.args([
        "session",
        "list",
        "--endpoint",
        &endpoint,
        "--daemon-path",
        daemon_exe().to_str().unwrap(),
        "--data-dir",
        dir_b.to_str().unwrap(),
    ]);
    let list_b_out = timeout(Duration::from_secs(15), list_b.output())
        .await
        .unwrap()
        .unwrap();
    if list_b_out.status.success() {
        let parsed_b: Value = serde_json::from_slice(&list_b_out.stdout).unwrap();
        assert_eq!(
            parsed_b["sessions"].as_array().map(Vec::len),
            Some(0),
            "B must not see A's sessions"
        );
    }

    let mut client_a2 = connect_existing_wait(&endpoint, &dir_a).await;
    let listed_a = client_a2
        .session_list(SessionListParams {
            workspace_id: None,
            limit: Some(10),
        })
        .await
        .unwrap();
    assert_eq!(listed_a.sessions.len(), 1);
    assert_eq!(listed_a.sessions[0].session_id, session_a);
    client_a2.close().await;

    assert!(process_identity(pid_a).is_ok());
    terminate_process_by_id(pid_a).unwrap();
    let _ = daemon_a.wait(Duration::from_secs(5)).await;

    // Clean up any daemon spawned for directory B.
    let pid_b_file = dir_b.join("state.db");
    if pid_b_file.exists() {
        // B store was never opened by daemon A; find B daemon via pipe for B.
        if let Ok(client_b) = DaemonClient::connect_existing(&options(&endpoint, &dir_b)).await {
            let pid_b = client_b.initialize.process_id;
            client_b.close().await;
            if pid_b != pid_a
                && process_identity(pid_b)
                    .ok()
                    .and_then(|info| info.image_path.file_name().map(|n| n == "auqaflowd.exe"))
                    .unwrap_or(false)
            {
                let _ = terminate_process_by_id(pid_b);
            }
        }
    }
}
