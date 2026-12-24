#![cfg(windows)]

use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use auqaflow_client::{ClientError, ClientOptions, DaemonClient};
use auqaflow_daemon::EXIT_ALREADY_RUNNING;
use auqaflow_platform::{
    PipeSecurity, create_pipe_server, current_logon_session, pipe_name, process_identity,
    terminate_process_by_id,
};
use auqaflow_protocol::{HealthResult, HealthStatus};
use tokio::process::{Child, Command};
use tokio::time::timeout;

static NEXT_TEST: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let n = NEXT_TEST.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("health-e2e-{}-{n}", std::process::id()));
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

fn unique_endpoint(label: &str) -> String {
    let n = NEXT_TEST.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("e2e-{label}-{}-{nanos}-{n}", std::process::id())
}

fn cli_exe() -> &'static str {
    env!("CARGO_BIN_EXE_auqaflow")
}

fn daemon_exe() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_auqaflow"))
        .parent()
        .expect("cli binary has parent dir")
        .join("auqaflowd.exe")
}

fn spawn_cli(endpoint: &str, idle_grace_ms: u64, data_dir: &std::path::Path) -> Command {
    let mut cmd = Command::new(cli_exe());
    cmd.args([
        "health",
        "--endpoint",
        endpoint,
        "--daemon-path",
        daemon_exe().to_str().expect("utf8 daemon path"),
        "--idle-grace-ms",
        &idle_grace_ms.to_string(),
        "--startup-timeout-ms",
        "10000",
        "--data-dir",
        data_dir.to_str().expect("utf8 data dir"),
        "--json",
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .kill_on_drop(true);
    cmd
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

    async fn output(mut self, bound: Duration) -> std::process::Output {
        let child = self.0.take().expect("child present");
        timeout(bound, child.wait_with_output())
            .await
            .expect("process finished within bound")
            .expect("output collected")
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(child) = self.0.as_mut() {
            let _ = child.start_kill();
        }
    }
}

struct DetachedDaemonGuard {
    pids: std::sync::Mutex<Vec<u32>>,
}

impl DetachedDaemonGuard {
    fn new() -> Self {
        Self {
            pids: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn track(&self, pid: u32) {
        self.pids.lock().unwrap().push(pid);
    }
}

impl Drop for DetachedDaemonGuard {
    fn drop(&mut self) {
        for pid in std::mem::take(&mut *self.pids.lock().unwrap()) {
            if pid == std::process::id() {
                continue;
            }
            if let Ok(info) = process_identity(pid)
                && info
                    .image_path
                    .file_name()
                    .is_some_and(|n| n == "auqaflowd.exe")
            {
                let _ = terminate_process_by_id(pid);
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_concurrent_cli_processes_share_one_daemon_then_idle_exits() {
    let data_tmp = TempDir::new();
    assert!(
        daemon_exe().is_file(),
        "auqaflowd.exe must be built next to CLI"
    );
    let endpoint = unique_endpoint("two-cli");
    let guard = DetachedDaemonGuard::new();

    let mut c1 = spawn_cli(&endpoint, 700, data_tmp.path());
    let mut c2 = spawn_cli(&endpoint, 700, data_tmp.path());

    let (r1, r2) = tokio::join!(
        timeout(
            Duration::from_secs(12),
            c1.spawn().unwrap().wait_with_output()
        ),
        timeout(
            Duration::from_secs(12),
            c2.spawn().unwrap().wait_with_output()
        ),
    );
    let out1 = r1.expect("cli 1 within 12s").unwrap();
    let out2 = r2.expect("cli 2 within 12s").unwrap();

    assert!(
        out1.status.success(),
        "cli 1 failed: {}",
        String::from_utf8_lossy(&out1.stderr)
    );
    assert!(
        out2.status.success(),
        "cli 2 failed: {}",
        String::from_utf8_lossy(&out2.stderr)
    );

    let h1: HealthResult = serde_json::from_slice(&out1.stdout).unwrap();
    let h2: HealthResult = serde_json::from_slice(&out2.stdout).unwrap();
    assert_eq!(h1.status, HealthStatus::Ok);
    assert_eq!(h1.instance_id, h2.instance_id);
    assert_eq!(h1.process_id, h2.process_id);
    assert_ne!(h1.process_id, std::process::id());
    guard.track(h1.process_id);

    let daemon_pid = h1.process_id;
    timeout(Duration::from_secs(5), async {
        while process_identity(daemon_pid).is_ok() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("idle daemon exited on its own");

    let opts = ClientOptions {
        endpoint: endpoint.clone(),
        daemon_path: daemon_exe(),
        startup_timeout: Duration::from_millis(300),
        data_dir: Some(data_tmp.path().to_path_buf()),
        ..ClientOptions::default()
    };
    assert!(DaemonClient::connect_existing(&opts).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn competing_daemon_binaries_produce_single_active_daemon_and_reconnect_works() {
    let data_tmp = TempDir::new();
    let endpoint = unique_endpoint("race");
    let idle_ms = "3000";

    let mut guards = Vec::new();
    let mut pids = Vec::new();
    for _ in 0..3 {
        let mut cmd = Command::new(daemon_exe());
        cmd.args([
            "--endpoint",
            &endpoint,
            "--idle-grace-ms",
            idle_ms,
            "--incomplete-frame-timeout-ms",
            "2000",
            "--data-dir",
            data_tmp.path().to_str().unwrap(),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
        let child = cmd.spawn().unwrap();
        pids.push(child.id().unwrap());
        guards.push(ChildGuard::new(child));
    }

    tokio::time::sleep(Duration::from_millis(300)).await;

    let mut exited_count = 0;
    for guard in &mut guards {
        if let Some(child) = guard.0.as_mut()
            && let Some(status) = child.try_wait().unwrap()
        {
            assert_eq!(status.code(), Some(EXIT_ALREADY_RUNNING));
            exited_count += 1;
        }
    }
    assert_eq!(
        exited_count, 2,
        "only one daemon may stay serving the endpoint"
    );

    let opts = ClientOptions {
        endpoint: endpoint.clone(),
        daemon_path: daemon_exe(),
        startup_timeout: Duration::from_secs(5),
        request_timeout: Duration::from_secs(2),
        idle_grace: Duration::from_millis(3000),
        data_dir: Some(data_tmp.path().to_path_buf()),
        ..ClientOptions::default()
    };

    let (r1, r2, cli_out) = tokio::join!(
        DaemonClient::connect_or_start(&opts),
        DaemonClient::connect_or_start(&opts),
        spawn_cli(&endpoint, 3000, data_tmp.path())
            .spawn()
            .unwrap()
            .wait_with_output(),
    );
    let mut client1 = r1.unwrap();
    let mut client2 = r2.unwrap();
    let cli_out = cli_out.unwrap();
    assert!(cli_out.status.success());
    let cli_health: HealthResult = serde_json::from_slice(&cli_out.stdout).unwrap();

    let h1 = client1.health().await.unwrap();
    let h2 = client2.health().await.unwrap();
    assert_eq!(h1.instance_id, h2.instance_id);
    assert_eq!(h1.instance_id, cli_health.instance_id);
    assert_eq!(h1.process_id, h2.process_id);
    assert!(pids.contains(&h1.process_id));

    client1.close().await;
    drop(client2);

    let mut reconnected = DaemonClient::connect_existing(&opts).await.unwrap();
    let h_re = reconnected.health().await.unwrap();
    assert_eq!(h_re.instance_id, h1.instance_id);
    reconnected.close().await;

    let mut winner_exited = false;
    for (pid, guard) in pids.iter().zip(guards.iter_mut()) {
        if *pid == h1.process_id {
            let status = guard.wait(Duration::from_secs(5)).await;
            assert!(status.success(), "winner daemon shut down cleanly");
            winner_exited = true;
        }
    }
    assert!(winner_exited);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connected_client_keeps_daemon_alive_past_idle_grace() {
    let data_tmp = TempDir::new();
    let endpoint = unique_endpoint("stay-alive");
    let mut cmd = Command::new(daemon_exe());
    cmd.args([
        "--endpoint",
        &endpoint,
        "--idle-grace-ms",
        "250",
        "--data-dir",
        data_tmp.path().to_str().unwrap(),
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .kill_on_drop(true);
    let mut guard = ChildGuard::new(cmd.spawn().unwrap());

    let opts = ClientOptions {
        endpoint: endpoint.clone(),
        daemon_path: daemon_exe(),
        startup_timeout: Duration::from_secs(5),
        request_timeout: Duration::from_secs(2),
        idle_grace: Duration::from_millis(250),
        data_dir: Some(data_tmp.path().to_path_buf()),
        ..ClientOptions::default()
    };

    let mut client = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(c) = DaemonClient::connect_existing(&opts).await {
                return c;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("connected to running daemon");

    tokio::time::sleep(Duration::from_millis(700)).await;
    let health = client.health().await.unwrap();
    assert_eq!(health.instance_id, client.initialize.instance_id);
    client.close().await;

    guard.wait(Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stale_endpoint_and_missing_daemon_fail_within_configured_bounds() {
    let data_tmp = TempDir::new();
    let endpoint = unique_endpoint("stale");
    let logon = current_logon_session().unwrap();
    let pipe = pipe_name(
        &endpoint,
        logon.luid,
        &auqaflow_platform::canonical_store_dir(data_tmp.path()).unwrap(),
    );
    let security = PipeSecurity::for_logon_sid(&logon.logon_sid).unwrap();

    let mut held_servers = Vec::new();
    for i in 0..4 {
        held_servers.push(create_pipe_server(&pipe, &security, i == 0).unwrap());
    }

    let start = tokio::time::Instant::now();
    let mut client_opts = ClientOptions {
        endpoint: endpoint.clone(),
        daemon_path: daemon_exe(),
        startup_timeout: Duration::from_millis(450),
        request_timeout: Duration::from_millis(200),
        data_dir: Some(data_tmp.path().to_path_buf()),
        ..ClientOptions::default()
    };
    // Fake server in test process has a different executable image -> peer check rejects it immediately.
    let peer_reject = DaemonClient::connect_or_start(&client_opts).await;
    assert!(matches!(peer_reject, Err(ClientError::PeerRejected(_))));
    assert!(start.elapsed() < Duration::from_secs(3));

    let mut cmd = Command::new(cli_exe());
    cmd.args([
        "health",
        "--endpoint",
        &endpoint,
        "--daemon-path",
        daemon_exe().to_str().unwrap(),
        "--startup-timeout-ms",
        "400",
        "--data-dir",
        data_tmp.path().to_str().unwrap(),
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::null())
    .stderr(Stdio::piped())
    .kill_on_drop(true);
    let cli_guard = ChildGuard::new(cmd.spawn().unwrap());
    let cli_out = cli_guard.output(Duration::from_secs(4)).await;
    assert!(!cli_out.status.success());
    assert_eq!(cli_out.status.code(), Some(4));

    // A competing real daemon exits promptly with EXIT_ALREADY_RUNNING and never serves a second instance.
    let mut dcmd = Command::new(daemon_exe());
    dcmd.args([
        "--endpoint",
        &endpoint,
        "--idle-grace-ms",
        "5000",
        "--data-dir",
        data_tmp.path().to_str().unwrap(),
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .kill_on_drop(true);
    let mut dguard = ChildGuard::new(dcmd.spawn().unwrap());
    let status = dguard.wait(Duration::from_secs(3)).await;
    assert_eq!(status.code(), Some(EXIT_ALREADY_RUNNING));

    drop(held_servers);
    let missing_name = format!(
        "missing-auqaflowd-{}-{}.exe",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    );
    client_opts.daemon_path = std::env::temp_dir().join(missing_name);
    let start = tokio::time::Instant::now();
    let missing = DaemonClient::connect_existing(&client_opts).await;
    assert!(missing.is_err());
    assert!(start.elapsed() < Duration::from_secs(3));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn detached_client_started_daemon_still_exits_cleanly() {
    let data_tmp = TempDir::new();
    let endpoint = unique_endpoint("client-spawn");
    let guard = DetachedDaemonGuard::new();
    let opts = ClientOptions {
        endpoint: endpoint.clone(),
        daemon_path: daemon_exe(),
        startup_timeout: Duration::from_secs(8),
        request_timeout: Duration::from_secs(2),
        idle_grace: Duration::from_millis(400),
        data_dir: Some(data_tmp.path().to_path_buf()),
        ..ClientOptions::default()
    };
    let mut client = DaemonClient::connect_or_start(&opts).await.unwrap();
    guard.track(client.initialize.process_id);
    let id1 = client.initialize.instance_id.clone();
    let h = client.health().await.unwrap();
    assert_eq!(h.instance_id, id1);
    client.close().await;

    let daemon_pid = h.process_id;
    timeout(Duration::from_secs(5), async {
        while process_identity(daemon_pid).is_ok() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("daemon started by client exited after idle grace");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_daemon_binary_spawn_error_surfaces_immediately() {
    let data_tmp = TempDir::new();
    let endpoint = unique_endpoint("bad-exe");
    let dir = std::env::temp_dir().join(format!(
        "aq002-bad-exe-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let fake_exe = dir.join("auqaflowd.exe");
    std::fs::write(&fake_exe, b"MZ-not-a-valid-pe-binary-for-test").unwrap();

    let opts = ClientOptions {
        endpoint: endpoint.clone(),
        daemon_path: fake_exe,
        startup_timeout: Duration::from_secs(8),
        request_timeout: Duration::from_secs(1),
        data_dir: Some(data_tmp.path().to_path_buf()),
        ..ClientOptions::default()
    };
    let start = tokio::time::Instant::now();
    let result = DaemonClient::connect_or_start(&opts).await;
    assert!(matches!(result, Err(ClientError::Io(_))));
    assert!(
        start.elapsed() < Duration::from_secs(3),
        "permanent spawn error took {:?} instead of failing fast",
        start.elapsed()
    );

    std::fs::remove_dir_all(&dir).unwrap();
}
