#![cfg(windows)]

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use auqaflow_client::{ClientError, ClientOptions, DaemonClient, RpcConnection};
use auqaflow_core::CredentialStore;
use auqaflow_platform::{
    WindowsCredentialVault, canonical_store_dir, current_logon_session, open_pipe_client,
    pipe_name, store_identity, terminate_process_by_id,
};
use auqaflow_protocol::{
    MAX_FRAME_BYTES, METHOD_NOT_FOUND, PROFILE_LIST_METHOD, STORE_IDENTITY_MISMATCH,
};
use auqaflow_storage::MIGRATION_V1_SQL;
use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::time::timeout;

fn unique_id(label: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("{label}-{}-{nanos}-{n}", std::process::id())
}

fn cli_exe() -> &'static str {
    env!("CARGO_BIN_EXE_auqaflow")
}

fn daemon_exe() -> PathBuf {
    PathBuf::from(cli_exe())
        .parent()
        .expect("cli has parent")
        .join("auqaflowd.exe")
}

fn example_file() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/profiles/openai-chat-synthetic.json")
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!("aq004-e2e-{label}-{}", unique_id("t")));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        for _ in 0..30 {
            if std::fs::remove_dir_all(&self.0).is_ok() || !self.0.exists() {
                return;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }
}

struct PidGuard(Vec<u32>);

impl PidGuard {
    fn new() -> Self {
        Self(Vec::new())
    }

    fn track(&mut self, pid: u32) {
        if !self.0.contains(&pid) {
            self.0.push(pid);
        }
    }
}

impl Drop for PidGuard {
    fn drop(&mut self) {
        for pid in &self.0 {
            let _ = terminate_process_by_id(*pid);
        }
    }
}

struct CliResult {
    code: Option<i32>,
    stdout: String,
    stderr: String,
}

async fn run_cli(args: &[String], envs: &[(&str, &str)], stdin_text: Option<&str>) -> CliResult {
    run_cli_timeout(args, envs, stdin_text, Duration::from_secs(20)).await
}

async fn run_cli_timeout(
    args: &[String],
    envs: &[(&str, &str)],
    stdin_text: Option<&str>,
    limit: Duration,
) -> CliResult {
    let mut cmd = Command::new(cli_exe());
    cmd.args(args)
        .envs(envs.iter().map(|(k, v)| (k, v)))
        .stdin(if stdin_text.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let run = async {
        let mut child = cmd.spawn().expect("spawn cli");
        if let Some(text) = stdin_text
            && let Some(mut stdin) = child.stdin.take()
        {
            stdin.write_all(text.as_bytes()).await.unwrap();
            drop(stdin);
        }
        child.wait_with_output().await.expect("wait cli output")
    };
    let output = timeout(limit, run).await.expect("cli completed in bound");
    CliResult {
        code: output.status.code(),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    }
}

fn base_args(endpoint: &str, data_dir: &Path) -> Vec<String> {
    vec![
        "--endpoint".to_owned(),
        endpoint.to_owned(),
        "--daemon-path".to_owned(),
        daemon_exe().to_string_lossy().into_owned(),
        "--data-dir".to_owned(),
        data_dir.to_string_lossy().into_owned(),
        "--startup-timeout-ms".to_owned(),
        "10000".to_owned(),
        "--idle-grace-ms".to_owned(),
        "20000".to_owned(),
    ]
}

async fn run_ok(args: Vec<String>) -> Value {
    let out = run_cli(&args, &[], None).await;
    assert_eq!(
        out.code,
        Some(0),
        "expected CLI success, got {:?}: stderr={} stdout={}",
        out.code,
        out.stderr,
        out.stdout
    );
    serde_json::from_str(&out.stdout)
        .unwrap_or_else(|e| panic!("stdout not JSON: {e}: {}", out.stdout))
}

async fn discover_and_track_daemon(
    endpoint: &str,
    data_dir: &Path,
    guard: &mut PidGuard,
) -> DaemonClient {
    let opts = ClientOptions {
        endpoint: endpoint.to_owned(),
        daemon_path: daemon_exe(),
        startup_timeout: Duration::from_secs(10),
        idle_grace: Duration::from_secs(20),
        data_dir: Some(data_dir.to_path_buf()),
        ..ClientOptions::default()
    };
    let mut last_err = None;
    for _ in 0..80 {
        match DaemonClient::connect_existing(&opts).await {
            Ok(client) => {
                guard.track(client.initialize.process_id);
                return client;
            }
            Err(e) => last_err = Some(e),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!(
        "daemon did not come up for {}: {last_err:?}",
        data_dir.display()
    );
}

fn read_profile_ref(data_dir: &Path, profile_id: &str) -> Option<String> {
    let conn = rusqlite::Connection::open_with_flags(
        data_dir.join("state.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    conn.query_row(
        "SELECT credential_ref FROM provider_profiles WHERE id = ?1",
        rusqlite::params![profile_id],
        |row| row.get::<_, Option<String>>(0),
    )
    .unwrap()
}

fn assert_bytes_absent(path: &Path, needle: &[u8]) {
    if let Ok(bytes) = std::fs::read(path) {
        assert!(
            !bytes.windows(needle.len()).any(|w| w == needle),
            "secret bytes found in {}",
            path.display()
        );
    }
}

fn scan_canary_in_store(data_dir: &Path, canary: &str) {
    for name in ["state.db", "state.db-wal", "state.db-shm"] {
        assert_bytes_absent(&data_dir.join(name), canary.as_bytes());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_profile_crud_example_and_validation_fail_predictably() {
    let data_tmp = TempDir::new("crud");
    let endpoint = unique_id("prof-crud");
    let mut pids = PidGuard::new();

    let mut import_args = vec![
        "profile".to_owned(),
        "import".to_owned(),
        "--file".to_owned(),
        example_file().to_string_lossy().into_owned(),
    ];
    import_args.extend(base_args(&endpoint, data_tmp.path()));
    let imported = run_ok(import_args).await;
    assert_eq!(imported["created"], json!(true));
    assert_eq!(imported["profile"]["id"], json!("synthetic-openai-chat"));
    assert_eq!(
        imported["profile"]["base_url"],
        json!("https://api.deepseek.com")
    );
    assert_eq!(
        imported["profile"]["adapter_status"],
        json!("not_implemented")
    );
    assert_eq!(imported["profile"]["credential_configured"], json!(false));
    assert_eq!(
        imported["profile"]["capabilities"]["tool_use"],
        json!(false)
    );

    let mut dup_args = vec![
        "profile".to_owned(),
        "import".to_owned(),
        "--file".to_owned(),
        example_file().to_string_lossy().into_owned(),
    ];
    dup_args.extend(base_args(&endpoint, data_tmp.path()));
    let dup_out = run_cli(&dup_args, &[], None).await;
    assert_eq!(
        dup_out.code,
        Some(3),
        "duplicate import is conflict exit 3: {}",
        dup_out.stderr
    );
    assert!(
        dup_out.stderr.contains("CONFLICT") || dup_out.stderr.contains("-32005"),
        "{}",
        dup_out.stderr
    );

    // Replace explicitly succeeds.
    let mut replace_args = dup_args.clone();
    let insert_pos = replace_args.iter().position(|a| a == "--endpoint").unwrap();
    replace_args.insert(insert_pos, "--replace".to_owned());
    let replaced = run_ok(replace_args).await;
    assert_eq!(replaced["replaced"], json!(true));
    assert_eq!(replaced["created"], json!(false));

    // Update model and endpoint.
    let mut upd = vec![
        "profile".to_owned(),
        "update".to_owned(),
        "--id".to_owned(),
        "synthetic-openai-chat".to_owned(),
        "--model".to_owned(),
        "manual-chosen-model".to_owned(),
        "--base-url".to_owned(),
        "HTTP://Localhost:11434/v1/".to_owned(),
    ];
    upd.extend(base_args(&endpoint, data_tmp.path()));
    let updated = run_ok(upd).await;
    assert_eq!(updated["profile"]["model"], json!("manual-chosen-model"));
    assert_eq!(
        updated["profile"]["base_url"],
        json!("http://localhost:11434/v1")
    );

    let mut flag_upd = vec![
        "profile".to_owned(),
        "update".to_owned(),
        "--id".to_owned(),
        "synthetic-openai-chat".to_owned(),
        "--tool-use".to_owned(),
        "true".to_owned(),
    ];
    flag_upd.extend(base_args(&endpoint, data_tmp.path()));
    let flag_updated = run_ok(flag_upd).await;
    assert_eq!(
        flag_updated["profile"]["capabilities"]["tool_use"],
        json!(true)
    );

    // Invalid imports and flags: predictable non-zero exits, no sensitive echo.
    let canary = "sk-canary-import-value-55556666";
    let bad_jsons = [
        "{not valid json".to_owned(),
        format!(r#"{{"format":"auqaflow.profile/1","id":"bad1","protocol":"openai-chat","base_url":"https://api.example.com","model":"m","timeout_ms":1000,"api_key":"{canary}"}}"#),
        r#"{"format":"auqaflow.profile/1","id":"bad2","protocol":"openai-chat","base_url":"http://api.example.com","model":"m","timeout_ms":1000}"#.to_owned(),
        r#"{"format":"auqaflow.profile/1","id":"../escape","protocol":"openai-chat","base_url":"https://api.example.com","model":"m","timeout_ms":1000}"#.to_owned(),
        r#"{"format":"auqaflow.profile/1","id":"bad4","protocol":"openai-chat","base_url":"https://api.example.com","model":"m","timeout_ms":1000,"script":"echo hi"}"#.to_owned(),
        r#"{"format":"auqaflow.profile/9","id":"bad5","protocol":"openai-chat","base_url":"https://api.example.com","model":"m","timeout_ms":1000}"#.to_owned(),
        r#"{"format":"auqaflow.profile/1","id":"bad6","protocol":"openai-chat","base_url":"https://api.example.com","model":"m","timeout_ms":0}"#.to_owned(),
    ];
    for bad in &bad_jsons {
        let mut args = vec![
            "profile".to_owned(),
            "import".to_owned(),
            "--json".to_owned(),
            bad.clone(),
        ];
        args.extend(base_args(&endpoint, data_tmp.path()));
        let out = run_cli(&args, &[], None).await;
        assert_ne!(out.code, Some(0), "bad import unexpectedly succeeded");
        assert!(
            !out.stdout.contains(canary) && !out.stderr.contains(canary),
            "canary leaked in CLI output: {} {}",
            out.stdout,
            out.stderr
        );
        assert!(!out.stderr.contains("bad5") || out.code == Some(3));
    }

    // Delete and list empty.
    let mut del = vec![
        "profile".to_owned(),
        "delete".to_owned(),
        "--id".to_owned(),
        "synthetic-openai-chat".to_owned(),
    ];
    del.extend(base_args(&endpoint, data_tmp.path()));
    let deleted = run_ok(del).await;
    assert_eq!(deleted["deleted"], json!(true));

    let mut list = vec!["profile".to_owned(), "list".to_owned()];
    list.extend(base_args(&endpoint, data_tmp.path()));
    let listed = run_ok(list).await;
    assert_eq!(listed["profiles"].as_array().map(Vec::len), Some(0));

    let client = discover_and_track_daemon(&endpoint, data_tmp.path(), &mut pids).await;
    assert!(client.store_identity_verified());
    client.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_credential_real_wincred_store_scoping_canary_and_m1_migration() {
    let data_tmp = TempDir::new("vault");
    let endpoint = unique_id("prof-vault");
    let mut pids = PidGuard::new();

    // Pre-populate a pure M1 schema v1 database (no provider_profiles table yet).
    {
        let conn = rusqlite::Connection::open(data_tmp.path().join("state.db")).unwrap();
        conn.execute_batch(&format!(
            "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at_ms INTEGER NOT NULL);\n{MIGRATION_V1_SQL}\nINSERT INTO schema_migrations (version, applied_at_ms) VALUES (1, 1000);"
        ))
        .unwrap();
        conn.execute(
            "INSERT INTO workspaces (id, root_path, display_name, created_at_ms) VALUES ('ws_m1', ?1, 'm1-ws', 1000)",
            rusqlite::params![data_tmp.path().to_string_lossy().to_string()],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO sessions (id, workspace_id, title, created_at_ms, updated_at_ms) VALUES ('ses_m1', 'ws_m1', 'm1-session-kept', 1000, 1000)",
            [],
        )
        .unwrap();
        drop(conn);
    }

    let base = |extra: Vec<String>| {
        let mut v = extra;
        v.extend(base_args(&endpoint, data_tmp.path()));
        v
    };

    // M1 session still visible after opening with profile-aware daemon.
    let listed_sessions = run_ok(base(vec!["session".to_owned(), "list".to_owned()])).await;
    assert_eq!(
        listed_sessions["sessions"].as_array().map(Vec::len),
        Some(1)
    );
    assert_eq!(
        listed_sessions["sessions"][0]["title"],
        json!("m1-session-kept")
    );

    let imported = run_ok(base(vec![
        "profile".to_owned(), "import".to_owned(),
        "--json".to_owned(),
        r#"{"format":"auqaflow.profile/1","id":"shared-prof","protocol":"openai-chat","base_url":"https://api.example.com/v1/","model":"manual-model","timeout_ms":30000}"#.to_owned(),
    ])).await;
    assert_eq!(
        imported["profile"]["base_url"],
        json!("https://api.example.com/v1")
    );

    let canary = "sk-canary-aq004-realwincred-77aa88bb99";
    let env_name = format!("AQ004_TEST_KEY_{}", std::process::id());

    // 1) Set via environment variable name (never in argv), real Windows vault.
    let set_out = run_cli(
        &base(vec![
            "credential".to_owned(),
            "set".to_owned(),
            "--profile-id".to_owned(),
            "shared-prof".to_owned(),
            "--from-env".to_owned(),
            env_name.clone(),
        ]),
        &[(env_name.as_str(), canary)],
        None,
    )
    .await;
    assert_eq!(set_out.code, Some(0), "set failed: {}", set_out.stderr);
    assert!(!set_out.stdout.contains(canary) && !set_out.stderr.contains(canary));
    assert!(
        set_out.stderr.contains(
            "approving credential for profile 'shared-prof' at endpoint https://api.example.com/v1"
        ),
        "CLI displays approved endpoint before credential entry: {}",
        set_out.stderr
    );
    let set_json: Value = serde_json::from_str(&set_out.stdout).unwrap();
    assert_eq!(set_json["profile"]["credential_configured"], json!(true));

    let canonical_dir = canonical_store_dir(data_tmp.path()).unwrap();
    let store_key = store_identity(&canonical_dir).unwrap();
    let ref1 = read_profile_ref(data_tmp.path(), "shared-prof").expect("credential_ref stored");
    let vault = WindowsCredentialVault::new();
    let target1 = auqaflow_application::vault_target_for(&store_key, "shared-prof", &ref1);
    let in_vault = vault
        .resolve(&auqaflow_core::CredentialRef::new(&target1))
        .unwrap()
        .expect("credential present in Windows Credential Manager");
    assert_eq!(in_vault.expose_secret(), canary);
    drop(in_vault);

    // Canary absent from SQLite + WAL bytes and profile list output.
    scan_canary_in_store(data_tmp.path(), canary);
    let listed1 = run_ok(base(vec!["profile".to_owned(), "list".to_owned()])).await;
    assert!(!listed1.to_string().contains(canary));

    // 2) Replace via piped stdin; old vault entry cleaned and new one bound.
    let canary2 = "sk-canary-aq004-stdin-00ee11dd22";
    let set2_out = run_cli(
        &base(vec![
            "credential".to_owned(),
            "set".to_owned(),
            "shared-prof".to_owned(),
        ]),
        &[],
        Some(&format!("{canary2}\n")),
    )
    .await;
    assert_eq!(
        set2_out.code,
        Some(0),
        "stdin set failed: {}",
        set2_out.stderr
    );
    assert!(!set2_out.stdout.contains(canary2) && !set2_out.stderr.contains(canary2));
    let ref2 = read_profile_ref(data_tmp.path(), "shared-prof").unwrap();
    assert_ne!(
        ref1, ref2,
        "each credential.set uses a fresh vault reference"
    );
    let target2 = auqaflow_application::vault_target_for(&store_key, "shared-prof", &ref2);
    assert!(
        vault
            .resolve(&auqaflow_core::CredentialRef::new(&target1))
            .unwrap()
            .is_none(),
        "old vault entry cleaned after replace"
    );
    assert_eq!(
        vault
            .resolve(&auqaflow_core::CredentialRef::new(&target2))
            .unwrap()
            .unwrap()
            .expose_secret(),
        canary2
    );

    // 3) Changing endpoint invalidates binding and old vault entry.
    let updated_ep = run_ok(base(vec![
        "profile".to_owned(),
        "update".to_owned(),
        "--id".to_owned(),
        "shared-prof".to_owned(),
        "--base-url".to_owned(),
        "https://api.example.com/v2".to_owned(),
    ]))
    .await;
    assert_eq!(updated_ep["profile"]["credential_configured"], json!(false));
    assert!(
        vault
            .resolve(&auqaflow_core::CredentialRef::new(&target2))
            .unwrap()
            .is_none()
    );

    // Repeated clears remain consistent.
    for _ in 0..2 {
        let cleared = run_ok(base(vec![
            "credential".to_owned(),
            "clear".to_owned(),
            "--profile-id".to_owned(),
            "shared-prof".to_owned(),
        ]))
        .await;
        assert_eq!(cleared["profile"]["credential_configured"], json!(false));
    }

    // 4) CLI rejects key as flag value or secret in --from-env without echoing canary.
    let set_bad = run_cli(
        &base(vec![
            "credential".to_owned(),
            "set".to_owned(),
            "--profile-id".to_owned(),
            "shared-prof".to_owned(),
            "--from-env".to_owned(),
            canary.to_owned(),
        ]),
        &[],
        None,
    )
    .await;
    assert_ne!(set_bad.code, Some(0));
    assert!(!set_bad.stdout.contains(canary) && !set_bad.stderr.contains(canary));

    // 5) Two different stores with the same profile ID are completely isolated.
    let data_b = TempDir::new("vault-b");
    let b_base = |extra: Vec<String>| {
        let mut v = extra;
        v.extend(base_args(&endpoint, data_b.path()));
        v
    };
    run_ok(b_base(vec![
        "profile".to_owned(), "import".to_owned(),
        "--json".to_owned(),
        r#"{"format":"auqaflow.profile/1","id":"shared-prof","protocol":"openai-chat","base_url":"https://api.example.com/v1","model":"manual-model","timeout_ms":30000}"#.to_owned(),
    ])).await;
    let listed_b = run_ok(b_base(vec!["profile".to_owned(), "list".to_owned()])).await;
    assert_eq!(
        listed_b["profiles"][0]["credential_configured"],
        json!(false),
        "store B must not see A's credential binding"
    );
    assert_eq!(listed_b["profiles"].as_array().map(Vec::len), Some(1));

    // Set distinct secret in B and verify vault separation + cross-store mismatch rejection.
    let canary_b = "sk-canary-store-b-only-33445566";
    let env_b = format!("{env_name}_B");
    let set_b = run_cli(
        &b_base(vec![
            "credential".to_owned(),
            "set".to_owned(),
            "--profile-id".to_owned(),
            "shared-prof".to_owned(),
            "--from-env".to_owned(),
            env_b.clone(),
        ]),
        &[(env_b.as_str(), canary_b)],
        None,
    )
    .await;
    assert_eq!(set_b.code, Some(0));
    let mut client_b = discover_and_track_daemon(&endpoint, data_b.path(), &mut pids).await;
    let store_b_identity = client_b.server_store_identity().unwrap().to_owned();
    assert_ne!(store_b_identity, store_key);

    // Deliberate wrong expected_store_identity against daemon B: rejected with -32007, B unchanged.
    let b_current = client_b
        .profile_list(auqaflow_protocol::ProfileListParams {
            limit: Some(10),
            id: None,
            expected_store_identity: client_b.expected_store_identity().to_owned(),
        })
        .await
        .unwrap();
    let wrong_clear = client_b
        .credential_set(auqaflow_protocol::CredentialSetParams {
            profile_id: "shared-prof".to_owned(),
            secret: "sk-synthetic-should-be-rejected".to_owned(),
            expected_store_identity: store_key.clone(),
            expected_base_url: b_current.profiles[0].base_url.clone(),
            expected_revision: b_current.profiles[0].revision.clone(),
        })
        .await;
    match wrong_clear {
        Err(ClientError::Rpc(err)) => {
            assert_eq!(err.code, STORE_IDENTITY_MISMATCH);
            assert!(!format!("{err:?}").contains("sk-synthetic-should-be-rejected"));
        }
        other => panic!("expected store identity mismatch RPC error, got {other:?}"),
    }
    let listed_b2 = client_b
        .profile_list(auqaflow_protocol::ProfileListParams {
            limit: Some(10),
            id: None,
            expected_store_identity: client_b.expected_store_identity().to_owned(),
        })
        .await
        .unwrap();
    assert!(
        listed_b2.profiles[0].credential_configured,
        "rejected cross-store write did not corrupt B binding"
    );
    client_b.close().await;

    // Equivalent alias path to store B resolves same store identity and sees B's binding.
    let alias_b = data_b.path().join(".");
    let listed_alias = run_ok({
        let mut v = vec!["profile".to_owned(), "list".to_owned()];
        v.extend(base_args(&endpoint, &alias_b));
        v
    })
    .await;
    assert_eq!(
        listed_alias["profiles"][0]["credential_configured"],
        json!(true)
    );

    // Protocol 1.1 raw client keeps health, cannot call 1.2 profile/credential methods.
    let logon = current_logon_session().unwrap();
    let canon_b = canonical_store_dir(data_b.path()).unwrap();
    let pipe_b = pipe_name(&endpoint, logon.luid, &canon_b);
    let raw_b = open_pipe_client(&pipe_b).unwrap();
    let mut conn11 = RpcConnection::new(raw_b, MAX_FRAME_BYTES, Duration::from_secs(3));
    let init: Value = conn11
        .call(
            "initialize",
            Some(json!({
                "protocol_version": { "major": 1, "minor": 1 },
                "client_name": "legacy-1.1"
            })),
        )
        .await
        .unwrap();
    assert_eq!(init["protocol_version"]["minor"], json!(1));
    let caps: Vec<String> = serde_json::from_value(init["capabilities"].clone()).unwrap();
    assert!(!caps.iter().any(|c| c == "profile" || c == "credential"));
    let prof_err = conn11
        .call::<Value>(PROFILE_LIST_METHOD, Some(json!({})))
        .await
        .unwrap_err();
    assert!(matches!(prof_err, ClientError::Rpc(ref e) if e.code == METHOD_NOT_FOUND));
    let health_after: Value = conn11.call("health", Some(json!({}))).await.unwrap();
    assert_eq!(health_after["status"], json!("ok"));

    // Clean up real Windows vault entries for both stores.
    for (dir, key) in [
        (data_tmp.path(), store_key.clone()),
        (
            data_b.path(),
            store_identity(&canonical_store_dir(data_b.path()).unwrap()).unwrap(),
        ),
    ] {
        if let Some(cref) = read_profile_ref(dir, "shared-prof") {
            let target = auqaflow_application::vault_target_for(&key, "shared-prof", &cref);
            let _ = vault.clear(&auqaflow_core::CredentialRef::new(&target));
        }
    }

    // Final DB + WAL canary check for both canaries.
    scan_canary_in_store(data_tmp.path(), canary);
    scan_canary_in_store(data_tmp.path(), canary2);
    scan_canary_in_store(data_b.path(), canary_b);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_credential_set_works_for_profile_beyond_first_hundred() {
    let data_tmp = TempDir::new("beyond-100");
    let endpoint = unique_id("prof-page101");
    let mut pids = PidGuard::new();

    // Import p000..p100 through real CLI processes in bounded parallel batches.
    for batch_start in (0..101).step_by(10) {
        let mut tasks = Vec::new();
        let end = (batch_start + 10).min(101);
        for i in batch_start..end {
            let id = format!("p{i:03}");
            let json_doc = format!(
                r#"{{"format":"auqaflow.profile/1","id":"{id}","protocol":"openai-chat","base_url":"https://api.example.com/v1","model":"m-{i}","timeout_ms":30000}}"#
            );
            let mut args = vec![
                "profile".to_owned(),
                "import".to_owned(),
                "--json".to_owned(),
                json_doc,
            ];
            args.extend(base_args(&endpoint, data_tmp.path()));
            tasks.push(tokio::spawn(async move { run_cli(&args, &[], None).await }));
        }
        for t in tasks {
            let out = t.await.unwrap();
            assert_eq!(out.code, Some(0), "import failed: {}", out.stderr);
        }
    }

    let mut list_args = vec![
        "profile".to_owned(),
        "list".to_owned(),
        "--limit".to_owned(),
        "100".to_owned(),
    ];
    list_args.extend(base_args(&endpoint, data_tmp.path()));
    let listed = run_ok(list_args).await;
    assert_eq!(
        listed["profiles"].as_array().map(Vec::len),
        Some(100),
        "bounded listing stays at 100"
    );
    assert!(!listed.to_string().contains("\"id\":\"p100\""));

    // Target p100 exists beyond the first page: credential set must find it by exact ID.
    let env_name = format!("AQ004_REVIEW_PAGE_KEY_{}", std::process::id());
    let canary = "sk-synthetic-p100-page-canary-9988";
    let set_out = run_cli(
        &{
            let mut v = vec![
                "credential".to_owned(),
                "set".to_owned(),
                "--profile-id".to_owned(),
                "p100".to_owned(),
                "--from-env".to_owned(),
                env_name.clone(),
            ];
            v.extend(base_args(&endpoint, data_tmp.path()));
            v
        },
        &[(env_name.as_str(), canary)],
        None,
    )
    .await;
    assert_eq!(
        set_out.code,
        Some(0),
        "credential set on p100 failed: {}",
        set_out.stderr
    );
    assert!(!set_out.stdout.contains(canary) && !set_out.stderr.contains(canary));
    let set_json: Value = serde_json::from_str(&set_out.stdout).unwrap();
    assert_eq!(set_json["profile"]["id"], json!("p100"));
    assert_eq!(set_json["profile"]["credential_configured"], json!(true));

    // Exact ID filter on profile.list also works on verified channel.
    let mut get_p100 = vec![
        "profile".to_owned(),
        "list".to_owned(),
        "--id".to_owned(),
        "p100".to_owned(),
    ];
    get_p100.extend(base_args(&endpoint, data_tmp.path()));
    let one = run_ok(get_p100).await;
    assert_eq!(one["profiles"].as_array().map(Vec::len), Some(1));
    assert_eq!(one["profiles"][0]["credential_configured"], json!(true));

    let mut clear_p100 = vec![
        "credential".to_owned(),
        "clear".to_owned(),
        "--profile-id".to_owned(),
        "p100".to_owned(),
    ];
    clear_p100.extend(base_args(&endpoint, data_tmp.path()));
    let cleared = run_ok(clear_p100).await;
    assert_eq!(cleared["profile"]["credential_configured"], json!(false));
    scan_canary_in_store(data_tmp.path(), canary);

    let client = discover_and_track_daemon(&endpoint, data_tmp.path(), &mut pids).await;
    assert_eq!(read_profile_ref(data_tmp.path(), "p100"), None);
    client.close().await;
}
