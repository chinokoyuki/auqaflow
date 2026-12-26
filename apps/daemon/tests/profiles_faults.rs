#![cfg(windows)]

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use auqaflow_application::InMemoryCredentialVault;
use auqaflow_client::{ClientError, ClientOptions, DaemonClient, RpcConnection};
use auqaflow_core::CredentialStore;
use auqaflow_daemon::{DaemonConfig, run_until};
use auqaflow_platform::{
    PipeSecurity, canonical_store_dir, create_pipe_server, current_logon_session, pipe_name,
};
use auqaflow_protocol::{
    CONFLICT, CredentialClearParams, CredentialSetParams, FrameDecoder, INTERNAL_ERROR,
    INVALID_PARAMS, MAX_FRAME_BYTES, NOT_FOUND, ProfileImportParams, ProfileInfo,
    ProfileListParams, RpcRequest, RpcResponse, STORE_IDENTITY_MISMATCH, encode_frame,
};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::oneshot;
use tokio::time::timeout;

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "aq004-daemon-fault-{label}-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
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

fn import_params(client: &DaemonClient) -> ProfileImportParams {
    ProfileImportParams {
        json: r#"{"format":"auqaflow.profile/1","id":"pipe-prof","protocol":"openai-chat","base_url":"https://api.example.com/v1","model":"m1","timeout_ms":10000}"#.to_owned(),
        on_duplicate: None,
        expected_store_identity: client.expected_store_identity().to_owned(),
    }
}

fn options(endpoint: &str, data_dir: &Path) -> ClientOptions {
    ClientOptions {
        endpoint: endpoint.to_owned(),
        daemon_path: std::env::current_exe().unwrap(),
        startup_timeout: Duration::from_secs(5),
        request_timeout: Duration::from_secs(5),
        idle_grace: Duration::from_secs(30),
        data_dir: Some(data_dir.to_path_buf()),
        ..ClientOptions::default()
    }
}

async fn wait_ready(endpoint: &str, data_dir: &Path) -> DaemonClient {
    let opts = options(endpoint, data_dir);
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            if let Ok(c) = DaemonClient::connect_existing(&opts).await {
                return c;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("in-process daemon became ready")
}

async fn list_params(client: &DaemonClient) -> ProfileListParams {
    ProfileListParams {
        limit: Some(10),
        id: None,
        expected_store_identity: client.expected_store_identity().to_owned(),
    }
}

async fn first_profile(client: &mut DaemonClient) -> ProfileInfo {
    let p = list_params(client).await;
    client
        .profile_list(p)
        .await
        .unwrap()
        .profiles
        .into_iter()
        .next()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vault_faults_and_restart_over_real_pipes_preserve_consistency() {
    let tmp = TempDir::new("vault-faults");
    let endpoint = format!("aq004-fault-{}", std::process::id());
    let vault = Arc::new(InMemoryCredentialVault::new());

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let daemon_handle = tokio::spawn(run_until(
        DaemonConfig {
            endpoint: endpoint.clone(),
            idle_grace: Duration::from_secs(30),
            incomplete_frame_timeout: Duration::from_secs(5),
            accept_workers: 4,
            data_dir: Some(tmp.0.clone()),
            vault: Some(vault.clone()),

            provider_registry: None,
            shutdown_grace: Duration::from_secs(30),
        },
        async move {
            let _ = shutdown_rx.await;
        },
    ));

    let mut client = wait_ready(&endpoint, &tmp.0).await;
    assert!(client.store_identity_verified());
    let p = import_params(&client);
    client.profile_import(p).await.unwrap();

    let canary = "sk-canary-pipe-vault-fault-abcdef";

    // Vault set failure -> RPC error -32603 sanitized; no profile change.
    vault.fail_set(true);
    let info = first_profile(&mut client).await;
    let set_err = client
        .credential_set(CredentialSetParams {
            profile_id: "pipe-prof".to_owned(),
            secret: canary.to_owned(),
            expected_store_identity: client.expected_store_identity().to_owned(),
            expected_base_url: info.base_url.clone(),
            expected_revision: info.revision.clone(),
        })
        .await
        .unwrap_err();
    match &set_err {
        ClientError::Rpc(err) => {
            assert_eq!(err.code, INTERNAL_ERROR);
            assert!(!err.message.contains(canary) && !format!("{err:?}").contains(canary));
        }
        other => panic!("expected RPC vault error, got {other:?}"),
    }
    let lp = list_params(&client).await;
    let listed = client.profile_list(lp).await.unwrap();
    assert!(!listed.profiles[0].credential_configured);

    // Successful set -> binding durable and new revision returned.
    vault.fail_set(false);
    let set_ok = client
        .credential_set(CredentialSetParams {
            profile_id: "pipe-prof".to_owned(),
            secret: canary.to_owned(),
            expected_store_identity: client.expected_store_identity().to_owned(),
            expected_base_url: info.base_url.clone(),
            expected_revision: info.revision.clone(),
        })
        .await
        .unwrap();
    assert!(set_ok.profile.credential_configured);
    assert_ne!(set_ok.profile.revision, info.revision);
    assert_eq!(vault.entry_count(), 1);
    assert!(!format!("{set_ok:?}").contains(canary));

    // Stale revision precondition on set is rejected with CONFLICT and does not overwrite.
    let stale_set = client
        .credential_set(CredentialSetParams {
            profile_id: "pipe-prof".to_owned(),
            secret: "stale-replacement-secret".to_owned(),
            expected_store_identity: client.expected_store_identity().to_owned(),
            expected_base_url: info.base_url.clone(),
            expected_revision: info.revision.clone(),
        })
        .await
        .unwrap_err();
    assert!(
        matches!(stale_set, ClientError::Rpc(ref e) if e.code == CONFLICT && !e.message.contains("stale-replacement-secret"))
    );
    assert_eq!(vault.entry_count(), 1);

    // Vault clear failure: DB binding still cleared first; repeated clears succeed and
    // once vault recovers the durable journal removes the old vault entry.
    vault.fail_clear(true);
    let cleared1 = client
        .credential_clear(CredentialClearParams {
            profile_id: "pipe-prof".to_owned(),
            expected_store_identity: client.expected_store_identity().to_owned(),
        })
        .await
        .unwrap();
    assert!(!cleared1.profile.credential_configured);
    assert!(cleared1.profile.credential_cleanup_pending);
    assert_eq!(vault.entry_count(), 1);
    vault.fail_clear(false);
    let cleared2 = client
        .credential_clear(CredentialClearParams {
            profile_id: "pipe-prof".to_owned(),
            expected_store_identity: client.expected_store_identity().to_owned(),
        })
        .await
        .unwrap();
    assert!(!cleared2.profile.credential_configured);
    assert!(!cleared2.profile.credential_cleanup_pending);
    assert_eq!(
        vault.entry_count(),
        0,
        "old vault entry removed after repeated clear on recovered vault"
    );

    // Store identity mismatch rejected server-side before touching vault or DB.
    let info_now = first_profile(&mut client).await;
    let wrong_id_set = client
        .credential_set(CredentialSetParams {
            profile_id: "pipe-prof".to_owned(),
            secret: canary.to_owned(),
            expected_store_identity: "winfs-other-store-0000".to_owned(),
            expected_base_url: info_now.base_url.clone(),
            expected_revision: info_now.revision.clone(),
        })
        .await
        .unwrap_err();
    assert!(matches!(wrong_id_set, ClientError::Rpc(ref e) if e.code == STORE_IDENTITY_MISMATCH));
    let wrong_id_clear = client
        .credential_clear(CredentialClearParams {
            profile_id: "pipe-prof".to_owned(),
            expected_store_identity: "winfs-other-store-0000".to_owned(),
        })
        .await
        .unwrap_err();
    assert!(matches!(wrong_id_clear, ClientError::Rpc(ref e) if e.code == STORE_IDENTITY_MISMATCH));

    // Set again so restart binding check has an active credential.
    let rev_for_set = first_profile(&mut client).await;
    client
        .credential_set(CredentialSetParams {
            profile_id: "pipe-prof".to_owned(),
            secret: canary.to_owned(),
            expected_store_identity: client.expected_store_identity().to_owned(),
            expected_base_url: rev_for_set.base_url.clone(),
            expected_revision: rev_for_set.revision.clone(),
        })
        .await
        .unwrap();

    client.close().await;
    let _ = shutdown_tx.send(());
    daemon_handle.await.unwrap().unwrap();

    let (shutdown2_tx, shutdown2_rx) = oneshot::channel::<()>();
    let daemon2 = tokio::spawn(run_until(
        DaemonConfig {
            endpoint: endpoint.clone(),
            idle_grace: Duration::from_secs(30),
            incomplete_frame_timeout: Duration::from_secs(5),
            accept_workers: 4,
            data_dir: Some(tmp.0.clone()),
            vault: Some(vault.clone()),

            provider_registry: None,
            shutdown_grace: Duration::from_secs(30),
        },
        async move {
            let _ = shutdown2_rx.await;
        },
    ));
    let mut client2 = wait_ready(&endpoint, &tmp.0).await;
    let lp2 = list_params(&client2).await;
    let listed_after = client2.profile_list(lp2).await.unwrap();
    assert_eq!(listed_after.profiles.len(), 1);
    assert!(listed_after.profiles[0].credential_configured);

    let exp_del = client2.expected_store_identity().to_owned();
    client2
        .profile_delete(auqaflow_protocol::ProfileDeleteParams {
            id: "pipe-prof".to_owned(),
            expected_store_identity: exp_del,
        })
        .await
        .unwrap();
    let p2 = import_params(&client2);
    client2.profile_import(p2).await.unwrap();
    let lp3 = list_params(&client2).await;
    let listed_recreated = client2.profile_list(lp3).await.unwrap();
    assert!(!listed_recreated.profiles[0].credential_configured);

    let exp_nf = client2.expected_store_identity().to_owned();
    let nf_set = client2
        .credential_set(CredentialSetParams {
            profile_id: "missing-prof".to_owned(),
            secret: canary.to_owned(),
            expected_store_identity: exp_nf,
            expected_base_url: rev_for_set.base_url.clone(),
            expected_revision: rev_for_set.revision.clone(),
        })
        .await
        .unwrap_err();
    assert!(
        matches!(nf_set, ClientError::Rpc(ref e) if e.code == NOT_FOUND && !e.message.contains(canary))
    );

    client2.close().await;
    let _ = shutdown2_tx.send(());
    daemon2.await.unwrap().unwrap();

    vault.clear_faults();
    for target in vault.resolve_targets() {
        let _ = vault.clear(&auqaflow_core::CredentialRef::new(target));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn direct_rpc_absent_or_mismatched_store_preconditions_fail_closed() {
    let tmp = TempDir::new("rpc-store-preconditions");
    let endpoint = format!("aq004-rpc-store-{}", std::process::id());
    let vault = Arc::new(InMemoryCredentialVault::new());

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let daemon_handle = tokio::spawn(run_until(
        DaemonConfig {
            endpoint: endpoint.clone(),
            idle_grace: Duration::from_secs(30),
            incomplete_frame_timeout: Duration::from_secs(5),
            accept_workers: 4,
            data_dir: Some(tmp.0.clone()),
            vault: Some(vault.clone()),

            provider_registry: None,
            shutdown_grace: Duration::from_secs(30),
        },
        async move {
            let _ = shutdown_rx.await;
        },
    ));
    let typed = wait_ready(&endpoint, &tmp.0).await;
    let server_store = typed.server_store_identity().unwrap().to_owned();
    typed.close().await;

    // Raw RPC connection at protocol 1.2.
    let logon = current_logon_session().unwrap();
    let canon = canonical_store_dir(&tmp.0).unwrap();
    let pipe = pipe_name(&endpoint, logon.luid, &canon);
    let raw = auqaflow_platform::open_pipe_client(&pipe).unwrap();
    let mut conn = RpcConnection::new(raw, MAX_FRAME_BYTES, Duration::from_secs(3));
    let init: Value = conn
        .call(
            "initialize",
            Some(json!({"protocol_version": {"major": 1, "minor": 2}, "client_name": "raw-1.2"})),
        )
        .await
        .unwrap();
    assert_eq!(init["protocol_version"]["minor"], json!(2));

    // First import one profile via typed client.
    let mut typed = wait_ready(&endpoint, &tmp.0).await;
    let ip = import_params(&typed);
    typed.profile_import(ip).await.unwrap();

    // Absent expected_store_identity on all profile/credential methods -> structured error, never executed.
    let absent_cases = [
        ("profile.list", json!({"limit": 10})),
        (
            "profile.import",
            json!({"json": "{\"format\":\"auqaflow.profile/1\"}"}),
        ),
        (
            "profile.update",
            json!({"id": "pipe-prof", "model": "hacked"}),
        ),
        ("profile.delete", json!({"id": "pipe-prof"})),
        ("credential.clear", json!({"profile_id": "pipe-prof"})),
    ];
    for (method, params) in absent_cases {
        let err = conn.call::<Value>(method, Some(params)).await.unwrap_err();
        assert!(
            matches!(err, ClientError::Rpc(ref e) if e.code == INVALID_PARAMS || e.code == STORE_IDENTITY_MISMATCH),
            "{method} absent store identity must fail closed, got {err:?}"
        );
    }

    // Mismatched expected_store_identity on all 6 methods -> -32007 STORE_IDENTITY_MISMATCH.
    let wrong = "winfs-wrong-store-identity-0000";
    let mismatch_cases = [
        (
            "profile.list",
            json!({"limit": 10, "expected_store_identity": wrong}),
        ),
        (
            "profile.import",
            json!({"json": "{\"format\":\"auqaflow.profile/1\"}", "expected_store_identity": wrong}),
        ),
        (
            "profile.update",
            json!({"id": "pipe-prof", "model": "hacked", "expected_store_identity": wrong}),
        ),
        (
            "profile.delete",
            json!({"id": "pipe-prof", "expected_store_identity": wrong}),
        ),
        (
            "credential.clear",
            json!({"profile_id": "pipe-prof", "expected_store_identity": wrong}),
        ),
    ];
    for (method, params) in mismatch_cases {
        let err = conn.call::<Value>(method, Some(params)).await.unwrap_err();
        assert!(
            matches!(err, ClientError::Rpc(ref e) if e.code == STORE_IDENTITY_MISMATCH),
            "{method} mismatched store identity must return -32007, got {err:?}"
        );
    }
    let cred_set_wrong = conn
        .call::<Value>(
            "credential.set",
            Some(json!({
                "profile_id": "pipe-prof",
                "secret": "sk-secret-should-never-land",
                "expected_store_identity": wrong,
                "expected_base_url": "https://api.example.com/v1",
                "expected_revision": "stale"
            })),
        )
        .await
        .unwrap_err();
    assert!(matches!(cred_set_wrong, ClientError::Rpc(ref e) if e.code == STORE_IDENTITY_MISMATCH));

    // Absent expected_revision / expected_base_url on credential.set -> fails before service.
    let missing_rev = conn
        .call::<Value>(
            "credential.set",
            Some(json!({
                "profile_id": "pipe-prof",
                "secret": "sk-secret-should-never-land",
                "expected_store_identity": server_store
            })),
        )
        .await
        .unwrap_err();
    assert!(matches!(missing_rev, ClientError::Rpc(ref e) if e.code == INVALID_PARAMS));

    let lp = list_params(&typed).await;
    let listed = typed.profile_list(lp).await.unwrap();
    assert_eq!(listed.profiles.len(), 1);
    assert_eq!(listed.profiles[0].model, "m1");
    assert!(!listed.profiles[0].credential_configured);
    assert_eq!(vault.entry_count(), 0);

    drop(conn);
    typed.close().await;
    let _ = shutdown_tx.send(());
    daemon_handle.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mismatched_handshake_blocks_all_client_profile_and_credential_methods() {
    let tmp = TempDir::new("mismatch-handshake");
    let endpoint = format!("aq004-mismatch-hs-{}", std::process::id());
    let canonical_data_dir = canonical_store_dir(&tmp.0).unwrap();
    let logon = current_logon_session().unwrap();
    let pipe = pipe_name(&endpoint, logon.luid, &canonical_data_dir);
    let security = PipeSecurity::for_logon_sid(&logon.logon_sid).unwrap();
    let server = create_pipe_server(&pipe, &security, true).unwrap();

    let seen_methods: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_clone = Arc::clone(&seen_methods);
    let server_task = tokio::spawn(async move {
        server.connect().await.unwrap();
        let mut stream = server;
        let mut decoder = FrameDecoder::new(MAX_FRAME_BYTES);
        let mut buf = vec![0u8; 8192];
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if tokio::time::Instant::now() > deadline {
                break;
            }
            let read =
                tokio::time::timeout(Duration::from_millis(500), stream.read(&mut buf)).await;
            let Ok(Ok(n)) = read else {
                break;
            };
            if n == 0 {
                break;
            }
            decoder.push(&buf[..n]).unwrap();
            while let Ok(Some(payload)) = decoder.next_frame() {
                let request = RpcRequest::parse(&payload).unwrap();
                seen_clone.lock().unwrap().push(request.method.clone());
                let response = if request.method == "initialize" {
                    RpcResponse::success(
                        Some(request.id.clone()),
                        json!({
                            "protocol_version": { "major": 1, "minor": 2 },
                            "daemon_version": "0.1.0",
                            "instance_id": "fake-peer-instance",
                            "process_id": std::process::id(),
                            "capabilities": ["health", "profile", "credential"],
                            "limits": { "max_frame_bytes": MAX_FRAME_BYTES, "incomplete_frame_timeout_ms": 5000 },
                            "store_identity": "winfs-deliberately-different-store"
                        }),
                    )
                } else {
                    RpcResponse::success(Some(request.id.clone()), json!({ "profiles": [] }))
                };
                let bytes = response.to_bytes().unwrap();
                let frame = encode_frame(&bytes, MAX_FRAME_BYTES).unwrap();
                if stream.write_all(&frame).await.is_err() {
                    return;
                }
            }
        }
        drop(stream);
    });

    let opts = ClientOptions {
        endpoint: endpoint.clone(),
        daemon_path: std::env::current_exe().unwrap(),
        startup_timeout: Duration::from_secs(5),
        request_timeout: Duration::from_secs(2),
        data_dir: Some(tmp.0.clone()),
        ..ClientOptions::default()
    };
    let mut client = DaemonClient::connect_existing(&opts).await.unwrap();
    assert!(!client.store_identity_verified());
    let intended_store = client.expected_store_identity().to_owned();

    let results = [
        client
            .profile_list(ProfileListParams {
                limit: Some(10),
                id: None,
                expected_store_identity: intended_store.clone(),
            })
            .await
            .map(|_| ()),
        client
            .profile_import(ProfileImportParams {
                json: "{}".to_owned(),
                on_duplicate: None,
                expected_store_identity: intended_store.clone(),
            })
            .await
            .map(|_| ()),
        client
            .profile_update(auqaflow_protocol::ProfileUpdateParams {
                id: "x".to_owned(),
                protocol: None,
                base_url: None,
                model: Some("m2".to_owned()),
                timeout_ms: None,
                capabilities: None,
                expected_store_identity: intended_store.clone(),
            })
            .await
            .map(|_| ()),
        client
            .profile_delete(auqaflow_protocol::ProfileDeleteParams {
                id: "x".to_owned(),
                expected_store_identity: intended_store.clone(),
            })
            .await
            .map(|_| ()),
        client
            .credential_set(CredentialSetParams {
                profile_id: "x".to_owned(),
                secret: "sk-secret-never-sent-to-mismatched-peer".to_owned(),
                expected_store_identity: intended_store.clone(),
                expected_base_url: "https://api.example.com".to_owned(),
                expected_revision: "r1".to_owned(),
            })
            .await
            .map(|_| ()),
        client
            .credential_clear(CredentialClearParams {
                profile_id: "x".to_owned(),
                expected_store_identity: intended_store,
            })
            .await
            .map(|_| ()),
    ];
    for r in results {
        assert!(
            matches!(r, Err(ClientError::StoreIdentityMismatch { .. })),
            "mismatched handshake must fail closed locally: {r:?}"
        );
    }

    client.close().await;
    let _ = server_task.await;
    let methods = seen_methods.lock().unwrap().clone();
    assert_eq!(
        methods,
        vec!["initialize".to_owned()],
        "only initialize reached peer; no profile/credential method sent"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interrupted_daemon_lifecycle_supervises_blocked_vault_write_before_store_release() {
    let tmp = TempDir::new("interrupted-vault-life");
    let endpoint = format!("aq004-life-{}", std::process::id());
    let inner = Arc::new(InMemoryCredentialVault::new());
    // Wrap so we can read inner count cleanly via Arc sharing.
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let entered = Arc::new(tokio::sync::Notify::new());
    struct SharedGate {
        inner: Arc<InMemoryCredentialVault>,
        entered: Arc<tokio::sync::Notify>,
        rx: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    }
    impl auqaflow_core::CredentialStore for SharedGate {
        fn set(
            &self,
            r: &auqaflow_core::CredentialRef,
            c: &auqaflow_core::Credential,
        ) -> Result<(), auqaflow_core::CredentialError> {
            self.entered.notify_one();
            let g = self
                .rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(20));
            if g.is_err() {
                return Err(auqaflow_core::CredentialError::new("gate timeout"));
            }
            self.inner.set(r, c)
        }
        fn resolve(
            &self,
            r: &auqaflow_core::CredentialRef,
        ) -> Result<Option<auqaflow_core::Credential>, auqaflow_core::CredentialError> {
            self.inner.resolve(r)
        }
        fn clear(
            &self,
            r: &auqaflow_core::CredentialRef,
        ) -> Result<(), auqaflow_core::CredentialError> {
            self.inner.clear(r)
        }
    }
    let vault = Arc::new(SharedGate {
        inner: inner.clone(),
        entered: Arc::clone(&entered),
        rx: std::sync::Mutex::new(release_rx),
    });

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_handle = tokio::spawn(run_until(
        DaemonConfig {
            endpoint: endpoint.clone(),
            idle_grace: Duration::from_secs(30),
            incomplete_frame_timeout: Duration::from_secs(5),
            accept_workers: 4,
            data_dir: Some(tmp.0.clone()),
            vault: Some(vault),

            provider_registry: None,
            shutdown_grace: Duration::from_secs(30),
        },
        async move {
            let _ = shutdown_rx.await;
        },
    ));

    let mut client = wait_ready(&endpoint, &tmp.0).await;
    let ip = import_params(&client);
    client.profile_import(ip).await.unwrap();
    let pinfo = first_profile(&mut client).await;

    let info_for_call = pinfo.clone();
    let client_task = tokio::spawn(async move {
        let key = client.expected_store_identity().to_owned();
        let res = client
            .credential_set(CredentialSetParams {
                profile_id: pinfo.id,
                secret: "sk-synthetic-interrupted-life-canary".to_owned(),
                expected_store_identity: key,
                expected_base_url: info_for_call.base_url,
                expected_revision: info_for_call.revision,
            })
            .await;
        let _ = client;
        res
    });

    timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("daemon vault write entered and blocked");

    // Trigger graceful shutdown while the blocking vault write is still gated.
    let _ = shutdown_tx.send(());
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        !server_handle.is_finished(),
        "daemon must not finish shutdown / release store while a vault write is still blocked"
    );

    // Abort client waiter (simulates disconnected/cancelled request) then release vault write gate.
    client_task.abort();
    let _ = client_task.await;
    release_tx.send(()).unwrap();

    let daemon_result = timeout(Duration::from_secs(20), server_handle)
        .await
        .expect("daemon finished after gate released and write reconciled")
        .unwrap();
    assert!(
        daemon_result.is_ok(),
        "daemon shutdown returned error: {daemon_result:?}"
    );

    // After supervised cleanup no uncommitted secret remains in vault, and store lock is released.
    assert_eq!(
        inner.entry_count(),
        0,
        "no uncommitted secret left in vault after interrupted shutdown"
    );

    let reopened = auqaflow_storage::SqliteStore::open(tmp.0.clone())
        .await
        .expect("store lock released after supervised shutdown");
    use auqaflow_core::RunStore as _;
    let row = reopened.get_profile("pipe-prof").await.unwrap().unwrap();
    assert!(
        row.credential_ref.is_none(),
        "cancelled/interrupted credential set did not commit binding"
    );
    reopened.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rpc_delete_reports_cleanup_pending_and_recovers_on_repeat() {
    let tmp = TempDir::new("rpc-delete-cleanup");
    let endpoint = format!("aq004-rpc-del-{}", std::process::id());
    let vault = Arc::new(InMemoryCredentialVault::new());

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server = tokio::spawn(run_until(
        DaemonConfig {
            endpoint: endpoint.clone(),
            idle_grace: Duration::from_secs(30),
            incomplete_frame_timeout: Duration::from_secs(5),
            accept_workers: 4,
            data_dir: Some(tmp.0.clone()),
            vault: Some(vault.clone()),

            provider_registry: None,
            shutdown_grace: Duration::from_secs(30),
        },
        async move {
            let _ = shutdown_rx.await;
        },
    ));
    let mut client = wait_ready(&endpoint, &tmp.0).await;
    let ip = import_params(&client);
    client.profile_import(ip).await.unwrap();
    let info = first_profile(&mut client).await;
    let key = client.expected_store_identity().to_owned();
    client
        .credential_set(CredentialSetParams {
            profile_id: info.id.clone(),
            secret: "sk-synthetic-rpc-del-canary".to_owned(),
            expected_store_identity: key.clone(),
            expected_base_url: info.base_url,
            expected_revision: info.revision,
        })
        .await
        .unwrap();

    vault.fail_clear(true);
    let d1 = client
        .profile_delete(auqaflow_protocol::ProfileDeleteParams {
            id: info.id.clone(),
            expected_store_identity: key.clone(),
        })
        .await
        .unwrap();
    assert!(d1.deleted);
    assert!(d1.credential_cleanup_pending && d1.pending_cleanup_count >= 1);
    assert_eq!(vault.entry_count(), 1);

    let d2 = client
        .profile_delete(auqaflow_protocol::ProfileDeleteParams {
            id: info.id.clone(),
            expected_store_identity: key.clone(),
        })
        .await
        .unwrap();
    assert!(!d2.deleted && d2.credential_cleanup_pending);

    vault.fail_clear(false);
    let d3 = client
        .profile_delete(auqaflow_protocol::ProfileDeleteParams {
            id: info.id.clone(),
            expected_store_identity: key,
        })
        .await
        .unwrap();
    assert!(!d3.deleted && !d3.credential_cleanup_pending && d3.pending_cleanup_count == 0);
    assert_eq!(vault.entry_count(), 0);

    client.close().await;
    let _ = shutdown_tx.send(());
    server.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_past_30s_keeps_store_lock_and_cleans_late_vault_write() {
    let tmp = TempDir::new("deadline-exceeded-life");
    let endpoint = format!("aq004-deadline-{}", std::process::id());
    let inner = Arc::new(InMemoryCredentialVault::new());
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let entered = Arc::new(tokio::sync::Notify::new());
    struct DeadlineGateVault {
        inner: Arc<InMemoryCredentialVault>,
        entered: Arc<tokio::sync::Notify>,
        rx: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    }
    impl auqaflow_core::CredentialStore for DeadlineGateVault {
        fn set(
            &self,
            r: &auqaflow_core::CredentialRef,
            c: &auqaflow_core::Credential,
        ) -> Result<(), auqaflow_core::CredentialError> {
            self.entered.notify_one();
            if self
                .rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(80))
                .is_err()
            {
                return Err(auqaflow_core::CredentialError::new("deadline gate timeout"));
            }
            self.inner.set(r, c)
        }
        fn resolve(
            &self,
            r: &auqaflow_core::CredentialRef,
        ) -> Result<Option<auqaflow_core::Credential>, auqaflow_core::CredentialError> {
            self.inner.resolve(r)
        }
        fn clear(
            &self,
            r: &auqaflow_core::CredentialRef,
        ) -> Result<(), auqaflow_core::CredentialError> {
            self.inner.clear(r)
        }
    }
    let vault = Arc::new(DeadlineGateVault {
        inner: inner.clone(),
        entered: Arc::clone(&entered),
        rx: std::sync::Mutex::new(release_rx),
    });

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_handle = tokio::spawn(run_until(
        DaemonConfig {
            endpoint: endpoint.clone(),
            idle_grace: Duration::from_secs(30),
            incomplete_frame_timeout: Duration::from_secs(5),
            accept_workers: 4,
            data_dir: Some(tmp.0.clone()),
            vault: Some(vault),

            provider_registry: None,
            shutdown_grace: Duration::from_secs(30),
        },
        async move {
            let _ = shutdown_rx.await;
        },
    ));

    let mut client = wait_ready(&endpoint, &tmp.0).await;
    let ip = import_params(&client);
    client.profile_import(ip).await.unwrap();
    let info = first_profile(&mut client).await;
    let key = client.expected_store_identity().to_owned();
    let client_task = tokio::spawn(async move {
        let res = client
            .credential_set(CredentialSetParams {
                profile_id: info.id,
                secret: "sk-synthetic-deadline-exceeded-canary".to_owned(),
                expected_store_identity: key,
                expected_base_url: info.base_url,
                expected_revision: info.revision,
            })
            .await;
        (client, res)
    });

    timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("vault write gated");
    let shutdown_start = tokio::time::Instant::now();
    let _ = shutdown_tx.send(());

    // Give inner worker time to enter drain path, then verify store lock held and run_until pending.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !server_handle.is_finished(),
        "run_until still draining shortly after shutdown"
    );

    // Hold the gate beyond the legacy 30-second drain deadline; ownership must never be released.
    let elapsed = shutdown_start.elapsed();
    let target_hold = Duration::from_millis(31_000);
    if target_hold > elapsed {
        tokio::time::sleep(target_hold - elapsed).await;
    }
    assert!(
        !server_handle.is_finished(),
        "run_until must not return past a 30s threshold while credential vault write is still blocked"
    );

    // A second supervisor cannot open the store (lock retained) and therefore cannot erase journal refs.
    match auqaflow_storage::SqliteStore::open(tmp.0.clone()).await {
        Ok(other_store) => {
            let _ = other_store.shutdown().await;
            panic!(
                "second SqliteStore must NOT acquire store lock while old vault write still blocked"
            );
        }
        Err(auqaflow_core::StorageError::StoreLocked) => {}
        Err(other) => panic!("expected StoreLocked while old store still draining, got {other}"),
    }

    // Second supervisor could not open store, so the active journal row is untouched.

    // Release gate: supervised worker finishes write, cleans uncommitted secret, then run_until closes store.
    release_tx.send(()).unwrap();
    let daemon_out = timeout(Duration::from_secs(20), server_handle)
        .await
        .expect("run_until completed after gate release")
        .expect("run_until task did not panic");
    assert!(
        daemon_out.is_ok(),
        "run_until returned error after clean drain: {daemon_out:?}"
    );
    let _ = timeout(Duration::from_secs(5), client_task).await;
    assert_eq!(
        inner.entry_count(),
        0,
        "late vault write secret removed before store released"
    );

    let reopened_arc = Arc::new(
        auqaflow_storage::SqliteStore::open(tmp.0.clone())
            .await
            .unwrap(),
    );
    let svc_new = auqaflow_application::ProfileService::new(
        reopened_arc.clone(),
        inner.clone(),
        auqaflow_platform::store_identity(&auqaflow_platform::canonical_store_dir(&tmp.0).unwrap())
            .unwrap(),
    );
    assert_eq!(svc_new.retry_vault_cleanup().await.unwrap(), 0);
    assert_eq!(
        inner.entry_count(),
        0,
        "subsequent recovery leaves zero unreferenced secrets"
    );
    let rows = svc_new.list_profiles(None).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert!(
        !rows[0].credential_configured,
        "cancelled write never bound a credential"
    );
    reopened_arc.shutdown().await.unwrap();
}
