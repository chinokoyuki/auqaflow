use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use auqaflow_application::{
    InMemoryCredentialVault, ProfileService, ProfileUpdatePatch, ServiceError, vault_target_for,
};
use auqaflow_core::{
    Credential, CredentialError, CredentialRef, CredentialStore, ProfileDuplicateMode,
    ProtocolFamily, RunStore,
};
use auqaflow_storage::SqliteStore;
use tokio::time::timeout;

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "auqaflow-profile-svc-{label}-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Ctx {
    tmp: TempDir,
    store: Arc<SqliteStore>,
    vault: Arc<InMemoryCredentialVault>,
    service: Arc<ProfileService<SqliteStore>>,
    store_key: String,
}

async fn setup(label: &str) -> Ctx {
    let tmp = TempDir::new(label);
    let dir = tmp.0.join("data");
    let store = Arc::new(SqliteStore::open(dir.clone()).await.unwrap());
    let store_key = format!(
        "test-store-{}",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    );
    let vault = Arc::new(InMemoryCredentialVault::new());
    let service = Arc::new(ProfileService::new(
        Arc::clone(&store),
        vault.clone(),
        store_key.clone(),
    ));
    Ctx {
        tmp,
        store,
        vault,
        service,
        store_key,
    }
}

fn doc(id: &str, base_url: &str) -> String {
    format!(
        r#"{{"format":"auqaflow.profile/1","id":"{id}","protocol":"openai-chat","base_url":"{base_url}","model":"manual-model","timeout_ms":60000}}"#
    )
}

const CANARY: &str = "sk-synthetic-aq004-profile-canary-91ab23cd";

async fn current_secret(service: &ProfileService<SqliteStore>, id: &str) -> Option<String> {
    let binding = service.acquire_bound_profile(id).await.unwrap();
    binding.credential().map(|c| c.expose_secret().to_owned())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn import_validation_rejects_unknown_embedded_keys_bad_format_and_urls_without_echo() {
    let ctx = setup("import-invalid").await;
    let canary = "sk-canary-must-not-echo-00112233";

    let bad_docs = vec![
        r#"{"format":"auqaflow.profile/2","id":"a","protocol":"mock","base_url":"https://api.example.com","model":"m","timeout_ms":100}"#.to_owned(),
        r#"{"format":"auqaflow.profile/1","id":"a","protocol":"openai-chat","base_url":"https://api.example.com","model":"m","timeout_ms":100,"api_key":"sk-canary-must-not-echo-00112233"}"#.to_owned(),
        format!(r#"{{"format":"auqaflow.profile/1","id":"a","protocol":"openai-chat","base_url":"https://api.example.com","model":"m","timeout_ms":100,"credential_ref":"vault://x","extra_{canary}":1}}"#),
        r#"{"format":"auqaflow.profile/1","id":"a","protocol":"openai-chat","base_url":"https://api.example.com","model":"m","timeout_ms":100,"unknown_field":true}"#.to_owned(),
        r#"{"format":"auqaflow.profile/1","id":"a","protocol":"unknown-wire","base_url":"https://api.example.com","model":"m","timeout_ms":100}"#.to_owned(),
        doc("has space", "https://api.example.com"),
        doc("ok2", "http://external.example.com/v1"),
        doc("ok3", "https://user:pass@example.com"),
        doc("ok4", "https://api.example.com/?key=1"),
        doc("badtimeout", "https://api.example.com").replace("60000", "0"),
        doc("badtimeout2", "https://api.example.com").replace("60000", "99999999"),
        format!("{{\"format\":\"auqaflow.profile/1\",\"id\":\"{canary}\""),
        "[]".to_owned(),
    ];

    for (i, raw) in bad_docs.into_iter().enumerate() {
        let err = ctx
            .service
            .import_json(&raw, ProfileDuplicateMode::Reject)
            .await
            .unwrap_err();
        let text = format!("{err:?} {err}");
        assert!(!text.contains(canary), "case {i} leaked canary: {text}");
    }
    assert!(ctx.service.list_profiles(None).await.unwrap().is_empty());

    let imported = ctx
        .service
        .import_json(
            &doc("personal", "HTTPS://API.DeepSeek.COM:443/"),
            ProfileDuplicateMode::Reject,
        )
        .await
        .unwrap();
    assert!(imported.created && !imported.replaced);
    assert_eq!(imported.profile.base_url, "https://api.deepseek.com");
    assert_eq!(imported.profile.protocol, ProtocolFamily::OpenAiChat);
    assert!(!imported.profile.adapter_implemented);
    assert!(!imported.profile.credential_configured);

    ctx.store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stale_snapshot_and_revisions_cannot_pair_with_wrong_endpoint_or_generation() {
    let ctx = setup("snapshot-pairing").await;
    let view_a = ctx
        .service
        .import_json(
            &doc("p", "https://api.a.example.com/v1"),
            ProfileDuplicateMode::Reject,
        )
        .await
        .unwrap()
        .profile;
    ctx.service.set_credential("p", "secret-A").await.unwrap();

    let snap_a = ctx.service.validated_snapshot("p").await.unwrap();
    let pair_a = ctx
        .service
        .resolve_snapshot_credential(&snap_a)
        .await
        .unwrap();
    assert_eq!(pair_a.snapshot().base_url(), "https://api.a.example.com/v1");
    assert_eq!(
        pair_a.credential().map(|c| c.expose_secret()),
        Some("secret-A")
    );

    // Change to endpoint B and set secret B -> old snapshot A must not resolve B's credential.
    ctx.service
        .update_profile(
            "p",
            ProfileUpdatePatch {
                base_url: Some("https://api.b.example.com/v1".to_owned()),
                ..ProfileUpdatePatch::default()
            },
        )
        .await
        .unwrap();
    ctx.service.set_credential("p", "secret-B").await.unwrap();

    let stale_err = ctx
        .service
        .resolve_snapshot_credential(&snap_a)
        .await
        .expect_err("stale snapshot A must be rejected after endpoint B");
    assert!(matches!(stale_err, ServiceError::Conflict(_)));

    // A -> B -> A: same URL spelling again, still stale revision token.
    ctx.service
        .update_profile(
            "p",
            ProfileUpdatePatch {
                base_url: Some("https://api.a.example.com/v1".to_owned()),
                ..ProfileUpdatePatch::default()
            },
        )
        .await
        .unwrap();
    assert!(
        ctx.service
            .resolve_snapshot_credential(&snap_a)
            .await
            .is_err()
    );

    // Precondition validated BEFORE vault write on A->B->A stale revision and stale base_url.
    let current = ctx
        .service
        .list_profiles(None)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let set_calls_before = ctx.vault.set_call_count();
    let conflict = ctx
        .service
        .set_credential_checked("p", CANARY, &view_a.base_url, &view_a.revision)
        .await
        .unwrap_err();
    assert!(matches!(conflict, ServiceError::Conflict(_)));
    assert_eq!(
        ctx.vault.set_call_count(),
        set_calls_before,
        "stale precondition must fail before any vault write"
    );

    // Concurrent edit between display and set: precondition fails even with fresh secret.
    let concurrent_conflict = ctx
        .service
        .set_credential_checked(
            "p",
            CANARY,
            "https://api.other.example.com",
            &current.revision,
        )
        .await
        .unwrap_err();
    assert!(matches!(concurrent_conflict, ServiceError::Conflict(_)));
    assert_eq!(ctx.vault.set_call_count(), set_calls_before);

    // Delete/recreate same ID invalidates previous snapshot and credential preconditions.
    let snap_b = ctx.service.validated_snapshot("p").await.unwrap();
    ctx.service.delete_profile("p").await.unwrap();
    ctx.service
        .import_json(
            &doc("p", "https://api.a.example.com/v1"),
            ProfileDuplicateMode::Reject,
        )
        .await
        .unwrap();
    assert!(
        ctx.service
            .resolve_snapshot_credential(&snap_b)
            .await
            .is_err()
    );
    let recreate_err = ctx
        .service
        .set_credential_checked("p", CANARY, &current.base_url, &current.revision)
        .await
        .unwrap_err();
    assert!(matches!(recreate_err, ServiceError::Conflict(_)));
    assert!(current_secret(&ctx.service, "p").await.is_none());

    ctx.store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clear_retry_after_vault_recovers_removes_old_entry_and_reports_pending() {
    let ctx = setup("clear-retry").await;
    ctx.service
        .import_json(
            &doc("p1", "https://api.one.example.com/v1"),
            ProfileDuplicateMode::Reject,
        )
        .await
        .unwrap();
    ctx.service.set_credential("p1", CANARY).await.unwrap();
    assert_eq!(ctx.vault.entry_count(), 1);

    ctx.vault.fail_clear(true);
    let first_clear = ctx.service.clear_credential("p1").await.unwrap();
    assert!(!first_clear.credential_configured);
    assert!(
        first_clear.credential_cleanup_pending,
        "pending cleanup must be reported accurately while vault delete fails"
    );
    assert_eq!(ctx.vault.entry_count(), 1);
    assert!(current_secret(&ctx.service, "p1").await.is_none());

    // Recover vault and repeat clear -> durable journal removes old entry now.
    ctx.vault.fail_clear(false);
    let second_clear = ctx.service.clear_credential("p1").await.unwrap();
    assert!(!second_clear.credential_configured);
    assert!(!second_clear.credential_cleanup_pending);
    assert_eq!(
        ctx.vault.entry_count(),
        0,
        "old vault entry must be removed after retry on recovered vault"
    );
    assert_eq!(
        ctx.service.retry_vault_cleanup().await.unwrap(),
        0,
        "journal has zero remaining cleanup-pending rows"
    );

    // Endpoint change also uses durable cleanup journal when vault delete fails.
    ctx.service.set_credential("p1", CANARY).await.unwrap();
    ctx.vault.fail_clear(true);
    let upd = ctx
        .service
        .update_profile(
            "p1",
            ProfileUpdatePatch {
                base_url: Some("https://api.two.example.com".to_owned()),
                ..ProfileUpdatePatch::default()
            },
        )
        .await
        .unwrap();
    assert!(!upd.credential_configured && upd.credential_cleanup_pending);
    ctx.vault.fail_clear(false);
    assert_eq!(ctx.service.retry_vault_cleanup().await.unwrap(), 0);
    assert_eq!(ctx.vault.entry_count(), 0);

    // Delete with vault clear failure -> recover -> retry cleanup -> old entry removed,
    // and recreating same ID never resolves stale secret.
    ctx.service
        .set_credential("p1", "delete-canary-secret")
        .await
        .unwrap();
    ctx.vault.fail_clear(true);
    ctx.service.delete_profile("p1").await.unwrap();
    ctx.vault.fail_clear(false);
    assert_eq!(ctx.service.retry_vault_cleanup().await.unwrap(), 0);
    assert_eq!(ctx.vault.entry_count(), 0);
    ctx.service
        .import_json(
            &doc("p1", "https://api.two.example.com"),
            ProfileDuplicateMode::Reject,
        )
        .await
        .unwrap();
    assert!(current_secret(&ctx.service, "p1").await.is_none());

    ctx.store.shutdown().await.unwrap();
}

struct GatedCallVault {
    inner: Arc<InMemoryCredentialVault>,
    target_call: usize,
    attempts: std::sync::atomic::AtomicUsize,
    entered_tx: Arc<tokio::sync::Notify>,
    release_rx: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
}

type GateHandle = (
    Arc<GatedCallVault>,
    std::sync::mpsc::Sender<()>,
    Arc<tokio::sync::Notify>,
);

fn make_gated_vault(inner: Arc<InMemoryCredentialVault>, target_call: usize) -> GateHandle {
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let entered = Arc::new(tokio::sync::Notify::new());
    (
        Arc::new(GatedCallVault {
            inner,
            target_call,
            attempts: std::sync::atomic::AtomicUsize::new(0),
            entered_tx: Arc::clone(&entered),
            release_rx: std::sync::Mutex::new(release_rx),
        }),
        release_tx,
        entered,
    )
}

impl CredentialStore for GatedCallVault {
    fn set(
        &self,
        reference: &CredentialRef,
        credential: &Credential,
    ) -> Result<(), CredentialError> {
        let attempt = self
            .attempts
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1;
        if attempt == self.target_call {
            self.entered_tx.notify_one();
            let rx = self.release_rx.lock().unwrap();
            if rx.recv_timeout(Duration::from_secs(20)).is_err() {
                return Err(CredentialError::new("test gate timeout"));
            }
        }
        self.inner.set(reference, credential)
    }

    fn resolve(&self, reference: &CredentialRef) -> Result<Option<Credential>, CredentialError> {
        self.inner.resolve(reference)
    }

    fn clear(&self, reference: &CredentialRef) -> Result<(), CredentialError> {
        self.inner.clear(reference)
    }
}

async fn open_external_lock(db_path: PathBuf) -> rusqlite::Connection {
    tokio::task::spawn_blocking(move || {
        let conn = rusqlite::Connection::open(db_path).unwrap();
        conn.busy_timeout(Duration::from_secs(2)).unwrap();
        conn.execute_batch("BEGIN IMMEDIATE;").unwrap();
        conn
    })
    .await
    .unwrap()
}

async fn release_external_lock(conn: rusqlite::Connection) {
    tokio::task::spawn_blocking(move || {
        conn.execute_batch("COMMIT;").unwrap();
        drop(conn);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn db_bind_failure_reaches_second_vault_write_and_removes_orphan_after_recovery() {
    let tmp = TempDir::new("bind-fail-gated-v2");
    let dir = tmp.0.join("data");
    let store = Arc::new(SqliteStore::open(dir.clone()).await.unwrap());
    let inner_vault = Arc::new(InMemoryCredentialVault::new());
    let (vault, release_tx, entered) = make_gated_vault(inner_vault.clone(), 2);
    let service = Arc::new(ProfileService::new(
        store.clone(),
        vault,
        format!("store-key-bind-{}", std::process::id()),
    ));
    service
        .import_json(
            &doc("pf", "https://api.example.com/v1"),
            ProfileDuplicateMode::Reject,
        )
        .await
        .unwrap();
    let first = service
        .set_credential("pf", "old-secret-before-bind-fail")
        .await
        .unwrap();
    assert_eq!(inner_vault.set_call_count(), 1);

    let mut handle = tokio::spawn({
        let svc = Arc::clone(&service);
        let url = first.base_url.clone();
        let rev = first.revision.clone();
        async move { svc.set_credential_checked("pf", CANARY, &url, &rev).await }
    });

    // Gate on actual entry into SECOND vault write: pending_write journal row already committed.
    timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("second vault write entered");

    // External lock acquired AFTER pending journal committed and while fake write is gated.
    let db_path = dir.join("state.db");
    let lock_conn = open_external_lock(db_path).await;
    let pending_rows: i64 = lock_conn
        .query_row(
            "SELECT COUNT(*) FROM vault_ref_journal WHERE state = 'pending_write'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(
        pending_rows >= 1,
        "pending ref already persisted before bind lock"
    );

    // Let the second vault write succeed while external lock is held.
    release_tx.send(()).unwrap();

    // Keep external lock until bounded bind failure is observed.
    let outcome = timeout(Duration::from_secs(20), &mut handle).await;
    let joined = match outcome {
        Ok(j) => j.expect("set task did not panic"),
        Err(_) => {
            release_external_lock(lock_conn).await;
            panic!("bind failure was not observed within 20s under external lock");
        }
    };
    assert_eq!(
        inner_vault.set_call_count(),
        2,
        "the second vault write must have executed before bind failure"
    );
    assert!(
        matches!(joined, Err(ServiceError::Unavailable)),
        "expected Unavailable from DB bind busy timeout, got {joined:?}"
    );
    // Old binding in DB row untouched by failed replacement.
    let db_ref: Option<String> = lock_conn
        .query_row(
            "SELECT credential_ref FROM provider_profiles WHERE id = 'pf'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(
        db_ref.is_some(),
        "old binding pointer survived failed replacement"
    );
    release_external_lock(lock_conn).await;

    assert_eq!(
        current_secret(&service, "pf").await.as_deref(),
        Some("old-secret-before-bind-fail")
    );
    assert_eq!(service.retry_vault_cleanup().await.unwrap(), 0);
    assert_eq!(
        inner_vault.entry_count(),
        1,
        "failed replacement's orphan vault entry removed after recovery"
    );
    assert_eq!(inner_vault.set_call_count(), 2);
    store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pending_journal_write_failure_happens_before_any_vault_write() {
    let tmp = TempDir::new("journal-lock-before-vault");
    let dir = tmp.0.join("data");
    let store = Arc::new(SqliteStore::open(dir.clone()).await.unwrap());
    let vault = Arc::new(InMemoryCredentialVault::new());
    let service = Arc::new(ProfileService::new(
        store.clone(),
        vault.clone(),
        format!("store-key-journal-{}", std::process::id()),
    ));
    service
        .import_json(
            &doc("pf", "https://api.example.com/v1"),
            ProfileDuplicateMode::Reject,
        )
        .await
        .unwrap();
    let first = service.set_credential("pf", "old-binding").await.unwrap();
    assert_eq!(vault.set_call_count(), 1);

    let lock_conn = open_external_lock(dir.join("state.db")).await;
    let mut handle = tokio::spawn({
        let svc = Arc::clone(&service);
        async move {
            svc.set_credential_checked("pf", CANARY, &first.base_url, &first.revision)
                .await
        }
    });

    let outcome = timeout(Duration::from_secs(20), &mut handle).await;
    release_external_lock(lock_conn).await;
    let joined = outcome.expect("journal write failed within bound").unwrap();
    assert!(matches!(joined, Err(ServiceError::Unavailable)));
    assert_eq!(
        vault.set_call_count(),
        1,
        "pending journal failure must prevent vault.set from running"
    );
    assert_eq!(
        current_secret(&service, "pf").await.as_deref(),
        Some("old-binding")
    );
    assert_eq!(service.retry_vault_cleanup().await.unwrap(), 0);
    assert_eq!(vault.entry_count(), 1);
    store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_caller_during_gated_vault_write_keeps_cleanup_reference_and_removes_secret() {
    // Case A: initially unbound profile (matches reviewer reproduction directly).
    let ctx = setup("cancel-unbound").await;
    ctx.service
        .import_json(
            &doc("pf", "https://api.example.com/v1"),
            ProfileDuplicateMode::Reject,
        )
        .await
        .unwrap();
    let before = ctx
        .service
        .list_profiles(None)
        .await
        .unwrap()
        .pop()
        .unwrap();

    let (vault, release_tx, entered) = make_gated_vault(ctx.vault.clone(), 1);
    let store_key = ctx.store_key.clone();
    let gated_service = Arc::new(ProfileService::new(ctx.store.clone(), vault, store_key));

    let task_handle = tokio::spawn({
        let svc = Arc::clone(&gated_service);
        let url = before.base_url.clone();
        let rev = before.revision.clone();
        async move { svc.set_credential_checked("pf", CANARY, &url, &rev).await }
    });

    timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("vault set entered and blocked");
    // Ensure journal pending_write committed (inner worker inserts journal before vault.set).
    let db_path = ctx.tmp.0.join("data").join("state.db");
    let pending_before_abort: i64 = tokio::task::spawn_blocking(move || {
        let conn = rusqlite::Connection::open_with_flags(
            &db_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        conn.query_row(
            "SELECT COUNT(*) FROM vault_ref_journal WHERE state = 'pending_write'",
            [],
            |r| r.get(0),
        )
        .unwrap()
    })
    .await
    .unwrap();
    assert_eq!(pending_before_abort, 1);

    task_handle.abort();
    let _ = task_handle.await;

    // While blocking vault write is still gated, cleanup must return promptly and keep its journal ref.
    timeout(Duration::from_secs(3), gated_service.retry_vault_cleanup())
        .await
        .expect("cleanup did not block behind gated write")
        .unwrap();
    let db_path2 = ctx.tmp.0.join("data").join("state.db");
    let pending_after_cleanup: i64 = tokio::task::spawn_blocking(move || {
        let conn = rusqlite::Connection::open_with_flags(&db_path2, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        conn.query_row("SELECT COUNT(*) FROM vault_ref_journal WHERE state IN ('pending_write', 'cleanup_pending')", [], |r| r.get(0)).unwrap()
    })
    .await
    .unwrap();
    assert_eq!(
        pending_after_cleanup, 1,
        "in-flight write cleanup reference was not erased"
    );
    assert_eq!(ctx.vault.entry_count(), 0);

    // Release gate -> blocking write completes -> supervised inner worker cleans it up.
    release_tx.send(()).unwrap();
    assert_eq!(gated_service.retry_vault_cleanup().await.unwrap(), 0);
    assert_eq!(
        ctx.vault.entry_count(),
        0,
        "no unreferenced secret survives cancelled write"
    );
    let after = ctx.store.get_profile("pf").await.unwrap().unwrap();
    assert!(
        after.credential_ref.is_none() && after.revision == before.revision,
        "cancelled set did not commit binding"
    );
    ctx.store.shutdown().await.unwrap();

    // Case B: existing old binding preserved when replacement is cancelled mid-write.
    let ctx2 = setup("cancel-old-binding").await;
    ctx2.service
        .import_json(
            &doc("pf", "https://api.example.com/v1"),
            ProfileDuplicateMode::Reject,
        )
        .await
        .unwrap();
    ctx2.service
        .set_credential("pf", "original-old-secret")
        .await
        .unwrap();
    let cur = ctx2
        .service
        .list_profiles(None)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let (vault2, release2, entered2) = make_gated_vault(ctx2.vault.clone(), 1);
    let svc2 = Arc::new(ProfileService::new(
        ctx2.store.clone(),
        vault2,
        ctx2.store_key.clone(),
    ));

    let handle2 = tokio::spawn({
        let s = Arc::clone(&svc2);
        async move {
            s.set_credential_checked("pf", CANARY, &cur.base_url, &cur.revision)
                .await
        }
    });
    timeout(Duration::from_secs(5), entered2.notified())
        .await
        .unwrap();
    handle2.abort();
    let _ = handle2.await;
    let _ = svc2.retry_vault_cleanup().await.unwrap();
    release2.send(()).unwrap();
    assert_eq!(svc2.retry_vault_cleanup().await.unwrap(), 0);
    assert_eq!(ctx2.vault.entry_count(), 1);
    assert_eq!(
        current_secret(&svc2, "pf").await.as_deref(),
        Some("original-old-secret")
    );
    ctx2.store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delete_exposes_pending_cleanup_and_repeats_until_vault_recovers() {
    let ctx = setup("delete-cleanup-state").await;
    ctx.service
        .import_json(
            &doc("pd", "https://api.example.com/v1"),
            ProfileDuplicateMode::Reject,
        )
        .await
        .unwrap();
    ctx.service.set_credential("pd", CANARY).await.unwrap();

    ctx.vault.fail_clear(true);
    let d1 = ctx.service.delete_profile("pd").await.unwrap();
    assert!(d1.deleted);
    assert!(d1.credential_cleanup_pending && d1.pending_cleanup_count >= 1);
    assert_eq!(ctx.vault.entry_count(), 1);
    assert!(
        ctx.store.get_profile("pd").await.unwrap().is_none(),
        "profile row committed deleted"
    );

    // Repeat delete while vault still failing: reports not newly deleted + pending cleanup remains.
    let d2 = ctx.service.delete_profile("pd").await.unwrap();
    assert!(!d2.deleted);
    assert!(d2.credential_cleanup_pending);

    ctx.vault.fail_clear(false);
    let d3 = ctx.service.delete_profile("pd").await.unwrap();
    assert!(!d3.deleted);
    assert!(!d3.credential_cleanup_pending && d3.pending_cleanup_count == 0);
    assert_eq!(
        ctx.vault.entry_count(),
        0,
        "repeat delete removed pending vault entry after recovery"
    );
    ctx.store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_recovery_removes_crash_orphans_and_keeps_valid_old_binding() {
    let ctx = setup("restart-orphans").await;
    ctx.service
        .import_json(
            &doc("pf", "https://api.example.com/v1"),
            ProfileDuplicateMode::Reject,
        )
        .await
        .unwrap();
    ctx.service
        .set_credential("pf", "kept-old-secret")
        .await
        .unwrap();

    // Orphan A: vault entry + pending_write journal row, DB bind never committed (crash here).
    let orphan_ref = "crash-pending-ref-aaaa";
    ctx.store
        .record_vault_ref_pending_write("pf", orphan_ref, 1_000)
        .await
        .unwrap();
    let orphan_target = vault_target_for(&ctx.store_key, "pf", orphan_ref);
    ctx.vault
        .set(
            &CredentialRef::new(&orphan_target),
            &Credential::new(CANARY),
        )
        .unwrap();

    // Old active entry count is 1 + 1 orphan = 2 before simulated restart.
    assert_eq!(ctx.vault.entry_count(), 2);
    let Ctx {
        tmp,
        store,
        vault,
        service,
        store_key,
    } = ctx;
    store.shutdown().await.unwrap();
    drop(service);
    drop(store);

    // Restart with the same vault contents and fresh ProfileService (daemon startup path).
    let reopened = Arc::new(SqliteStore::open(tmp.0.join("data")).await.unwrap());
    let service2 = ProfileService::new(reopened.clone(), vault.clone(), store_key.clone());
    assert_eq!(service2.retry_vault_cleanup().await.unwrap(), 0);
    assert!(
        !vault.contains_target(&orphan_target),
        "crash orphan removed"
    );
    assert_eq!(vault.entry_count(), 1, "old active credential kept");
    assert_eq!(
        current_secret(&service2, "pf").await.as_deref(),
        Some("kept-old-secret")
    );

    // Crash after DB unbinding commit but before vault delete: call store directly then restart again.
    reopened
        .clear_profile_credential("pf", 2_000)
        .await
        .unwrap();
    assert_eq!(
        vault.entry_count(),
        1,
        "vault entry still present before cleanup"
    );
    reopened.shutdown().await.unwrap();
    drop(service2);
    drop(reopened);

    let reopened2 = Arc::new(SqliteStore::open(tmp.0.join("data")).await.unwrap());
    let service3 = ProfileService::new(reopened2.clone(), vault.clone(), store_key);
    assert_eq!(service3.retry_vault_cleanup().await.unwrap(), 0);
    assert_eq!(
        vault.entry_count(),
        0,
        "unbound old vault entry removed on restart"
    );
    assert!(current_secret(&service3, "pf").await.is_none());

    reopened2.shutdown().await.unwrap();
}
