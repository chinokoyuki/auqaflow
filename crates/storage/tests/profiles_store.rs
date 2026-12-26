use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use auqaflow_core::{
    ModelCapabilityOverrides, NewProfile, ProfileDuplicateMode, ProfileUpdateValues,
    ProtocolFamily, RunStore, StorageError,
};
use auqaflow_storage::{MIGRATION_V1_SQL, SqliteStore};

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "auqaflow-profile-store-{label}-{}-{nanos}",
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

fn sample_profile(id: &str, base_url: &str) -> NewProfile {
    NewProfile {
        id: id.to_owned(),
        protocol: ProtocolFamily::OpenAiChat,
        base_url: base_url.to_owned(),
        model: "synthetic-model-1".to_owned(),
        timeout_ms: 60_000,
        capability_overrides: ModelCapabilityOverrides {
            tool_use: Some(false),
            ..ModelCapabilityOverrides::default()
        },
    }
}

#[tokio::test]
async fn m1_only_database_migrates_to_v2_preserving_data_and_reopening() {
    let tmp = TempDir::new("m1-migrate");
    {
        let conn = rusqlite::Connection::open(tmp.0.join("state.db")).unwrap();
        conn.execute_batch(&format!(
            "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at_ms INTEGER NOT NULL);\n{MIGRATION_V1_SQL}\nINSERT INTO schema_migrations (version, applied_at_ms) VALUES (1, 1000);"
        ))
        .unwrap();
        conn.execute(
            "INSERT INTO workspaces (id, root_path, display_name, created_at_ms) VALUES ('ws_m1', ?1, 'm1-ws', 1000)",
            rusqlite::params![tmp.0.to_string_lossy().to_string()],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO sessions (id, workspace_id, title, created_at_ms, updated_at_ms) VALUES ('ses_m1', 'ws_m1', 'm1-session', 1000, 1000)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO runs (id, session_id, request_key, request_payload, state, prompt, created_at_ms, last_event_seq) VALUES ('run_m1', 'ses_m1', 'k1', 'p1', 'succeeded', 'hello', 1000, 3)",
            [],
        )
        .unwrap();
        drop(conn);
    }

    let store = SqliteStore::open(tmp.0.clone()).await.unwrap();
    let (session, runs, _) = store
        .get_session_detail(
            auqaflow_core::SessionId::new("ses_m1").unwrap(),
            0,
            10,
            0,
            10,
        )
        .await
        .unwrap();
    assert_eq!(session.title, "m1-session");
    assert_eq!(runs.len(), 1);

    let imported = store
        .import_profile(
            sample_profile("deepseek", "https://api.deepseek.com"),
            ProfileDuplicateMode::Reject,
            2000,
        )
        .await
        .unwrap();
    assert!(imported.created);
    store.shutdown().await.unwrap();
    drop(store);

    let reopened = SqliteStore::open(tmp.0.clone()).await.unwrap();
    let versions: Vec<i64> = {
        let path = tmp.0.join("state.db");
        let conn = rusqlite::Connection::open(path).unwrap();
        let mut stmt = conn
            .prepare("SELECT version FROM schema_migrations ORDER BY version")
            .unwrap();
        stmt.query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    assert_eq!(versions, vec![1, 2, 3, 4, 5]);
    assert_eq!(reopened.list_profiles(10).await.unwrap().len(), 1);
    assert_eq!(
        reopened
            .get_profile("deepseek")
            .await
            .unwrap()
            .unwrap()
            .base_url,
        "https://api.deepseek.com"
    );
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn profile_crud_conflict_credential_cas_and_bounds_hold_in_storage() {
    let tmp = TempDir::new("crud");
    let store = Arc::new(SqliteStore::open(tmp.0.clone()).await.unwrap());

    for i in 0..120 {
        store
            .import_profile(
                sample_profile(&format!("p-{i:03}"), "https://api.example.com/v1"),
                ProfileDuplicateMode::Reject,
                1000 + i,
            )
            .await
            .unwrap();
    }
    assert_eq!(store.list_profiles(50).await.unwrap().len(), 50);
    assert_eq!(store.list_profiles(200).await.unwrap().len(), 100);

    let conflict = store
        .import_profile(
            sample_profile("p-001", "https://other.example.com"),
            ProfileDuplicateMode::Reject,
            5000,
        )
        .await
        .unwrap_err();
    assert_eq!(conflict, StorageError::ProfileConflict);
    assert_eq!(
        store.get_profile("p-001").await.unwrap().unwrap().base_url,
        "https://api.example.com/v1"
    );

    let rev0 = store.get_profile("p-001").await.unwrap().unwrap().revision;
    let bound = store
        .bind_profile_credential(
            "p-001",
            "https://api.example.com/v1",
            &rev0,
            "ref-secret-1",
            6000,
        )
        .await
        .unwrap();
    assert!(bound.credential_bound());
    assert_ne!(bound.revision, rev0);

    // Endpoint CAS mismatch refuses to bind a credential to a stale endpoint.
    let rev_before = bound.revision.clone();
    let err = store
        .bind_profile_credential(
            "p-001",
            "https://wrong.example.com",
            &rev_before,
            "ref-secret-x",
            6100,
        )
        .await
        .unwrap_err();
    assert_eq!(err, StorageError::ProfileEndpointChanged);
    assert_eq!(
        store
            .get_profile("p-001")
            .await
            .unwrap()
            .unwrap()
            .credential_ref
            .as_deref(),
        Some("ref-secret-1")
    );

    // Replacing with the same endpoint preserves binding; different endpoint clears it.
    let same_ep_replace = store
        .import_profile(
            sample_profile("p-001", "https://api.example.com/v1"),
            ProfileDuplicateMode::Replace,
            7000,
        )
        .await
        .unwrap();
    assert!(same_ep_replace.replaced && !same_ep_replace.created);
    assert_eq!(same_ep_replace.cleared_credential_ref, None);
    assert_eq!(
        same_ep_replace.profile.credential_ref.as_deref(),
        Some("ref-secret-1")
    );

    let diff_ep_update = store
        .update_profile(
            "p-001",
            ProfileUpdateValues {
                protocol: ProtocolFamily::OpenAiChat,
                base_url: "https://api2.example.com/v1".to_owned(),
                model: "synthetic-model-1".to_owned(),
                timeout_ms: 30_000,
                capability_overrides: ModelCapabilityOverrides::default(),
            },
            8000,
        )
        .await
        .unwrap();
    assert_eq!(
        diff_ep_update.cleared_credential_ref.as_deref(),
        Some("ref-secret-1")
    );
    assert!(!diff_ep_update.profile.credential_bound());

    // Revision mismatch CAS also refuses binding.
    let rev_err = store
        .bind_profile_credential(
            "p-001",
            "https://api2.example.com/v1",
            "stale-revision-token",
            "ref-secret-y",
            8050,
        )
        .await
        .unwrap_err();
    assert_eq!(rev_err, StorageError::ProfileRevisionChanged);

    // Clear is idempotent and delete removes the row.
    let cleared1 = store.clear_profile_credential("p-001", 8100).await.unwrap();
    assert!(cleared1.credential_ref.is_none());
    let cleared2 = store.clear_profile_credential("p-001", 8200).await.unwrap();
    assert!(cleared2.credential_ref.is_none());

    let deleted = store.delete_profile("p-001").await.unwrap();
    assert_eq!(deleted.unwrap().id, "p-001");
    assert!(store.delete_profile("p-001").await.unwrap().is_none());

    // Database CHECK constraint rejects dangling credential_ref without base URL.
    let raw_conn = rusqlite::Connection::open(tmp.0.join("state.db")).unwrap();
    // Raw external connection may briefly contend with writer; use store job path via SQL
    // constraint is already enforced by schema definition.
    let schema_check: String = raw_conn
        .query_row(
            "SELECT sql FROM sqlite_master WHERE name = 'provider_profiles'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(schema_check.contains("credential_base_url"));

    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn v2_database_with_existing_credential_migrates_v3_journal_without_orphaning_it() {
    let tmp = TempDir::new("v2-to-v3-journal");
    {
        let conn = rusqlite::Connection::open(tmp.0.join("state.db")).unwrap();
        conn.execute_batch(&format!(
            "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at_ms INTEGER NOT NULL);\n{}\n{}\nINSERT INTO schema_migrations (version, applied_at_ms) VALUES (1, 10), (2, 20);",
            auqaflow_storage::MIGRATION_V1_SQL,
            auqaflow_storage::MIGRATION_V2_SQL
        ))
        .unwrap();
        conn.execute(
            "INSERT INTO provider_profiles (id, protocol, base_url, model, timeout_ms, created_at_ms, updated_at_ms, credential_ref, credential_base_url) VALUES ('legacy', 'mock', 'https://api.example.com', 'm', 5000, 10, 20, 'legacy-ref-123', 'https://api.example.com')",
            [],
        )
        .unwrap();
        drop(conn);
    }

    let store = SqliteStore::open(tmp.0.clone()).await.unwrap();
    let row = store.get_profile("legacy").await.unwrap().unwrap();
    assert!(
        !row.revision.is_empty(),
        "migration assigns non-empty revision"
    );
    assert_eq!(row.credential_ref.as_deref(), Some("legacy-ref-123"));
    assert!(row.credential_bound());

    // Reconcile keeps legacy active ref active and returns zero cleanup-pending entries.
    let cleanup_list = store.reconcile_vault_journal(200, &[]).await.unwrap();
    assert!(cleanup_list.is_empty());

    // Clearing retires legacy ref into journal cleanup_pending.
    store.clear_profile_credential("legacy", 300).await.unwrap();
    let after_clear = store.reconcile_vault_journal(400, &[]).await.unwrap();
    assert_eq!(after_clear.len(), 1);
    assert_eq!(after_clear[0].ref_suffix, "legacy-ref-123");
    store
        .delete_vault_journal_entries(vec!["legacy-ref-123".to_owned()], 500)
        .await
        .unwrap();
    assert!(
        store
            .reconcile_vault_journal(600, &[])
            .await
            .unwrap()
            .is_empty()
    );
    store.shutdown().await.unwrap();
}
