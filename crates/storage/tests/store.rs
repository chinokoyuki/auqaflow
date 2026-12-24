use std::path::{Path, PathBuf};
use std::sync::Arc;

use auqaflow_core::{
    CreateRunParams, RunId, RunState, RunStore, SessionId, StorageError, WorkspaceId,
};
use auqaflow_storage::SqliteStore;

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "auqaflow-store-test-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn next_num() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(1);
    N.fetch_add(1, Ordering::Relaxed)
}

async fn seed_session(store: &SqliteStore) -> SessionId {
    let ws_dir = std::env::temp_dir().join(format!("ws-folder-{}", next_num()));
    let ws = store
        .open_workspace(ws_dir, "temp".to_owned(), 1000)
        .await
        .unwrap();
    let session_id = SessionId::new(format!("ses_{}", next_num())).unwrap();
    store
        .create_session(session_id.clone(), ws.id, "test session".to_owned(), 1010)
        .await
        .unwrap();
    session_id
}

fn run_params(session_id: &SessionId, key: &str, payload: &str, prompt: &str) -> CreateRunParams {
    CreateRunParams {
        run_id: RunId::new(format!("run_{}_{}", next_num(), std::process::id())).unwrap(),
        session_id: session_id.clone(),
        request_key: key.to_owned(),
        request_payload: payload.to_owned(),
        prompt: prompt.to_owned(),
        now_ms: 2000,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn migrations_reopen_and_foreign_keys_hold() {
    let tmp = TempDir::new("reopen");
    let store = SqliteStore::open(tmp.path().to_path_buf()).await.unwrap();
    let session_id = seed_session(&store).await;
    let record = store
        .start_run_record(run_params(&session_id, "k1", "p1", "hello"))
        .await
        .unwrap();
    assert!(record.created);
    assert_eq!(record.run.state, RunState::Queued);
    assert_eq!(record.run.last_event_seq, 1);

    let bad_ws = store
        .create_session(
            SessionId::new("ses_missing_ws").unwrap(),
            WorkspaceId::new("ws_does_not_exist").unwrap(),
            "x".to_owned(),
            2001,
        )
        .await;
    assert_eq!(bad_ws.unwrap_err(), StorageError::NotFound("workspace"));

    let bad_run = store
        .start_run_record(run_params(
            &SessionId::new("ses_missing_session").unwrap(),
            "kx",
            "px",
            "hi",
        ))
        .await;
    assert_eq!(bad_run.unwrap_err(), StorageError::NotFound("session"));

    store.shutdown().await.unwrap();

    let reopened = SqliteStore::open(tmp.path().to_path_buf()).await.unwrap();
    let (run, messages) = reopened
        .get_run_with_messages(record.run.id.clone(), 0, 100)
        .await
        .unwrap();
    assert_eq!(run, record.run);
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].content, "hello");
    let page = reopened
        .list_events_page(run.id, 0, 10, 256 * 1024)
        .await
        .unwrap();
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].seq, 1);
    assert_eq!(page.tail_seq, 1);
    reopened.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_idempotent_starts_create_one_run_and_conflict_is_rejected() {
    let tmp = TempDir::new("idem");
    let store = Arc::new(SqliteStore::open(tmp.path().to_path_buf()).await.unwrap());
    let session_id = seed_session(&store).await;

    let mut handles = Vec::new();
    for _ in 0..16 {
        let store = Arc::clone(&store);
        let session_id = session_id.clone();
        handles.push(tokio::spawn(async move {
            store
                .start_run_record(run_params(&session_id, "same-key", "payload-A", "hi"))
                .await
                .unwrap()
        }));
    }
    let mut created_count = 0;
    let mut runs = Vec::new();
    for handle in handles {
        let record = handle.await.unwrap();
        if record.created {
            created_count += 1;
        }
        runs.push(record.run);
    }
    assert_eq!(created_count, 1);
    let canonical_id = runs[0].id.clone();
    assert!(runs.iter().all(|run| run.id == canonical_id));

    let conflict = store
        .start_run_record(run_params(
            &session_id,
            "same-key",
            "payload-B",
            "different",
        ))
        .await;
    assert_eq!(conflict.unwrap_err(), StorageError::IdempotencyConflict);

    let (session, session_runs, messages) = store
        .get_session_detail(session_id.clone(), 0, 100, 0, 200)
        .await
        .unwrap();
    assert_eq!(session.id, session_id);
    assert_eq!(session_runs.len(), 1);
    assert_eq!(messages.len(), 1, "only one user prompt message persisted");

    let page = store
        .list_events_page(canonical_id, 0, 10, 256 * 1024)
        .await
        .unwrap();
    assert_eq!(page.events.len(), 1, "only one queued event persisted");
    store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_completion_races_have_single_terminal_event_and_gapless_seq() {
    let tmp = TempDir::new("race");
    let store = Arc::new(SqliteStore::open(tmp.path().to_path_buf()).await.unwrap());
    let session_id = seed_session(&store).await;

    for iteration in 0..20 {
        let record = store
            .start_run_record(run_params(
                &session_id,
                &format!("race-{iteration}"),
                "p",
                "hi",
            ))
            .await
            .unwrap();
        let run_id = record.run.id.clone();
        store.begin_run(run_id.clone(), 2010).await.unwrap();

        let s_cancel = Arc::clone(&store);
        let s_finish = Arc::clone(&store);
        let id_c = run_id.clone();
        let id_f = run_id.clone();
        let (cancel_res, finish_res) = tokio::join!(
            tokio::spawn(async move {
                s_cancel
                    .cancel_run(id_c, "cancelled".to_owned(), 2020)
                    .await
            }),
            tokio::spawn(
                async move { s_finish.complete_run(id_f, "answer".to_owned(), 2021).await }
            ),
        );
        cancel_res.unwrap().unwrap();
        let _ = finish_res.unwrap();

        let (final_run, _) = store
            .get_run_with_messages(run_id.clone(), 0, 100)
            .await
            .unwrap();
        let page = store
            .list_events_page(run_id.clone(), 0, 100, 256 * 1024)
            .await
            .unwrap();
        let seqs: Vec<u64> = page.events.iter().map(|e| e.seq).collect();
        let expected_seqs: Vec<u64> = (1..=final_run.last_event_seq).collect();
        assert_eq!(seqs, expected_seqs, "event sequence must be gapless from 1");

        let terminal_events: Vec<_> = page
            .events
            .iter()
            .filter(|e| e.state.is_terminal())
            .collect();
        assert_eq!(
            terminal_events.len(),
            1,
            "exactly one terminal event for state {:?}",
            final_run.state
        );
        assert_eq!(terminal_events[0].state, final_run.state);

        if final_run.state == RunState::Cancelled {
            assert!(final_run.result_text.is_none());
            assert!(final_run.finished_at_ms.is_some());
            assert!(
                store
                    .complete_run(run_id.clone(), "late".to_owned(), 2030)
                    .await
                    .unwrap()
                    .is_none()
            );
            let after_late = store
                .get_run_with_messages(run_id.clone(), 0, 100)
                .await
                .unwrap()
                .0;
            assert_eq!(after_late, final_run);
        } else {
            assert_eq!(final_run.state, RunState::Succeeded);
            assert_eq!(final_run.result_text.as_deref(), Some("answer"));
        }

        let cancel_again = store
            .cancel_run(run_id, "duplicate-cancel".to_owned(), 2040)
            .await
            .unwrap();
        assert_eq!(
            cancel_again, final_run,
            "cancel after terminal is monotonic"
        );
    }
    store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn page_bounds_cursors_and_store_lock_enforced() {
    let tmp = TempDir::new("pages");
    let store = SqliteStore::open(tmp.path().to_path_buf()).await.unwrap();
    let session_id = seed_session(&store).await;
    let run_id = store
        .start_run_record(run_params(&session_id, "pg", "p", "hi"))
        .await
        .unwrap()
        .run
        .id;

    let ahead = store
        .list_events_page(run_id.clone(), 99, 10, 256 * 1024)
        .await;
    assert_eq!(
        ahead.unwrap_err(),
        StorageError::InvalidCursor {
            cursor: 99,
            tail: 1
        }
    );

    store.shutdown().await.unwrap();

    // Two endpoints opening the same store path concurrently must not both own it.
    let owner = SqliteStore::open(tmp.path().to_path_buf()).await.unwrap();
    let second = SqliteStore::open(tmp.path().to_path_buf()).await;
    assert_eq!(second.unwrap_err(), StorageError::StoreLocked);

    owner
        .start_run_record(run_params(&session_id, "active", "p", "long"))
        .await
        .unwrap();
    let active_id = store_active_run(&owner, &session_id).await;
    owner.begin_run(active_id.clone(), 3000).await.unwrap();

    owner.shutdown().await.unwrap();

    let recovered_store = SqliteStore::open(tmp.path().to_path_buf()).await.unwrap();
    let recovered_count = recovered_store.recover_interrupted(4000).await.unwrap();
    assert_eq!(recovered_count, 2);
    let (queued_recovered, _) = recovered_store
        .get_run_with_messages(run_id.clone(), 0, 100)
        .await
        .unwrap();
    assert_eq!(queued_recovered.state, RunState::Interrupted);
    let (recovered_run, _) = recovered_store
        .get_run_with_messages(active_id.clone(), 0, 100)
        .await
        .unwrap();
    assert_eq!(recovered_run.state, RunState::Interrupted);
    assert_eq!(
        recovered_run.stop_reason.as_deref(),
        Some("interrupted_by_daemon_restart")
    );
    let page = recovered_store
        .list_events_page(active_id, 0, 100, 256 * 1024)
        .await
        .unwrap();
    assert_eq!(page.events.last().unwrap().kind.as_str(), "run.interrupted");

    // Bounded pages with byte limits never exceed limit and never lose events when paged.
    let mut cursor = 0u64;
    let mut seen = Vec::new();
    loop {
        let page = recovered_store
            .list_events_page(recovered_run.id.clone(), cursor, 1, 64 * 1024)
            .await
            .unwrap();
        assert!(page.events.len() <= 1);
        for e in page.events {
            seen.push(e.seq);
        }
        let next = page.next_cursor;
        let more = page.has_more;
        assert!(next >= cursor);
        cursor = next;
        if !more {
            break;
        }
    }
    let mut dedup = seen.clone();
    dedup.sort_unstable();
    dedup.dedup();
    assert_eq!(seen, dedup);
    assert_eq!(seen.first().copied(), Some(1));
    assert_eq!(seen.last().copied(), Some(recovered_run.last_event_seq));
    recovered_store.shutdown().await.unwrap();
}

async fn store_active_run(store: &SqliteStore, session_id: &SessionId) -> RunId {
    let (_, runs, _) = store
        .get_session_detail(session_id.clone(), 0, 100, 0, 200)
        .await
        .unwrap();
    runs.into_iter()
        .find(|r| r.request_key == "active")
        .unwrap()
        .id
}
