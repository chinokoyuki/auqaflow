use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use auqaflow_application::{RunService, ServiceError, StartRunInput};
use auqaflow_core::{RunState, SessionId, WorkspaceId};
use auqaflow_providers::MockProvider;
use auqaflow_storage::SqliteStore;

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "auqaflow-runservice-test-{label}-{}-{}",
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

async fn setup_service(
    label: &str,
) -> (
    TempDir,
    Arc<SqliteStore>,
    Arc<RunService<SqliteStore>>,
    WorkspaceId,
    SessionId,
) {
    let tmp = TempDir::new(label);
    let store = Arc::new(SqliteStore::open(tmp.path().join("store")).await.unwrap());
    let watch = store.commit_watch();
    let service = Arc::new(RunService::new(
        store.clone(),
        Arc::new(MockProvider::new()),
        watch,
    ));
    let ws_root = tmp.path().join("workspace root");
    std::fs::create_dir_all(&ws_root).unwrap();
    let ws = service.open_workspace(ws_root).await.unwrap();
    let session = service
        .create_session(ws.id.clone(), Some("demo".to_owned()))
        .await
        .unwrap();
    (tmp, store, service, ws.id, session.id)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mock_run_completes_through_application_and_is_idempotent() {
    let (_tmp, store, service, _ws_id, session_id) = setup_service("complete").await;

    let (run, created) = service
        .start_run(StartRunInput {
            session_id: session_id.clone(),
            request_key: "req-1".to_owned(),
            prompt: "Hello offline".to_owned(),
            steps: Some(3),
            step_delay_ms: Some(1),
        })
        .await
        .unwrap();
    assert!(created);
    let run_id = run.id.clone();

    let completed = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let (r, _) = service.get_run(run_id.clone()).await.unwrap();
            if r.state.is_terminal() {
                return r;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("run completed within 3s");
    assert_eq!(completed.state, RunState::Succeeded);
    assert_eq!(
        completed.result_text.as_deref(),
        Some("mock: Hello offline")
    );

    // Repeating the same request key returns the same run without re-executing.
    let (repeat, created_again) = service
        .start_run(StartRunInput {
            session_id: session_id.clone(),
            request_key: "req-1".to_owned(),
            prompt: "Hello offline".to_owned(),
            steps: Some(3),
            step_delay_ms: Some(1),
        })
        .await
        .unwrap();
    assert!(!created_again);
    assert_eq!(repeat.id, run_id);

    let conflict = service
        .start_run(StartRunInput {
            session_id: session_id.clone(),
            request_key: "req-1".to_owned(),
            prompt: "different prompt".to_owned(),
            steps: Some(3),
            step_delay_ms: Some(1),
        })
        .await;
    assert_eq!(conflict.unwrap_err(), ServiceError::IdempotencyConflict);

    let mut cursor = 0u64;
    let mut seqs = Vec::new();
    let mut last_state = None;
    loop {
        let page = service
            .subscribe_events(run_id.clone(), cursor, Some(2), Some(0))
            .await
            .unwrap();
        for e in page.events {
            seqs.push(e.seq);
            last_state = Some(e.state);
        }
        cursor = page.next_cursor;
        if !page.has_more {
            break;
        }
    }
    assert_eq!(seqs, (1..=completed.last_event_seq).collect::<Vec<_>>());
    assert_eq!(last_state, Some(RunState::Succeeded));

    let (_, messages) = service.get_run(run_id).await.unwrap();
    assert!(messages.iter().any(|m| m.content == "mock: Hello offline"));

    service.shutdown_runs().await;
    store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancellation_is_terminal_and_late_completion_cannot_overwrite() {
    let (_tmp, store, service, _ws_id, session_id) = setup_service("cancel").await;

    let (run, _) = service
        .start_run(StartRunInput {
            session_id: session_id.clone(),
            request_key: "slow-1".to_owned(),
            prompt: "slow prompt".to_owned(),
            steps: Some(50),
            step_delay_ms: Some(50),
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(130)).await;
    let cancelled = service.cancel_run(run.id.clone()).await.unwrap();
    assert_eq!(cancelled.state, RunState::Cancelled);

    tokio::time::sleep(Duration::from_millis(200)).await;
    let (still, _) = service.get_run(run.id.clone()).await.unwrap();
    assert_eq!(still.state, RunState::Cancelled);

    let page = service
        .subscribe_events(run.id.clone(), 0, Some(100), Some(0))
        .await
        .unwrap();
    assert_eq!(page.events.last().unwrap().state, RunState::Cancelled);
    let terminal_count = page.events.iter().filter(|e| e.state.is_terminal()).count();
    assert_eq!(terminal_count, 1);

    service.shutdown_runs().await;
    store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn long_polling_wakes_on_commit_without_missing_or_duplicating_events() {
    let (_tmp, store, service, _ws_id, session_id) = setup_service("poll").await;

    for round in 0..12u32 {
        let (run, _) = service
            .start_run(StartRunInput {
                session_id: session_id.clone(),
                request_key: format!("poll-run-{round}"),
                prompt: format!("round {round}"),
                steps: Some(4),
                step_delay_ms: Some(20),
            })
            .await
            .unwrap();
        let run_id = run.id.clone();

        let first = service
            .subscribe_events(run_id.clone(), 0, Some(10), Some(0))
            .await
            .unwrap();
        assert_eq!(first.events[0].seq, 1);
        let mut cursor = first.next_cursor;

        let subscriber_service = Arc::clone(&service);
        let subscriber_run = run_id.clone();
        let poll_handle = tokio::spawn(async move {
            let start = tokio::time::Instant::now();
            let page = subscriber_service
                .subscribe_events(subscriber_run, cursor, Some(10), Some(2000))
                .await
                .unwrap();
            (page, start.elapsed())
        });

        tokio::time::sleep(Duration::from_millis(if round % 2 == 0 { 5 } else { 35 })).await;
        let (page, elapsed) = poll_handle.await.unwrap();
        if page.events.is_empty() {
            assert!(elapsed < Duration::from_millis(1900));
        }

        // Drain remaining events via long-polling subscription loop and verify continuity.
        let mut seen: BTreeSet<u64> = first.events.iter().map(|e| e.seq).collect();
        seen.extend(page.events.iter().map(|e| e.seq));
        cursor = if page.events.is_empty() {
            cursor
        } else {
            page.next_cursor
        };
        for _ in 0..20 {
            let next = service
                .subscribe_events(run_id.clone(), cursor, Some(2), Some(200))
                .await
                .unwrap();
            assert!(next.events.windows(2).all(|w| w[0].seq < w[1].seq));
            for event in next.events {
                assert!(
                    seen.insert(event.seq),
                    "duplicate seq {} in {seen:?}",
                    event.seq
                );
            }
            cursor = next.next_cursor;
            if !next.has_more {
                let snapshot = service.get_run(run_id.clone()).await.unwrap().0;
                if snapshot.state.is_terminal() && cursor == snapshot.last_event_seq {
                    break;
                }
            }
        }
        let snapshot = service.get_run(run_id.clone()).await.unwrap().0;
        assert_eq!(snapshot.state, RunState::Succeeded);
        assert_eq!(seen, (1..=snapshot.last_event_seq).collect::<BTreeSet<_>>());
    }

    // Invalid cursor ahead of tail is rejected.
    let (any_run, _) = service
        .start_run(StartRunInput {
            session_id,
            request_key: "cursor-check".to_owned(),
            prompt: "x".to_owned(),
            steps: Some(1),
            step_delay_ms: Some(0),
        })
        .await
        .unwrap();
    assert!(matches!(
        service
            .subscribe_events(any_run.id, 9999, Some(5), Some(0))
            .await,
        Err(ServiceError::InvalidCursor { .. })
    ));

    service.shutdown_runs().await;
    store.shutdown().await.unwrap();
}
