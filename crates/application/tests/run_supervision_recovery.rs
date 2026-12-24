use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use auqaflow_application::{RunService, ServiceError, StartRunInput};
use auqaflow_core::{ProviderError, RunId, RunState, RunStore, SessionId};
use auqaflow_providers::MockProvider;
use auqaflow_storage::SqliteStore;
use tokio::time::timeout;

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "auqaflow-supervision-test-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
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

struct Setup {
    _tmp: TempDir,
    store: Arc<SqliteStore>,
    service: Arc<RunService<SqliteStore>>,
    session_id: SessionId,
    store_dir: PathBuf,
}

async fn setup(label: &str) -> Setup {
    setup_with_provider(Arc::new(MockProvider::new()), label).await
}

async fn setup_with_provider(provider: Arc<dyn auqaflow_core::Provider>, label: &str) -> Setup {
    let tmp = TempDir::new(label);
    let store_dir = tmp.0.join("store");
    let store = Arc::new(SqliteStore::open(store_dir.clone()).await.unwrap());
    let commit_watch = store.commit_watch();
    let service = Arc::new(RunService::new(store.clone(), provider, commit_watch));
    let ws_root = tmp.0.join("workspace");
    std::fs::create_dir_all(&ws_root).unwrap();
    let ws = service.open_workspace(ws_root).await.unwrap();
    let session = service
        .create_session(ws.id.clone(), Some("supervision".to_owned()))
        .await
        .unwrap();
    Setup {
        _tmp: tmp,
        store,
        service,
        session_id: session.id,
        store_dir,
    }
}

fn open_immediate_lock_blocking(db_path: PathBuf) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(db_path).unwrap();
    conn.busy_timeout(Duration::from_secs(2)).unwrap();
    conn.execute_batch("PRAGMA foreign_keys = ON; BEGIN IMMEDIATE;")
        .unwrap();
    conn
}

async fn release_lock(conn: rusqlite::Connection) {
    tokio::task::spawn_blocking(move || {
        conn.execute_batch("COMMIT;").unwrap();
        drop(conn);
    })
    .await
    .unwrap();
}

async fn wait_state(
    service: &RunService<SqliteStore>,
    run_id: &RunId,
    expected: RunState,
    bound: Duration,
) {
    timeout(bound, async {
        loop {
            let (run, _) = service.get_run(run_id.clone()).await.unwrap();
            if run.state == expected {
                return;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("run {run_id:?} did not reach {expected:?} within {bound:?}"));
}

async fn assert_single_terminal(store: &Arc<SqliteStore>, run_id: &RunId) -> RunState {
    let page = store
        .list_events_page(run_id.clone(), 0, 100, 256 * 1024)
        .await
        .unwrap();
    let terminals: Vec<_> = page
        .events
        .iter()
        .filter(|event| event.state.is_terminal())
        .collect();
    assert_eq!(
        terminals.len(),
        1,
        "expected exactly one terminal event, got {terminals:?}"
    );
    let (run, _) = store
        .get_run_with_messages(run_id.clone(), 0, 1)
        .await
        .unwrap();
    assert_eq!(run.state, terminals[0].state);
    run.state
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_cannot_finish_before_pending_start_is_resolved() {
    let ctx = setup("pending-start-shutdown").await;
    let db_path = ctx.store_dir.join("state.db");

    let lock_conn = tokio::task::spawn_blocking(move || open_immediate_lock_blocking(db_path))
        .await
        .unwrap();

    let start_svc = Arc::clone(&ctx.service);
    let start_handle = tokio::spawn(async move {
        start_svc
            .start_run(StartRunInput {
                session_id: ctx_session(&start_svc).await,
                request_key: "blocked-start-key".to_owned(),
                prompt: "slow start under lock".to_owned(),
                steps: Some(64),
                step_delay_ms: Some(2_000),
            })
            .await
    });

    // Give the start task a moment to admit and enqueue its write behind the lock.
    tokio::time::sleep(Duration::from_millis(50)).await;

    let shutdown_finished = Arc::new(AtomicBool::new(false));
    let shutdown_svc = Arc::clone(&ctx.service);
    let flag = Arc::clone(&shutdown_finished);
    let shutdown_handle = tokio::spawn(async move {
        let result = shutdown_svc.shutdown_runs_checked().await;
        flag.store(true, Ordering::SeqCst);
        result
    });

    tokio::time::sleep(Duration::from_millis(3_400)).await;
    assert!(
        !shutdown_finished.load(Ordering::SeqCst),
        "shutdown returned while start was still blocked on storage"
    );

    release_lock(lock_conn).await;
    let start_result = timeout(Duration::from_secs(15), start_handle)
        .await
        .expect("start settled")
        .unwrap();
    let shutdown_result = timeout(Duration::from_secs(20), shutdown_handle)
        .await
        .expect("shutdown completed")
        .unwrap();
    assert!(
        shutdown_result.is_ok(),
        "checked shutdown failed: {shutdown_result:?}"
    );

    let run = start_result.expect("admitted start returned run").0;
    assert_eq!(ctx.service.active_run_count(), 0);

    ctx.store.shutdown().await.unwrap();

    let reopened = Arc::new(SqliteStore::open(ctx.store_dir.clone()).await.unwrap());
    let state = assert_single_terminal(&reopened, &run.id).await;
    assert_eq!(state, RunState::Cancelled);
    reopened.shutdown().await.unwrap();
}

async fn ctx_session(service: &RunService<SqliteStore>) -> SessionId {
    let sessions = service.list_sessions(None, Some(1)).await.unwrap();
    sessions[0].id.clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn admission_and_shutdown_race_never_leaves_nonterminal_or_active_work() {
    for round in 0..5 {
        let ctx = setup(&format!("admission-race-{round}")).await;
        let barrier = Arc::new(tokio::sync::Barrier::new(9));

        let mut starters = Vec::new();
        for i in 0..8 {
            let svc = Arc::clone(&ctx.service);
            let sid = ctx.session_id.clone();
            let barrier = Arc::clone(&barrier);
            starters.push(tokio::spawn(async move {
                barrier.wait().await;
                svc.start_run(StartRunInput {
                    session_id: sid,
                    request_key: format!("race-{round}-{i}"),
                    prompt: "admission race".to_owned(),
                    steps: Some(8),
                    step_delay_ms: Some(30),
                })
                .await
            }));
        }

        let shutdown_svc = Arc::clone(&ctx.service);
        let barrier_b = Arc::clone(&barrier);
        let shutdown_handle = tokio::spawn(async move {
            barrier_b.wait().await;
            shutdown_svc.shutdown_runs_checked().await
        });

        shutdown_handle
            .await
            .unwrap()
            .expect("clean shutdown under admission race");
        for starter in starters {
            let _ = starter.await;
        }

        assert_eq!(ctx.service.active_run_count(), 0);
        assert_eq!(ctx.service.in_flight_start_count(), 0);
        assert!(!ctx.service.is_degraded());
        let (_, runs, _) = ctx
            .service
            .get_session(ctx.session_id.clone())
            .await
            .unwrap();
        for run in &runs {
            assert!(run.state.is_terminal(), "left non-terminal run {run:?}");
            assert_single_terminal(&ctx.store, &run.id).await;
        }
        assert!(matches!(
            ctx.service
                .start_run(StartRunInput {
                    session_id: ctx.session_id.clone(),
                    request_key: format!("after-shutdown-{round}"),
                    prompt: "must be rejected".to_owned(),
                    steps: Some(1),
                    step_delay_ms: Some(0),
                })
                .await,
            Err(ServiceError::ShuttingDown)
        ));

        ctx.store.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn progress_write_failure_cannot_leave_live_daemon_with_orphan_running_task() {
    let ctx = setup("progress-busy-retry").await;
    let (run, _) = ctx
        .service
        .start_run(StartRunInput {
            session_id: ctx.session_id.clone(),
            request_key: "busy-progress".to_owned(),
            prompt: "survive transient progress write failure".to_owned(),
            steps: Some(3),
            step_delay_ms: Some(600),
        })
        .await
        .unwrap();

    wait_state(
        &ctx.service,
        &run.id,
        RunState::Running,
        Duration::from_secs(5),
    )
    .await;

    let db_path = ctx.store_dir.join("state.db");
    let lock_conn = tokio::task::spawn_blocking(move || open_immediate_lock_blocking(db_path))
        .await
        .unwrap();

    // Exceed the 5,000 ms SQLite busy timeout so at least one progress write fails.
    tokio::time::sleep(Duration::from_millis(6_000)).await;
    release_lock(lock_conn).await;

    timeout(Duration::from_secs(30), async {
        loop {
            let (current, _) = ctx.service.get_run(run.id.clone()).await.unwrap();
            if current.state.is_terminal() {
                assert_eq!(current.state, RunState::Succeeded);
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .expect("run finalized after store recovered");

    timeout(Duration::from_secs(5), async {
        while ctx.service.active_run_count() != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    assert!(!ctx.service.is_degraded());
    assert_eq!(
        assert_single_terminal(&ctx.store, &run.id).await,
        RunState::Succeeded
    );
    let page = ctx
        .service
        .subscribe_events(run.id.clone(), 0, Some(100), Some(0))
        .await
        .unwrap();
    assert_eq!(
        page.events
            .iter()
            .filter(|e| e.kind.as_str() == "run.succeeded")
            .count(),
        1
    );

    ctx.service.shutdown_runs_checked().await.unwrap();
    ctx.store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finalization_write_failure_is_retried_and_cancellation_keeps_precedence() {
    // First scenario: completion write hits busy timeout and is retried to Succeeded.
    let ctx = setup("finalize-busy-retry").await;
    let (run, _) = ctx
        .service
        .start_run(StartRunInput {
            session_id: ctx.session_id.clone(),
            request_key: "busy-finalize".to_owned(),
            prompt: "survive finalize write failure".to_owned(),
            steps: Some(2),
            step_delay_ms: Some(600),
        })
        .await
        .unwrap();
    wait_state(
        &ctx.service,
        &run.id,
        RunState::Running,
        Duration::from_secs(5),
    )
    .await;
    // Wait past the first 600 ms step so the lock covers the second progress/final completion.
    tokio::time::sleep(Duration::from_millis(650)).await;

    let db_path = ctx.store_dir.join("state.db");
    let lock_conn = tokio::task::spawn_blocking(move || {
        let conn = rusqlite::Connection::open(db_path).unwrap();
        conn.busy_timeout(Duration::from_secs(2)).unwrap();
        conn.execute_batch("PRAGMA foreign_keys = ON; BEGIN IMMEDIATE;")
            .unwrap();
        conn
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(6_000)).await;
    release_lock(lock_conn).await;

    timeout(Duration::from_secs(30), async {
        loop {
            let (current, _) = ctx.service.get_run(run.id.clone()).await.unwrap();
            if current.state.is_terminal() {
                assert_eq!(current.state, RunState::Succeeded);
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .expect("completion finalized after lock release");
    assert_eq!(
        assert_single_terminal(&ctx.store, &run.id).await,
        RunState::Succeeded
    );

    // Second scenario: client cancellation races a finalizing runner whose complete_run
    // write is failing on an external SQLite write lock past the 5 s busy timeout.
    for i in 0..3u32 {
        let (race_run, _) = ctx
            .service
            .start_run(StartRunInput {
                session_id: ctx.session_id.clone(),
                request_key: format!("cancel-finalize-race-{i}"),
                prompt: "cancel during finalize busy".to_owned(),
                steps: Some(1),
                step_delay_ms: Some(300),
            })
            .await
            .unwrap();
        wait_state(
            &ctx.service,
            &race_run.id,
            RunState::Running,
            Duration::from_secs(5),
        )
        .await;

        let lock_db_path = ctx.store_dir.join("state.db");
        let race_lock =
            tokio::task::spawn_blocking(move || open_immediate_lock_blocking(lock_db_path))
                .await
                .unwrap();

        let cancel_svc = Arc::clone(&ctx.service);
        let rid = race_run.id.clone();
        let cancel_handle = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(5_300)).await;
            for _ in 0..30 {
                if cancel_svc.cancel_run(rid.clone()).await.is_ok() {
                    return true;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            false
        });

        // Release the external lock after the runner's first complete_run attempt failed
        // at the 5 s busy timeout, so finalization and cancel retry contend on recovery.
        tokio::time::sleep(Duration::from_millis(6_200)).await;
        release_lock(race_lock).await;

        let cancelled_persisted = cancel_handle.await.unwrap();
        timeout(Duration::from_secs(20), async {
            loop {
                let (current, _) = ctx.service.get_run(race_run.id.clone()).await.unwrap();
                if current.state.is_terminal() {
                    assert!(matches!(
                        current.state,
                        RunState::Cancelled | RunState::Succeeded
                    ));
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("race run finalized");
        let terminal_state = assert_single_terminal(&ctx.store, &race_run.id).await;
        assert!(terminal_state.is_terminal());
        let (final_run, _) = ctx.service.get_run(race_run.id.clone()).await.unwrap();
        if cancelled_persisted && terminal_state == RunState::Cancelled {
            assert_eq!(
                final_run.stop_reason.as_deref(),
                Some("cancelled_by_client")
            );
        }
    }

    ctx.service.shutdown_runs_checked().await.unwrap();
    ctx.store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn provider_failure_while_store_busy_still_persists_failed_once() {
    let provider = MockProvider::failing(ProviderError::Unavailable("internal-detail".to_owned()));
    let ctx = setup_with_provider(Arc::new(provider), "provider-fail-busy").await;
    let (run, _) = ctx
        .service
        .start_run(StartRunInput {
            session_id: ctx.session_id.clone(),
            request_key: "fail-under-lock".to_owned(),
            prompt: "provider fail while store locked".to_owned(),
            steps: Some(2),
            step_delay_ms: Some(300),
        })
        .await
        .unwrap();
    wait_state(
        &ctx.service,
        &run.id,
        RunState::Running,
        Duration::from_secs(5),
    )
    .await;

    let db_path = ctx.store_dir.join("state.db");
    let lock_conn = tokio::task::spawn_blocking(move || open_immediate_lock_blocking(db_path))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(6_000)).await;
    release_lock(lock_conn).await;

    timeout(Duration::from_secs(30), async {
        loop {
            let (current, _) = ctx.service.get_run(run.id.clone()).await.unwrap();
            if current.state.is_terminal() {
                assert_eq!(current.state, RunState::Failed);
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .expect("provider failure persisted after lock release");
    assert_eq!(
        assert_single_terminal(&ctx.store, &run.id).await,
        RunState::Failed
    );
    assert!(!ctx.service.is_degraded());

    ctx.service.shutdown_runs_checked().await.unwrap();
    ctx.store.shutdown().await.unwrap();
}
