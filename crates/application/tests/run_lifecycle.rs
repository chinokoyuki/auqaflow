use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use auqaflow_application::{RunService, ServiceError, StartRunInput};
use auqaflow_core::{ProviderError, Run, RunId, RunState, SessionId};
use auqaflow_providers::MockProvider;
use auqaflow_storage::SqliteStore;
use tokio::time::timeout;

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "auqaflow-lifecycle-test-{label}-{}-{}",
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

async fn setup_with_provider(provider: Arc<dyn auqaflow_core::Provider>, label: &str) -> Setup {
    let tmp = TempDir::new(label);
    let store_dir = tmp.0.join("store");
    let store = Arc::new(SqliteStore::open(store_dir.clone()).await.unwrap());
    let commit_watch = store.commit_watch();
    let service = Arc::new(RunService::new(store.clone(), provider, commit_watch));
    let ws_root = tmp.0.join("workspace root");
    std::fs::create_dir_all(&ws_root).unwrap();
    let ws = service.open_workspace(ws_root).await.unwrap();
    let session = service
        .create_session(ws.id.clone(), Some("lifecycle".to_owned()))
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

fn poll_once_pending<F: std::future::Future>(mut fut: std::pin::Pin<&mut F>) -> bool {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    fut.as_mut().poll(&mut cx).is_pending()
}

async fn wait_terminal(service: &RunService<SqliteStore>, run_id: RunId) -> Run {
    timeout(Duration::from_secs(5), async {
        loop {
            let (run, _) = service.get_run(run_id.clone()).await.unwrap();
            if run.state.is_terminal() {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("run reached terminal state")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn abandoned_start_does_not_leave_unsupervised_run() {
    let ctx = setup_with_provider(Arc::new(MockProvider::new()), "abandoned").await;
    let db_path = ctx.store_dir.join("state.db");

    let lock_conn = tokio::task::spawn_blocking(move || open_immediate_lock_blocking(db_path))
        .await
        .unwrap();

    let mut fut = Box::pin(ctx.service.start_run(StartRunInput {
        session_id: ctx.session_id.clone(),
        request_key: "abandoned-key".to_owned(),
        prompt: "abandoned start prompt".to_owned(),
        steps: Some(2),
        step_delay_ms: Some(10),
    }));

    assert!(
        poll_once_pending(fut.as_mut()),
        "start waiter returns Pending"
    );
    tokio::time::sleep(Duration::from_millis(30)).await;
    drop(fut);

    release_lock(lock_conn).await;

    let (canonical, _) = timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(pair) = ctx
                .service
                .start_run(StartRunInput {
                    session_id: ctx.session_id.clone(),
                    request_key: "abandoned-key".to_owned(),
                    prompt: "abandoned start prompt".to_owned(),
                    steps: Some(2),
                    step_delay_ms: Some(10),
                })
                .await
            {
                return pair;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("idempotent retry succeeded");

    let final_run = wait_terminal(&ctx.service, canonical.id.clone()).await;
    assert_eq!(final_run.state, RunState::Succeeded);
    assert_eq!(ctx.service.active_run_count(), 0);

    let (_, runs, _) = ctx
        .service
        .get_session(ctx.session_id.clone())
        .await
        .unwrap();
    assert_eq!(
        runs.iter()
            .filter(|r| r.request_key == "abandoned-key")
            .count(),
        1
    );
    let page = ctx
        .service
        .subscribe_events(final_run.id, 0, Some(50), Some(0))
        .await
        .unwrap();
    assert_eq!(
        page.events.iter().filter(|e| e.state.is_terminal()).count(),
        1
    );

    ctx.store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_retries_and_shutdown_during_start_leave_no_unsupervised_runs() {
    let ctx = setup_with_provider(Arc::new(MockProvider::new()), "shutdown-race").await;
    let db_path = ctx.store_dir.join("state.db");

    let lock_conn = tokio::task::spawn_blocking(move || open_immediate_lock_blocking(db_path))
        .await
        .unwrap();

    let mut starters = Vec::new();
    for _ in 0..8 {
        let svc = Arc::clone(&ctx.service);
        let sid = ctx.session_id.clone();
        starters.push(tokio::spawn(async move {
            svc.start_run(StartRunInput {
                session_id: sid,
                request_key: "shared-start-key".to_owned(),
                prompt: "race start".to_owned(),
                steps: Some(4),
                step_delay_ms: Some(20),
            })
            .await
        }));
    }
    tokio::time::sleep(Duration::from_millis(40)).await;

    let shutdown_svc = Arc::clone(&ctx.service);
    let shutdown_handle = tokio::spawn(async move {
        shutdown_svc.shutdown_runs().await;
    });
    tokio::time::sleep(Duration::from_millis(20)).await;

    release_lock(lock_conn).await;
    timeout(Duration::from_secs(5), shutdown_handle)
        .await
        .expect("shutdown completed within bound")
        .unwrap();
    for starter in starters {
        let _ = starter.await;
    }

    let (_, runs, _) = ctx
        .service
        .get_session(ctx.session_id.clone())
        .await
        .unwrap();
    let keyed: Vec<_> = runs
        .iter()
        .filter(|r| r.request_key == "shared-start-key")
        .collect();
    assert_eq!(
        keyed.len(),
        1,
        "one run created under concurrent start retries"
    );
    for run in runs {
        assert!(
            run.state.is_terminal(),
            "no non-terminal run remains after shutdown (found {:?})",
            run.state
        );
    }
    assert_eq!(ctx.service.active_run_count(), 0);
    assert!(matches!(
        ctx.service
            .start_run(StartRunInput {
                session_id: ctx.session_id,
                request_key: "after-shutdown".to_owned(),
                prompt: "no new work".to_owned(),
                steps: Some(1),
                step_delay_ms: Some(0),
            })
            .await,
        Err(ServiceError::ShuttingDown)
    ));

    ctx.store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn provider_failure_persists_failed_terminal_and_respects_cancellation() {
    let provider = MockProvider::failing(ProviderError::Unavailable(
        "sensitive-internal-provider-detail-xyz".to_owned(),
    ));
    let ctx = setup_with_provider(Arc::new(provider), "provider-fail").await;

    let (run, _) = ctx
        .service
        .start_run(StartRunInput {
            session_id: ctx.session_id.clone(),
            request_key: "fail-1".to_owned(),
            prompt: "fail please".to_owned(),
            steps: Some(1),
            step_delay_ms: Some(0),
        })
        .await
        .unwrap();
    let failed = wait_terminal(&ctx.service, run.id.clone()).await;
    assert_eq!(failed.state, RunState::Failed);
    assert_eq!(failed.stop_reason.as_deref(), Some("provider_unavailable"));
    assert!(failed.result_text.is_none());

    let page = ctx
        .service
        .subscribe_events(run.id.clone(), 0, Some(50), Some(0))
        .await
        .unwrap();
    let terminals: Vec<_> = page
        .events
        .iter()
        .filter(|e| e.state.is_terminal())
        .collect();
    assert_eq!(terminals.len(), 1);
    assert_eq!(terminals[0].kind.as_str(), "run.failed");
    assert_eq!(terminals[0].state, RunState::Failed);
    for event in &page.events {
        if let Some(detail) = &event.detail {
            assert!(!detail.contains("sensitive-internal-provider-detail-xyz"));
        }
    }

    for i in 0..15u64 {
        let (r, _) = ctx
            .service
            .start_run(StartRunInput {
                session_id: ctx.session_id.clone(),
                request_key: format!("race-fail-{i}"),
                prompt: "race fail cancel".to_owned(),
                steps: Some(3),
                step_delay_ms: Some(5),
            })
            .await
            .unwrap();
        let svc_c = Arc::clone(&ctx.service);
        let rid_c = r.id.clone();
        let cancel_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(i % 3)).await;
            svc_c.cancel_run(rid_c).await
        });
        let terminal = wait_terminal(&ctx.service, r.id).await;
        let _ = cancel_task.await.unwrap();
        assert!(matches!(
            terminal.state,
            RunState::Failed | RunState::Cancelled
        ));
        let page = ctx
            .service
            .subscribe_events(terminal.id, 0, Some(100), Some(0))
            .await
            .unwrap();
        let terminal_events: Vec<_> = page
            .events
            .iter()
            .filter(|e| e.state.is_terminal())
            .collect();
        assert_eq!(terminal_events.len(), 1);
        assert_eq!(terminal_events[0].state, terminal.state);
    }

    ctx.service.shutdown_runs().await;
    ctx.store.shutdown().await.unwrap();
}
