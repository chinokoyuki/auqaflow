use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use auqaflow_core::{
    CreateRunParams, CreateStreamRunParams, RunId, RunSelection, RunState, RunStore, SessionId,
    StorageError, StreamFinalizeRequest, StreamMessageStatus, WorkspaceId,
};
use auqaflow_storage::{MIGRATION_V1_SQL, MIGRATION_V2_SQL, MIGRATION_V3_SQL, SqliteStore};

static NEXT: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "aq006-store-{label}-{}-{}-{n}",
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
        for _ in 0..20 {
            if std::fs::remove_dir_all(&self.0).is_ok() || !self.0.exists() {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    }
}

fn selection(label: &str) -> RunSelection {
    RunSelection {
        profile_id: format!("prof-{label}"),
        protocol: "openai-responses".to_owned(),
        model: format!("model-{label}"),
        base_url: "http://127.0.0.1:12345/tenant/v1".to_owned(),
    }
}

async fn setup(label: &str) -> (TempDir, SqliteStore, WorkspaceId, SessionId) {
    let tmp = TempDir::new(label);
    let store = SqliteStore::open(tmp.path().join("store")).await.unwrap();
    let ws_root = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_root).unwrap();
    let ws = store
        .open_workspace(ws_root, "ws".to_owned(), 10)
        .await
        .unwrap();
    let session = store
        .create_session(
            SessionId::new(format!("ses_{}", unique_num())).unwrap(),
            ws.id.clone(),
            "s".to_owned(),
            11,
        )
        .await
        .unwrap();
    (tmp, store, ws.id, session.id)
}

fn unique_num() -> u64 {
    NEXT.fetch_add(1, Ordering::Relaxed)
}

async fn make_stream_run(store: &SqliteStore, session_id: &SessionId, key: &str) -> RunId {
    let run_id = RunId::new(format!("run_{}", unique_num())).unwrap();
    store
        .start_stream_run_record(CreateStreamRunParams {
            run_id: run_id.clone(),
            session_id: session_id.clone(),
            request_key: key.to_owned(),
            request_payload: format!("payload-{key}"),
            prompt: "synthetic prompt".to_owned(),
            selection: selection("p"),
            now_ms: 20,
        })
        .await
        .unwrap();
    store.begin_run(run_id.clone(), 21).await.unwrap();
    run_id
}

fn collect_events_text(events: &[auqaflow_core::DurableEvent]) -> (String, Vec<u64>) {
    let mut sorted: Vec<_> = events.iter().collect();
    sorted.sort_by_key(|e| e.seq);
    let mut seen = std::collections::BTreeSet::new();
    let mut text = String::new();
    let mut expected_off = 0u64;
    let mut terminal_count = 0u64;
    for ev in sorted {
        if !seen.insert(ev.seq) {
            continue;
        }
        if ev.state.is_terminal() {
            terminal_count += 1;
        }
        if let Some(off) = ev.byte_offset {
            assert_eq!(off, expected_off, "event byte_offset must be contiguous");
            if let Some(content) = &ev.message_content {
                text.push_str(content);
            }
            expected_off = text.len() as u64;
        }
    }
    assert_eq!(terminal_count, 1, "exactly one terminal event");
    (text, vec![terminal_count])
}

#[tokio::test]
async fn v4_migration_from_v3_database_preserves_existing_data() {
    let tmp = TempDir::new("migrate-v3");
    let store_dir = tmp.path().join("store");
    std::fs::create_dir_all(&store_dir).unwrap();
    let db_path = store_dir.join("state.db");
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(&format!(
            "PRAGMA journal_mode = WAL; PRAGMA foreign_keys = ON;
             CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at_ms INTEGER NOT NULL);
             {MIGRATION_V1_SQL}
             {MIGRATION_V2_SQL}
             {MIGRATION_V3_SQL}
             INSERT INTO schema_migrations (version, applied_at_ms) VALUES (1,1), (2,2), (3,3);
             INSERT INTO workspaces (id, root_path, display_name, created_at_ms) VALUES ('ws_1', 'C:/synthetic/ws', 'ws', 1);
             INSERT INTO sessions (id, workspace_id, title, created_at_ms, updated_at_ms) VALUES ('ses_1', 'ws_1', 't', 1, 1);
             INSERT INTO runs (id, session_id, request_key, request_payload, state, prompt, result_text, stop_reason, created_at_ms, started_at_ms, finished_at_ms, last_event_seq)
                VALUES ('run_legacy1', 'ses_1', 'k1', '4:40:5:hello', 'succeeded', 'hello', 'mock: hello', 'completed', 1, 1, 2, 3);"
        ))
        .unwrap();
        conn.close().unwrap();
    }

    let store = SqliteStore::open(store_dir).await.unwrap();
    let run_id = RunId::new("run_legacy1").unwrap();
    let (run, messages) = store
        .get_run_with_messages(run_id.clone(), 0, 10)
        .await
        .unwrap();
    assert_eq!(run.state, RunState::Succeeded);
    assert_eq!(run.result_text.as_deref(), Some("mock: hello"));
    assert!(run.selection.is_none());
    assert_eq!(run.output_bytes, 0);
    assert!(run.finish_reason.is_none());
    assert_eq!(messages.len(), 0, "v3 seed inserted no message rows");
    drop(messages);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn contiguous_segments_utf8_offsets_idempotent_append_and_single_terminal() {
    let (_tmp, store, _ws, session_id) = setup("contiguous").await;
    let run_id = make_stream_run(&store, &session_id, "k-contig").await;

    let b1 = "雪宝";
    let b2 = "🌊ab";
    let r1 = store
        .append_stream_batch(run_id.clone(), 0, b1.to_owned(), 30)
        .await
        .unwrap();
    assert!(r1.appended);
    assert_eq!(r1.total_bytes, b1.len() as u64);
    let r2 = store
        .append_stream_batch(run_id.clone(), 0, b1.to_owned(), 31)
        .await
        .unwrap();
    assert!(
        !r2.appended,
        "idempotent replay of same segment must not append again"
    );
    assert_eq!(r2.total_bytes, b1.len() as u64);

    assert_eq!(
        store
            .append_stream_batch(run_id.clone(), 1, "bad".to_owned(), 32)
            .await
            .unwrap_err(),
        StorageError::IdempotencyConflict
    );
    assert_eq!(
        store
            .append_stream_batch(run_id.clone(), 999, "gap".to_owned(), 32)
            .await
            .unwrap_err(),
        StorageError::IdempotencyConflict
    );

    store
        .append_stream_batch(run_id.clone(), b1.len() as u64, b2.to_owned(), 33)
        .await
        .unwrap();
    let expected_text = format!("{b1}{b2}");
    let fin = store
        .finalize_stream_run(StreamFinalizeRequest {
            run_id: run_id.clone(),
            expected: vec![RunState::Running],
            to_state: RunState::Succeeded,
            finish_reason: Some("stop".to_owned()),
            stop_reason: "completed".to_owned(),
            input_tokens: Some(11),
            output_tokens: Some(7),
            tail_text: Some("尾".to_owned()),
            now_ms: 40,
        })
        .await
        .unwrap();
    assert_eq!(fin.state, RunState::Succeeded);
    assert_eq!(fin.finish_reason.as_deref(), Some("stop"));
    assert_eq!(fin.input_tokens, Some(11));
    assert_eq!(fin.output_tokens, Some(7));
    let full_expected = format!("{expected_text}尾");

    let late = store
        .append_stream_batch(
            run_id.clone(),
            full_expected.len() as u64,
            "late".to_owned(),
            41,
        )
        .await
        .unwrap();
    assert!(!late.appended);
    let fin_again = store
        .finalize_stream_run(StreamFinalizeRequest {
            run_id: run_id.clone(),
            expected: vec![RunState::Running],
            to_state: RunState::Succeeded,
            finish_reason: Some("stop".to_owned()),
            stop_reason: "completed".to_owned(),
            input_tokens: Some(99),
            output_tokens: Some(99),
            tail_text: Some("EXTRA".to_owned()),
            now_ms: 42,
        })
        .await
        .unwrap();
    assert_eq!(
        fin_again.input_tokens,
        Some(11),
        "second terminal must not change result"
    );
    let cancelled_after = store
        .cancel_run(run_id.clone(), "late_cancel".to_owned(), 43)
        .await
        .unwrap();
    assert_eq!(cancelled_after.state, RunState::Succeeded);

    let (page, all) = store
        .get_run_with_messages(run_id.clone(), 0, 10)
        .await
        .unwrap();
    assert_eq!(page.result_text.as_deref(), Some(full_expected.as_str()));
    assert_eq!(all.len(), 2);
    assert_eq!(all[1].content, full_expected);

    let mut cursor = 0u64;
    let mut events = Vec::new();
    loop {
        let page_ev = store
            .list_events_page(run_id.clone(), cursor, 2, 256 * 1024)
            .await
            .unwrap();
        events.extend(page_ev.events);
        if !page_ev.has_more {
            break;
        }
        cursor = page_ev.next_cursor;
    }
    let (replayed, _) = collect_events_text(&events);
    assert_eq!(replayed, full_expected);

    let mut out = String::new();
    let mut byte_cursor = 0u64;
    let mut tiny_pages = 0;
    loop {
        let p = store
            .get_stream_output_page(run_id.clone(), byte_cursor, 3)
            .await
            .unwrap();
        out.push_str(&p.text);
        byte_cursor = p.next_byte;
        tiny_pages += 1;
        assert!(
            tiny_pages < 200,
            "paging must advance even with tiny byte budgets"
        );
        if !p.has_more {
            break;
        }
    }
    assert_eq!(out, full_expected);
    assert!(matches!(
        store
            .get_stream_output_page(run_id.clone(), 999_999, 10)
            .await,
        Err(StorageError::InvalidCursor { .. })
    ));
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn oversized_output_and_escape_heavy_utf8_keep_snapshots_and_pages_bounded() {
    let (_tmp, store, _ws, session_id) = setup("large").await;
    let run_id = make_stream_run(&store, &session_id, "k-large").await;

    let unit = "雪\"\\\n\u{1}\u{7f}🌊";
    let mut target = String::with_capacity(1_300_000);
    while target.len() < 1_200_000 {
        target.push_str(unit);
    }

    let mut offset = 0u64;
    let mut pos = 0usize;
    while pos < target.len() {
        let mut end = (pos + 7_500).min(target.len());
        while !target.is_char_boundary(end) {
            end -= 1;
        }
        let slice = &target[pos..end];
        store
            .append_stream_batch(run_id.clone(), offset, slice.to_owned(), 50)
            .await
            .unwrap();
        offset += slice.len() as u64;
        pos = end;
    }

    let fin = store
        .finalize_stream_run(StreamFinalizeRequest {
            run_id: run_id.clone(),
            expected: vec![RunState::Running],
            to_state: RunState::Succeeded,
            finish_reason: Some("stop".to_owned()),
            stop_reason: "completed".to_owned(),
            input_tokens: Some(1000),
            output_tokens: Some(5000),
            tail_text: None,
            now_ms: 60,
        })
        .await
        .unwrap();
    assert_eq!(fin.state, RunState::Succeeded);
    assert!(
        fin.result_text.is_none(),
        "oversized text must not inflate RunInfo"
    );
    assert_eq!(fin.output_bytes, target.len() as u64);

    let (_, messages) = store
        .get_run_with_messages(run_id.clone(), 0, 32)
        .await
        .unwrap();
    assert_eq!(
        messages.len(),
        1,
        "oversized assistant placeholder removed from inline messages"
    );

    let mut replay = String::new();
    let mut cursor = 0u64;
    let mut pages = 0;
    loop {
        let p = store
            .list_events_page(run_id.clone(), cursor, 100, 256 * 1024)
            .await
            .unwrap();
        for ev in &p.events {
            assert_eq!(ev.seq, cursor + 1);
            cursor = ev.seq;
            if let Some(off) = ev.byte_offset {
                assert_eq!(off, replay.len() as u64);
                replay.push_str(ev.message_content.as_deref().unwrap_or(""));
            }
            let approx = 512 + ev.message_content.as_deref().map_or(0, |s| s.len() * 6);
            assert!(approx < 200 * 1024);
        }
        pages += 1;
        assert!(!p.has_more || !p.events.is_empty());
        if !p.has_more {
            break;
        }
        assert!(pages < 5000);
    }
    assert_eq!(
        replay, target,
        "event cursor replay must reconstruct exact text once"
    );
    let p_first = store
        .list_events_page(run_id.clone(), 0, 100, 256 * 1024)
        .await
        .unwrap();
    assert_eq!(p_first.events.first().map(|e| e.seq), Some(1));

    let mut paged_text = String::new();
    let mut byte_cursor = 0u64;
    loop {
        let p = store
            .get_stream_output_page(run_id.clone(), byte_cursor, 32 * 1024)
            .await
            .unwrap();
        paged_text.push_str(&p.text);
        byte_cursor = p.next_byte;
        if !p.has_more {
            break;
        }
    }
    assert_eq!(paged_text, target);
    let overlap = store
        .get_stream_output_page(run_id.clone(), 0, 10)
        .await
        .unwrap();
    assert!(target.starts_with(&overlap.text));
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn plain_cancel_and_recovery_finalize_partial_stream_once() {
    let (_tmp, store, _ws, session_id) = setup("partial").await;
    let run_id = make_stream_run(&store, &session_id, "k-part").await;
    store
        .append_stream_batch(run_id.clone(), 0, "partial-雪".to_owned(), 30)
        .await
        .unwrap();

    let cancelled = store
        .cancel_run(run_id.clone(), "cancelled_by_client".to_owned(), 40)
        .await
        .unwrap();
    assert_eq!(cancelled.state, RunState::Cancelled);
    assert_eq!(cancelled.finish_reason.as_deref(), Some("cancelled"));
    assert!(
        cancelled.result_text.is_none(),
        "partial text must not be labeled result"
    );
    let p = store
        .get_stream_output_page(run_id.clone(), 0, 100)
        .await
        .unwrap();
    assert_eq!(p.text, "partial-雪");
    assert_eq!(p.message_status, StreamMessageStatus::Partial);
    let (_, messages) = store
        .get_run_with_messages(run_id.clone(), 0, 10)
        .await
        .unwrap();
    assert_eq!(messages[1].content, "partial-雪");
    assert_eq!(store.recover_interrupted(41).await.unwrap(), 0);

    let run2 = make_stream_run(&store, &session_id, "k-rec").await;
    store
        .append_stream_batch(run2.clone(), 0, "before-crash".to_owned(), 30)
        .await
        .unwrap();
    assert_eq!(store.recover_interrupted(50).await.unwrap(), 1);
    assert_eq!(
        store.recover_interrupted(51).await.unwrap(),
        0,
        "recovery emits once"
    );
    let recovered = store
        .get_run_with_messages(run2.clone(), 0, 10)
        .await
        .unwrap()
        .0;
    assert_eq!(recovered.state, RunState::Interrupted);
    assert_eq!(recovered.finish_reason.as_deref(), Some("interrupted"));
    assert!(recovered.result_text.is_none());
    let rp = store
        .get_stream_output_page(run2.clone(), 0, 100)
        .await
        .unwrap();
    assert_eq!(rp.text, "before-crash");
    let ev = store
        .list_events_page(run2, 0, 100, 256 * 1024)
        .await
        .unwrap();
    let terminal_ev: Vec<_> = ev.events.iter().filter(|e| e.state.is_terminal()).collect();
    assert_eq!(terminal_ev.len(), 1);
    assert_eq!(terminal_ev[0].kind.as_str(), "run.interrupted");

    let legacy_key = format!("legacy-{}", unique_num());
    store
        .start_run_record(CreateRunParams {
            run_id: RunId::new(format!("run_{}", unique_num())).unwrap(),
            session_id: session_id.clone(),
            request_key: legacy_key,
            request_payload: "1:40:5:hello".to_owned(),
            prompt: "hello".to_owned(),
            now_ms: 60,
        })
        .await
        .unwrap();
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn oversized_segments_and_tails_rejected_without_partial_commit() {
    use auqaflow_core::MAX_STREAM_SEGMENT_BYTES;

    let (_tmp, store, _ws, session_id) = setup("oversized-boundary").await;
    let run_id = make_stream_run(&store, &session_id, "oversized-key").await;
    let before = store
        .get_run_with_messages(run_id.clone(), 0, 10)
        .await
        .unwrap()
        .0;

    let oversized = "a".repeat(MAX_STREAM_SEGMENT_BYTES + 1);
    assert!(matches!(
        store
            .append_stream_batch(run_id.clone(), 0, oversized.clone(), 30)
            .await,
        Err(StorageError::InvalidStreamSegment)
    ));

    let after_reject = store
        .get_run_with_messages(run_id.clone(), 0, 10)
        .await
        .unwrap()
        .0;
    assert_eq!(after_reject.state, RunState::Running);
    assert_eq!(after_reject.output_bytes, 0);
    assert_eq!(after_reject.last_event_seq, before.last_event_seq);

    let mut max_segment = String::new();
    while max_segment.len() + 10 <= MAX_STREAM_SEGMENT_BYTES {
        max_segment.push_str("\"\\\u{1}雪");
    }
    while max_segment.len() < MAX_STREAM_SEGMENT_BYTES {
        max_segment.push('a');
    }
    assert_eq!(max_segment.len(), MAX_STREAM_SEGMENT_BYTES);
    let commit = store
        .append_stream_batch(run_id.clone(), 0, max_segment.clone(), 31)
        .await
        .unwrap();
    assert!(commit.appended);
    assert_eq!(commit.total_bytes, MAX_STREAM_SEGMENT_BYTES as u64);

    let tail_too_big = "尾".repeat(MAX_STREAM_SEGMENT_BYTES / 3 + 1);
    assert!(tail_too_big.len() > MAX_STREAM_SEGMENT_BYTES);
    assert!(matches!(
        store
            .finalize_stream_run(StreamFinalizeRequest {
                run_id: run_id.clone(),
                expected: vec![RunState::Running],
                to_state: RunState::Failed,
                finish_reason: Some("output_limit".to_owned()),
                stop_reason: "run_output_limit".to_owned(),
                input_tokens: None,
                output_tokens: None,
                tail_text: Some(tail_too_big),
                now_ms: 32,
            })
            .await,
        Err(StorageError::InvalidStreamSegment)
    ));
    let still_running = store
        .get_run_with_messages(run_id.clone(), 0, 10)
        .await
        .unwrap()
        .0;
    assert_eq!(still_running.state, RunState::Running);
    assert_eq!(still_running.output_bytes, MAX_STREAM_SEGMENT_BYTES as u64);

    let page = store
        .list_events_page(run_id.clone(), 0, 1, 256 * 1024)
        .await
        .unwrap();
    assert_eq!(page.events.len(), 1);
    let mut after_seq = page.next_cursor;
    let mut saw_segment_event = false;
    loop {
        let p = store
            .list_events_page(run_id.clone(), after_seq, 1, 256 * 1024)
            .await
            .unwrap();
        assert_eq!(
            p.events.len(),
            1,
            "each committed event must fit a limit=1 page"
        );
        after_seq = p.next_cursor;
        for ev in &p.events {
            if let Some(content) = &ev.message_content {
                assert!(content.len() <= MAX_STREAM_SEGMENT_BYTES);
                if ev.seq > page.events[0].seq && !ev.state.is_terminal() {
                    assert_eq!(content, &max_segment);
                    saw_segment_event = true;
                }
            }
        }
        if !p.has_more {
            break;
        }
    }
    assert!(
        saw_segment_event,
        "oversized escape-heavy segment replayed whole"
    );

    let done = store
        .finalize_stream_run(StreamFinalizeRequest {
            run_id: run_id.clone(),
            expected: vec![RunState::Running],
            to_state: RunState::Succeeded,
            finish_reason: Some("max_tokens".to_owned()),
            stop_reason: "max_tokens".to_owned(),
            input_tokens: Some(11),
            output_tokens: Some(20),
            tail_text: None,
            now_ms: 33,
        })
        .await
        .unwrap();
    assert_eq!(done.finish_reason.as_deref(), Some("max_tokens"));
    assert!(done.result_text.is_none());
    assert_eq!(done.input_tokens, Some(11));
    assert_eq!(done.output_tokens, Some(20));
    let out = store
        .get_stream_output_page(run_id.clone(), 0, 32 * 1024)
        .await
        .unwrap();
    assert_eq!(
        out.message_status,
        StreamMessageStatus::Partial,
        "max_tokens message must be partial"
    );
    assert_eq!(out.text, max_segment);

    let all_events = store
        .list_events_page(run_id.clone(), 0, 100, 256 * 1024)
        .await
        .unwrap();
    let terminals = all_events
        .events
        .iter()
        .filter(|e| e.state.is_terminal())
        .count();
    assert_eq!(terminals, 1, "rejected tail must not emit terminal event");
    store.shutdown().await.unwrap();
}
