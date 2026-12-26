use std::path::{Path, PathBuf};

use auqaflow_core::{
    CHAT_CONTEXT_POLICY_V1, CreateStreamRunParams, CreateTurnRunParams, HistoryCandidatesSnapshot,
    RunId, RunSelection, RunState, RunStore, SessionId, StorageError, StreamFinalizeRequest,
    StreamMessageStatus, TurnContextMeta, TurnContextRecord, candidate_omission_reason,
};
use auqaflow_storage::{
    MIGRATION_V1_SQL, MIGRATION_V2_SQL, MIGRATION_V3_SQL, MIGRATION_V4_SQL, SqliteStore,
};

struct TempDir(PathBuf);
impl TempDir {
    fn new(label: &str) -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "aq007-store-{label}-{}-{nanos}",
            std::process::id()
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
        for _ in 0..25 {
            if std::fs::remove_dir_all(&self.0).is_ok() || !self.0.exists() {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    }
}

async fn setup(label: &str) -> (TempDir, SqliteStore, SessionId, SessionId) {
    let tmp = TempDir::new(label);
    let store = SqliteStore::open(tmp.path().join("data")).await.unwrap();
    let ws_dir = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();
    let ws = store
        .open_workspace(ws_dir, "ws".to_owned(), 10)
        .await
        .unwrap();
    let s1 = store
        .create_session(
            SessionId::new(format!("ses_{label}_a")).unwrap(),
            ws.id.clone(),
            "a".to_owned(),
            11,
        )
        .await
        .unwrap();
    let s2 = store
        .create_session(
            SessionId::new(format!("ses_{label}_b")).unwrap(),
            ws.id,
            "b".to_owned(),
            12,
        )
        .await
        .unwrap();
    (tmp, store, s1.id, s2.id)
}

fn sel() -> RunSelection {
    RunSelection {
        profile_id: "p1".to_owned(),
        protocol: "openai-responses".to_owned(),
        model: "m1".to_owned(),
        base_url: "http://127.0.0.1:19350".to_owned(),
    }
}

fn context_meta(
    snapshot: &HistoryCandidatesSnapshot,
    run_id: &RunId,
    included: &[(&RunId, i64, i64)],
    prompt_len: u64,
) -> TurnContextMeta {
    let included_run_ids: Vec<String> = included
        .iter()
        .map(|(id, _, _)| id.as_str().to_owned())
        .collect();
    let mut included_message_ids = Vec::new();
    for (_, u, a) in included {
        included_message_ids.push(*u);
        included_message_ids.push(*a);
    }
    let omitted_total = snapshot
        .session_total_runs
        .saturating_sub(included.len() as u64);
    TurnContextMeta {
        policy_version: CHAT_CONTEXT_POLICY_V1.to_owned(),
        history_watermark: snapshot.history_watermark.clone(),
        context_hash: auqaflow_core::sha256_hex(run_id.as_str().as_bytes()),
        max_bytes: 65536,
        max_turns: 16,
        max_estimated_tokens: 16384,
        history_bytes: 100,
        estimated_tokens: 50,
        total_input_bytes: 100 + prompt_len,
        session_total_runs: snapshot.session_total_runs,
        scanned_runs: snapshot.candidates.len() as u64,
        included_run_ids,
        included_message_ids,
        omitted_by_reason: Vec::new(),
        omitted_sample: Vec::new(),
        omitted_total,
    }
}

#[tokio::test]
async fn v4_to_v5_migration_preserves_legacy_rows_and_marks_legacy_ineligible() {
    let tmp = TempDir::new("mig-v4-v5");
    let data_dir = tmp.path().join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    {
        let conn = rusqlite::Connection::open(data_dir.join("state.db")).unwrap();
        conn.execute_batch(&format!(
            "PRAGMA foreign_keys = ON;
             CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at_ms INTEGER NOT NULL);
             {MIGRATION_V1_SQL}
             {MIGRATION_V2_SQL}
             {MIGRATION_V3_SQL}
             {MIGRATION_V4_SQL}
             INSERT INTO schema_migrations (version, applied_at_ms) VALUES (1,1),(2,2),(3,3),(4,4);
             INSERT INTO workspaces (id, root_path, display_name, created_at_ms) VALUES ('ws_legacy', 'C:/synthetic/ws', 'ws', 1);
             INSERT INTO sessions (id, workspace_id, title, created_at_ms, updated_at_ms) VALUES ('ses_legacy', 'ws_legacy', 's', 1, 1);
             INSERT INTO runs (id, session_id, request_key, request_payload, state, prompt, result_text, stop_reason, created_at_ms, last_event_seq)
                VALUES ('run_oldmock', 'ses_legacy', 'k-old', 'legacy-payload', 'succeeded', 'old prompt', 'mock: old prompt', 'completed', 2, 2);
             INSERT INTO messages (session_id, run_id, role, content, created_at_ms) VALUES ('ses_legacy', 'run_oldmock', 'user', 'old prompt', 1), ('ses_legacy', 'run_oldmock', 'assistant', 'mock: old prompt', 2);
             INSERT INTO events (run_id, seq, event_type, state, created_at_ms) VALUES ('run_oldmock', 1, 'run.queued', 'queued', 1), ('run_oldmock', 2, 'run.succeeded', 'succeeded', 2);"
        ))
        .unwrap();
    }

    let store = SqliteStore::open(data_dir).await.unwrap();
    let sid = SessionId::new("ses_legacy").unwrap();
    let snap = store
        .read_history_candidates(sid.clone(), 64)
        .await
        .unwrap();
    assert_eq!(snap.candidates.len(), 1);
    assert_eq!(
        candidate_omission_reason(&snap.candidates[0]),
        Some("legacy_mock")
    );
    let history = store.list_chat_history(sid.clone(), 0, 10).await.unwrap();
    assert_eq!(history.items.len(), 1);
    assert_eq!(history.items[0].run.prompt, "old prompt");
    assert!(history.items[0].context.is_none());
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn turn_admission_atomic_idempotent_watermark_and_active_turn_guards() {
    let (_tmp, store, s1, s2) = setup("turn-atomic").await;
    let snap0 = store.read_history_candidates(s1.clone(), 64).await.unwrap();
    assert_eq!(snap0.session_total_runs, 0);

    let rid1 = RunId::new("run_turn_1").unwrap();
    let prompt1 = "第一问🌊";
    let meta1 = context_meta(&snap0, &rid1, &[], prompt1.len() as u64);
    let rec1 = store
        .start_turn_run_record(CreateTurnRunParams {
            stream: CreateStreamRunParams {
                run_id: rid1.clone(),
                session_id: s1.clone(),
                request_key: "turn-1".to_owned(),
                request_payload: "turn-payload-1".to_owned(),
                prompt: prompt1.to_owned(),
                selection: sel(),
                now_ms: 1000,
            },
            context: TurnContextRecord {
                run_id: rid1.clone(),
                meta: meta1.clone(),
            },
        })
        .await
        .unwrap();
    assert!(rec1.created);
    store.begin_run(rid1.clone(), 1001).await.unwrap();

    // Second chat turn rejected while session has an active run (ConcurrentTurn), rolled back cleanly.
    let snap_mid = store.read_history_candidates(s1.clone(), 64).await.unwrap();
    let rid_busy = RunId::new("run_turn_busy").unwrap();
    let err = store
        .start_turn_run_record(CreateTurnRunParams {
            stream: CreateStreamRunParams {
                run_id: rid_busy.clone(),
                session_id: s1.clone(),
                request_key: "turn-busy".to_owned(),
                request_payload: "busy".to_owned(),
                prompt: "p".to_owned(),
                selection: sel(),
                now_ms: 1002,
            },
            context: TurnContextRecord {
                run_id: rid_busy.clone(),
                meta: context_meta(&snap_mid, &rid_busy, &[], 1),
            },
        })
        .await
        .unwrap_err();
    assert_eq!(err, StorageError::ConcurrentTurn);
    assert!(
        store
            .get_run_by_key(s1.clone(), "turn-busy")
            .await
            .unwrap()
            .is_none()
    );

    // Other session is not blocked by s1's active run.
    let snap_s2 = store.read_history_candidates(s2.clone(), 64).await.unwrap();
    let rid_s2 = RunId::new("run_s2_turn").unwrap();
    let rec_s2 = store
        .start_turn_run_record(CreateTurnRunParams {
            stream: CreateStreamRunParams {
                run_id: rid_s2.clone(),
                session_id: s2.clone(),
                request_key: "s2-key".to_owned(),
                request_payload: "s2-payload".to_owned(),
                prompt: "s2 prompt".to_owned(),
                selection: sel(),
                now_ms: 1003,
            },
            context: TurnContextRecord {
                run_id: rid_s2.clone(),
                meta: context_meta(&snap_s2, &rid_s2, &[], 8),
            },
        })
        .await
        .unwrap();
    assert!(rec_s2.created);

    // Cross-session text fetch rejected (scoped to session).
    assert!(
        store
            .read_history_pair_texts(s1.clone(), vec![("run_s2_turn".to_owned(), 8, 0)])
            .await
            .is_err()
    );

    // Finalize s1 run 1 with Stop -> complete, full text from segments (>32 KiB inline threshold).
    store
        .finalize_stream_run(StreamFinalizeRequest {
            run_id: rid1.clone(),
            expected: vec![RunState::Running],
            to_state: RunState::Succeeded,
            finish_reason: Some("stop".to_owned()),
            stop_reason: "completed".to_owned(),
            input_tokens: Some(12),
            output_tokens: Some(34),
            tail_text: None,
            now_ms: 1010,
        })
        .await
        .unwrap();
    // Append? finalize without tail only finalized empty output; use a separate run with segments below.
    let term_append = store
        .append_stream_batch(rid1.clone(), 0, "ignored-terminal".to_owned(), 1011)
        .await
        .unwrap();
    assert!(!term_append.appended, "terminal run rejects late append");
    let page = store
        .get_stream_output_page(rid1.clone(), 0, 1024)
        .await
        .unwrap();
    assert_eq!(page.message_status, StreamMessageStatus::Complete);

    // Build a large complete turn properly with segments before finalize.
    let snap1 = store.read_history_candidates(s1.clone(), 64).await.unwrap();
    let rid_big = RunId::new("run_turn_big").unwrap();
    let mut big_reply = String::new();
    while big_reply.len() < 50_000 {
        big_reply.push_str("雪a\"\\");
    }
    let big_prompt = "big prompt 雪";
    let snap_for_big = &snap1;
    let mut meta_big = context_meta(snap_for_big, &rid_big, &[], big_prompt.len() as u64);
    // Find user message id for included run1 if any; here include none for simple invariant.
    meta_big.omitted_total = snap1.session_total_runs;
    store
        .start_turn_run_record(CreateTurnRunParams {
            stream: CreateStreamRunParams {
                run_id: rid_big.clone(),
                session_id: s1.clone(),
                request_key: "turn-big".to_owned(),
                request_payload: "payload-big".to_owned(),
                prompt: big_prompt.to_owned(),
                selection: sel(),
                now_ms: 1020,
            },
            context: TurnContextRecord {
                run_id: rid_big.clone(),
                meta: meta_big,
            },
        })
        .await
        .unwrap();
    store.begin_run(rid_big.clone(), 1021).await.unwrap();
    let mut committed = 0u64;
    // Append in char-aligned pieces of <= 8192 bytes.
    let mut pos = 0usize;
    while pos < big_reply.len() {
        let mut end = (pos + 4000).min(big_reply.len());
        while !big_reply.is_char_boundary(end) {
            end -= 1;
        }
        let piece = &big_reply[pos..end];
        store
            .append_stream_batch(rid_big.clone(), committed, piece.to_owned(), 1022)
            .await
            .unwrap();
        committed += piece.len() as u64;
        pos = end;
    }
    store
        .finalize_stream_run(StreamFinalizeRequest {
            run_id: rid_big.clone(),
            expected: vec![RunState::Running],
            to_state: RunState::Succeeded,
            finish_reason: Some("stop".to_owned()),
            stop_reason: "completed".to_owned(),
            input_tokens: Some(5),
            output_tokens: Some(100),
            tail_text: None,
            now_ms: 1030,
        })
        .await
        .unwrap();
    let run_big = store
        .get_run_with_messages(rid_big.clone(), 0, 5)
        .await
        .unwrap()
        .0;
    assert!(
        run_big.result_text.is_none(),
        "over-32KiB text omitted inline"
    );
    assert_eq!(run_big.output_bytes, big_reply.len() as u64);

    // Candidate metadata has exact byte counts without inline truncation, pair text returns full reply.
    let snap_after = store.read_history_candidates(s1.clone(), 64).await.unwrap();
    let big_cand = snap_after
        .candidates
        .iter()
        .find(|c| c.run_id == rid_big.as_str())
        .unwrap();
    assert_eq!(big_cand.assistant_bytes, big_reply.len() as u64);
    assert_eq!(candidate_omission_reason(big_cand), None);
    let texts = store
        .read_history_pair_texts(
            s1.clone(),
            vec![(
                rid_big.as_str().to_owned(),
                big_prompt.len() as u64,
                big_reply.len() as u64,
            )],
        )
        .await
        .unwrap();
    assert_eq!(texts.len(), 1);
    assert_eq!(texts[0].prompt, big_prompt);
    assert_eq!(
        texts[0].assistant_text, big_reply,
        "full >32KiB assistant text from segments"
    );

    // Stale watermark rejected and rolled back.
    let mut bad_meta = context_meta(&snap_after, &RunId::new("run_stale_wm").unwrap(), &[], 1);
    bad_meta.history_watermark = "0".repeat(64);
    let bad_id = RunId::new("run_stale_wm").unwrap();
    bad_meta.context_hash = "a".repeat(64);
    let stale_res = store
        .start_turn_run_record(CreateTurnRunParams {
            stream: CreateStreamRunParams {
                run_id: bad_id.clone(),
                session_id: s1.clone(),
                request_key: "stale-wm".to_owned(),
                request_payload: "stale-payload".to_owned(),
                prompt: "p".to_owned(),
                selection: sel(),
                now_ms: 1040,
            },
            context: TurnContextRecord {
                run_id: bad_id.clone(),
                meta: bad_meta,
            },
        })
        .await;
    assert_eq!(stale_res.unwrap_err(), StorageError::HistoryChanged);
    assert!(
        store
            .get_run_by_key(s1.clone(), "stale-wm")
            .await
            .unwrap()
            .is_none()
    );
    assert!(store.get_turn_context(bad_id).await.unwrap().is_none());

    // Exact replay returns original context even after later turns exist.
    let replay_meta = context_meta(&snap0, &rid1, &[], prompt1.len() as u64);
    let replay = store
        .start_turn_run_record(CreateTurnRunParams {
            stream: CreateStreamRunParams {
                run_id: RunId::new("run_should_not_matter").unwrap(),
                session_id: s1.clone(),
                request_key: "turn-1".to_owned(),
                request_payload: "turn-payload-1".to_owned(),
                prompt: prompt1.to_owned(),
                selection: sel(),
                now_ms: 2000,
            },
            context: TurnContextRecord {
                run_id: rid1.clone(),
                meta: replay_meta,
            },
        })
        .await
        .unwrap();
    assert!(!replay.created);
    assert_eq!(replay.run.id, rid1);
    assert_eq!(
        replay.context.meta, meta1,
        "original persisted context returned"
    );

    // Conflict on same key different payload.
    let conflict = store
        .start_turn_run_record(CreateTurnRunParams {
            stream: CreateStreamRunParams {
                run_id: RunId::new("run_conflict_k").unwrap(),
                session_id: s1.clone(),
                request_key: "turn-1".to_owned(),
                request_payload: "DIFFERENT".to_owned(),
                prompt: prompt1.to_owned(),
                selection: sel(),
                now_ms: 2001,
            },
            context: TurnContextRecord {
                run_id: rid1.clone(),
                meta: meta1,
            },
        })
        .await
        .unwrap_err();
    assert_eq!(conflict, StorageError::IdempotencyConflict);

    // History paging: newest page from end, chronological within page, offsets advance.
    let p1 = store.list_chat_history(s1.clone(), 0, 1).await.unwrap();
    assert_eq!(p1.items.len(), 1);
    assert!(p1.has_more);
    assert_eq!(p1.next_offset, Some(1));
    let p2 = store.list_chat_history(s1.clone(), 1, 1).await.unwrap();
    assert_ne!(p1.items[0].run.id, p2.items[0].run.id);
    assert!(p1.items[0].run.created_at_ms >= p2.items[0].run.created_at_ms);

    store.shutdown().await.unwrap();
}
