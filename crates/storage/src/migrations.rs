use std::collections::HashSet;
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::Connection;

use auqaflow_core::StorageError;

const MIGRATIONS: &[(i64, &str)] = &[
    (1, MIGRATION_V1),
    (2, MIGRATION_V2),
    (3, MIGRATION_V3),
    (4, MIGRATION_V4),
    (5, MIGRATION_V5),
];

const MIGRATION_V1: &str = r#"
CREATE TABLE workspaces (
    id TEXT PRIMARY KEY,
    root_path TEXT NOT NULL UNIQUE,
    display_name TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);

CREATE TABLE sessions (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    title TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
CREATE INDEX idx_sessions_workspace ON sessions(workspace_id, created_at_ms);

CREATE TABLE runs (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    request_key TEXT NOT NULL,
    request_payload TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('queued','running','succeeded','failed','cancelled','interrupted')),
    prompt TEXT NOT NULL,
    result_text TEXT,
    stop_reason TEXT,
    created_at_ms INTEGER NOT NULL,
    started_at_ms INTEGER,
    finished_at_ms INTEGER,
    last_event_seq INTEGER NOT NULL CHECK(last_event_seq >= 1),
    UNIQUE(session_id, request_key)
);
CREATE INDEX idx_runs_session ON runs(session_id, created_at_ms);
CREATE INDEX idx_runs_active ON runs(state) WHERE state IN ('queued','running');

CREATE TABLE messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    run_id TEXT REFERENCES runs(id) ON DELETE CASCADE,
    role TEXT NOT NULL CHECK(role IN ('system','user','assistant')),
    content TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);
CREATE INDEX idx_messages_session ON messages(session_id, id);
CREATE INDEX idx_messages_run ON messages(run_id, id);

CREATE TABLE events (
    run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    seq INTEGER NOT NULL CHECK(seq >= 1),
    event_type TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('queued','running','succeeded','failed','cancelled','interrupted')),
    message_role TEXT CHECK(message_role IS NULL OR message_role IN ('system','user','assistant')),
    message_content TEXT,
    detail TEXT,
    created_at_ms INTEGER NOT NULL,
    PRIMARY KEY(run_id, seq)
);
"#;

pub const MIGRATION_V1_SQL: &str = MIGRATION_V1;
pub const MIGRATION_V2_SQL: &str = MIGRATION_V2;
pub const MIGRATION_V3_SQL: &str = MIGRATION_V3;
pub const MIGRATION_V4_SQL: &str = MIGRATION_V4;
pub const MIGRATION_V5_SQL: &str = MIGRATION_V5;

const MIGRATION_V2: &str = r#"
CREATE TABLE provider_profiles (
    id TEXT PRIMARY KEY,
    protocol TEXT NOT NULL CHECK(protocol IN ('openai-responses','openai-chat','anthropic-messages','gemini-generate-content','mock')),
    base_url TEXT NOT NULL,
    model TEXT NOT NULL,
    timeout_ms INTEGER NOT NULL CHECK(timeout_ms >= 1 AND timeout_ms <= 600000),
    cap_streaming INTEGER CHECK(cap_streaming IS NULL OR cap_streaming IN (0, 1)),
    cap_tool_use INTEGER CHECK(cap_tool_use IS NULL OR cap_tool_use IN (0, 1)),
    cap_parallel_tool_calls INTEGER CHECK(cap_parallel_tool_calls IS NULL OR cap_parallel_tool_calls IN (0, 1)),
    cap_model_discovery INTEGER CHECK(cap_model_discovery IS NULL OR cap_model_discovery IN (0, 1)),
    cap_usage INTEGER CHECK(cap_usage IS NULL OR cap_usage IN (0, 1)),
    credential_ref TEXT,
    credential_base_url TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    CHECK (
        (credential_ref IS NULL AND credential_base_url IS NULL)
        OR (credential_ref IS NOT NULL AND credential_base_url IS NOT NULL)
    )
);
CREATE INDEX idx_provider_profiles_updated ON provider_profiles(updated_at_ms DESC, id ASC);
"#;

const MIGRATION_V3: &str = r#"
ALTER TABLE provider_profiles ADD COLUMN revision TEXT NOT NULL DEFAULT '';
UPDATE provider_profiles SET revision = lower(hex(randomblob(16))) WHERE revision = '';

CREATE TABLE vault_ref_journal (
    ref_suffix TEXT PRIMARY KEY,
    profile_id TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('pending_write','active','cleanup_pending')),
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
CREATE INDEX idx_vault_ref_journal_state ON vault_ref_journal(state);

INSERT INTO vault_ref_journal (ref_suffix, profile_id, state, created_at_ms, updated_at_ms)
SELECT credential_ref, id, 'active', created_at_ms, updated_at_ms
FROM provider_profiles
WHERE credential_ref IS NOT NULL;
"#;

const MIGRATION_V4: &str = r#"
ALTER TABLE runs ADD COLUMN selection_profile_id TEXT;
ALTER TABLE runs ADD COLUMN selection_protocol TEXT;
ALTER TABLE runs ADD COLUMN selection_model TEXT;
ALTER TABLE runs ADD COLUMN selection_base_url TEXT;
ALTER TABLE runs ADD COLUMN finish_reason TEXT;
ALTER TABLE runs ADD COLUMN input_tokens INTEGER;
ALTER TABLE runs ADD COLUMN output_tokens INTEGER;
ALTER TABLE runs ADD COLUMN output_bytes INTEGER NOT NULL DEFAULT 0;

ALTER TABLE events ADD COLUMN byte_offset INTEGER;

CREATE TABLE run_streams (
    run_id TEXT PRIMARY KEY REFERENCES runs(id) ON DELETE CASCADE,
    message_id INTEGER NOT NULL UNIQUE,
    message_status TEXT NOT NULL CHECK(message_status IN ('in_progress','complete','partial')),
    total_bytes INTEGER NOT NULL DEFAULT 0 CHECK(total_bytes >= 0),
    finish_reason TEXT
);

CREATE TABLE run_stream_segments (
    run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    byte_offset INTEGER NOT NULL CHECK(byte_offset >= 0),
    byte_len INTEGER NOT NULL CHECK(byte_len > 0),
    content TEXT NOT NULL,
    event_seq INTEGER NOT NULL,
    created_at_ms INTEGER NOT NULL,
    PRIMARY KEY(run_id, byte_offset),
    UNIQUE(run_id, event_seq)
);
"#;

const MIGRATION_V5: &str = r#"
CREATE TABLE turn_contexts (
    run_id TEXT PRIMARY KEY REFERENCES runs(id) ON DELETE CASCADE,
    policy_version TEXT NOT NULL,
    history_watermark TEXT NOT NULL,
    context_hash TEXT NOT NULL,
    max_bytes INTEGER NOT NULL,
    max_turns INTEGER NOT NULL,
    max_estimated_tokens INTEGER NOT NULL,
    history_bytes INTEGER NOT NULL,
    estimated_tokens INTEGER NOT NULL,
    total_input_bytes INTEGER NOT NULL,
    session_total_runs INTEGER NOT NULL,
    scanned_runs INTEGER NOT NULL,
    included_run_ids TEXT NOT NULL,
    included_message_ids TEXT NOT NULL,
    omitted_by_reason TEXT NOT NULL,
    omitted_sample TEXT NOT NULL,
    omitted_total INTEGER NOT NULL
);
"#;

pub fn apply_migrations(conn: &mut Connection) -> Result<(), StorageError> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS schema_migrations (version INTEGER PRIMARY KEY, applied_at_ms INTEGER NOT NULL);",
    )
    .map_err(db_err)?;

    let mut stmt = conn
        .prepare("SELECT version FROM schema_migrations")
        .map_err(db_err)?;
    let applied: HashSet<i64> = stmt
        .query_map([], |row| row.get::<_, i64>(0))
        .map_err(db_err)?
        .collect::<Result<HashSet<_>, _>>()
        .map_err(db_err)?;
    drop(stmt);

    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis().min(i64::MAX as u128) as i64);

    for (version, sql) in MIGRATIONS {
        if applied.contains(version) {
            continue;
        }
        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(db_err)?;
        tx.execute_batch(sql).map_err(db_err)?;
        tx.execute(
            "INSERT INTO schema_migrations (version, applied_at_ms) VALUES (?1, ?2)",
            rusqlite::params![version, now_ms],
        )
        .map_err(db_err)?;
        tx.commit().map_err(db_err)?;
    }

    Ok(())
}

pub(crate) fn db_err(error: rusqlite::Error) -> StorageError {
    if let rusqlite::Error::SqliteFailure(code, _) = &error
        && matches!(
            code.code,
            rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
        )
    {
        return StorageError::Busy;
    }
    StorageError::Backend(format!("sqlite error: {error}"))
}
