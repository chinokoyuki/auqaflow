use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, params};

use auqaflow_core::{
    DomainError, DurableEvent, EventPage, Role, Run, RunEventKind, RunId, RunState, Session,
    SessionId, StorageError, StoredMessage, Workspace, WorkspaceId,
};

use crate::migrations::db_err;

pub const RUN_COLS: &str = "id, session_id, request_key, request_payload, state, prompt, result_text, stop_reason, created_at_ms, started_at_ms, finished_at_ms, last_event_seq";
pub const SESSION_COLS: &str = "id, workspace_id, title, created_at_ms, updated_at_ms";
pub const EVENT_COLS: &str =
    "run_id, seq, event_type, state, message_role, message_content, detail, created_at_ms";
pub const MESSAGE_COLS: &str = "id, session_id, run_id, role, content, created_at_ms";

pub(crate) fn conv_err(index: usize, message: impl Into<String>) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(
        index,
        rusqlite::types::Type::Text,
        Box::new(SimpleError(message.into())),
    )
}

#[derive(Debug)]
struct SimpleError(String);

impl std::fmt::Display for SimpleError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for SimpleError {}

fn map_domain<T>(index: usize, value: Result<T, DomainError>) -> rusqlite::Result<T> {
    value.map_err(|error| conv_err(index, error.to_string()))
}

pub fn run_from_row(row: &Row<'_>) -> rusqlite::Result<Run> {
    let id_str: String = row.get(0)?;
    let session_str: String = row.get(1)?;
    let state_str: String = row.get(4)?;
    Ok(Run {
        id: map_domain(0, RunId::new(id_str))?,
        session_id: map_domain(1, SessionId::new(session_str))?,
        request_key: row.get(2)?,
        request_payload: row.get(3)?,
        state: RunState::from_label(&state_str).ok_or_else(|| conv_err(4, "unknown run state"))?,
        prompt: row.get(5)?,
        result_text: row.get(6)?,
        stop_reason: row.get(7)?,
        created_at_ms: row.get(8)?,
        started_at_ms: row.get(9)?,
        finished_at_ms: row.get(10)?,
        last_event_seq: u64::try_from(row.get::<_, i64>(11)?)
            .map_err(|_| conv_err(11, "negative last_event_seq"))?,
    })
}

pub fn session_from_row(row: &Row<'_>) -> rusqlite::Result<Session> {
    let id_str: String = row.get(0)?;
    let workspace_str: String = row.get(1)?;
    Ok(Session {
        id: map_domain(0, SessionId::new(id_str))?,
        workspace_id: map_domain(1, WorkspaceId::new(workspace_str))?,
        title: row.get(2)?,
        created_at_ms: row.get(3)?,
        updated_at_ms: row.get(4)?,
    })
}

pub fn event_from_row(row: &Row<'_>) -> rusqlite::Result<DurableEvent> {
    let run_str: String = row.get(0)?;
    let kind_str: String = row.get(2)?;
    let state_str: String = row.get(3)?;
    let role_str: Option<String> = row.get(4)?;
    let role = match role_str {
        Some(text) => Some(Role::from_label(&text).ok_or_else(|| conv_err(4, "unknown role"))?),
        None => None,
    };
    Ok(DurableEvent {
        run_id: map_domain(0, RunId::new(run_str))?,
        seq: u64::try_from(row.get::<_, i64>(1)?).map_err(|_| conv_err(1, "negative seq"))?,
        kind: RunEventKind::from_label(&kind_str)
            .ok_or_else(|| conv_err(2, "unknown event type"))?,
        state: RunState::from_label(&state_str).ok_or_else(|| conv_err(3, "unknown state"))?,
        message_role: role,
        message_content: row.get(5)?,
        detail: row.get(6)?,
        created_at_ms: row.get(7)?,
    })
}

pub fn message_from_row(row: &Row<'_>) -> rusqlite::Result<StoredMessage> {
    let session_str: String = row.get(1)?;
    let run_str: Option<String> = row.get(2)?;
    let role_str: String = row.get(3)?;
    Ok(StoredMessage {
        id: row.get(0)?,
        session_id: map_domain(1, SessionId::new(session_str))?,
        run_id: run_str.map(|s| map_domain(2, RunId::new(s))).transpose()?,
        role: Role::from_label(&role_str).ok_or_else(|| conv_err(3, "unknown role"))?,
        content: row.get(4)?,
        created_at_ms: row.get(5)?,
    })
}

pub(crate) fn immediate<'c>(
    conn: &'c mut Connection,
) -> Result<rusqlite::Transaction<'c>, StorageError> {
    conn.transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(db_err)
}

pub fn fetch_run(conn: &Connection, run_id: &str) -> Result<Run, StorageError> {
    let sql = format!("SELECT {RUN_COLS} FROM runs WHERE id = ?1");
    conn.query_row(&sql, params![run_id], run_from_row)
        .map_err(|error| match error {
            rusqlite::Error::QueryReturnedNoRows => StorageError::NotFound("run"),
            other => db_err(other),
        })
}

pub fn open_workspace_sql(
    conn: &mut Connection,
    id: String,
    root_path: &std::path::Path,
    display_name: &str,
    now_ms: i64,
) -> Result<Workspace, StorageError> {
    let path_str = root_path
        .to_str()
        .ok_or_else(|| StorageError::Backend("workspace path is not valid UTF-8".to_owned()))?;
    let tx = immediate(conn)?;
    tx.execute(
        "INSERT INTO workspaces (id, root_path, display_name, created_at_ms) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(root_path) DO UPDATE SET display_name = excluded.display_name",
        params![id, path_str, display_name, now_ms],
    )
    .map_err(db_err)?;
    let workspace = tx
        .query_row(
            "SELECT id, root_path, display_name, created_at_ms FROM workspaces WHERE root_path = ?1",
            params![path_str],
            |row| {
                let id_str: String = row.get(0)?;
                let raw_path: String = row.get(1)?;
                Ok((
                    id_str,
                    raw_path,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(3)?,
                ))
            },
        )
        .map_err(db_err)?;
    let workspace_id =
        WorkspaceId::new(workspace.0).map_err(|e| StorageError::Backend(e.to_string()))?;
    let result = Workspace {
        id: workspace_id,
        root_path: std::path::PathBuf::from(workspace.1),
        display_name: workspace.2,
        created_at_ms: workspace.3,
    };
    tx.commit().map_err(db_err)?;
    Ok(result)
}

pub fn create_session_sql(
    conn: &mut Connection,
    session_id: SessionId,
    workspace_id: &WorkspaceId,
    title: &str,
    now_ms: i64,
) -> Result<Session, StorageError> {
    let tx = immediate(conn)?;
    let exists: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM workspaces WHERE id = ?1)",
            params![workspace_id.as_str()],
            |row| row.get(0),
        )
        .map_err(db_err)?;
    if !exists {
        return Err(StorageError::NotFound("workspace"));
    }
    tx.execute(
        "INSERT INTO sessions (id, workspace_id, title, created_at_ms, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?4)",
        params![session_id.as_str(), workspace_id.as_str(), title, now_ms],
    )
    .map_err(db_err)?;
    tx.commit().map_err(db_err)?;
    Ok(Session {
        id: session_id,
        workspace_id: workspace_id.clone(),
        title: title.to_owned(),
        created_at_ms: now_ms,
        updated_at_ms: now_ms,
    })
}

pub fn list_sessions_sql(
    conn: &Connection,
    workspace_id: Option<&WorkspaceId>,
    limit: u32,
) -> Result<Vec<Session>, StorageError> {
    let limit_i = i64::from(limit.clamp(1, 100));
    let sql = if workspace_id.is_some() {
        format!(
            "SELECT {SESSION_COLS} FROM sessions WHERE workspace_id = ?1 ORDER BY created_at_ms DESC, rowid DESC LIMIT ?2"
        )
    } else {
        format!(
            "SELECT {SESSION_COLS} FROM sessions ORDER BY created_at_ms DESC, rowid DESC LIMIT ?2"
        )
    };
    let mut stmt = conn.prepare(&sql).map_err(db_err)?;
    let ws_str = workspace_id
        .map(|w| w.as_str().to_owned())
        .unwrap_or_default();
    let rows = stmt
        .query_map(params![ws_str, limit_i], session_from_row)
        .map_err(db_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(db_err)?;
    Ok(rows)
}

pub fn start_run_sql(
    conn: &mut Connection,
    params_in: &auqaflow_core::CreateRunParams,
    event_type: &str,
) -> Result<auqaflow_core::StartRunRecord, StorageError> {
    let tx = immediate(conn)?;
    let session_exists: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sessions WHERE id = ?1)",
            params![params_in.session_id.as_str()],
            |row| row.get(0),
        )
        .map_err(db_err)?;
    if !session_exists {
        return Err(StorageError::NotFound("session"));
    }

    let existing_sql =
        format!("SELECT {RUN_COLS} FROM runs WHERE session_id = ?1 AND request_key = ?2");
    let existing: Option<Run> = tx
        .query_row(
            &existing_sql,
            params![params_in.session_id.as_str(), params_in.request_key],
            run_from_row,
        )
        .optional()
        .map_err(db_err)?;

    if let Some(existing_run) = existing {
        if existing_run.request_payload != params_in.request_payload {
            return Err(StorageError::IdempotencyConflict);
        }
        return Ok(auqaflow_core::StartRunRecord {
            run: existing_run,
            created: false,
        });
    }

    tx.execute(
        "INSERT INTO runs (id, session_id, request_key, request_payload, state, prompt, created_at_ms, last_event_seq)
         VALUES (?1, ?2, ?3, ?4, 'queued', ?5, ?6, 1)",
        params![
            params_in.run_id.as_str(),
            params_in.session_id.as_str(),
            params_in.request_key,
            params_in.request_payload,
            params_in.prompt,
            params_in.now_ms
        ],
    )
    .map_err(db_err)?;

    tx.execute(
        "INSERT INTO messages (session_id, run_id, role, content, created_at_ms) VALUES (?1, ?2, 'user', ?3, ?4)",
        params![
            params_in.session_id.as_str(),
            params_in.run_id.as_str(),
            params_in.prompt,
            params_in.now_ms
        ],
    )
    .map_err(db_err)?;

    tx.execute(
        "INSERT INTO events (run_id, seq, event_type, state, created_at_ms) VALUES (?1, 1, ?2, 'queued', ?3)",
        params![params_in.run_id.as_str(), event_type, params_in.now_ms],
    )
    .map_err(db_err)?;

    tx.commit().map_err(db_err)?;

    Ok(auqaflow_core::StartRunRecord {
        run: Run {
            id: params_in.run_id.clone(),
            session_id: params_in.session_id.clone(),
            request_key: params_in.request_key.clone(),
            request_payload: params_in.request_payload.clone(),
            prompt: params_in.prompt.clone(),
            state: RunState::Queued,
            stop_reason: None,
            result_text: None,
            created_at_ms: params_in.now_ms,
            started_at_ms: None,
            finished_at_ms: None,
            last_event_seq: 1,
        },
        created: true,
    })
}

pub struct TransitionSpec {
    pub expected: Vec<RunState>,
    pub to_state: RunState,
    pub stop_reason: Option<String>,
    pub result_text: Option<String>,
    pub set_started: bool,
    pub set_finished: bool,
    pub event_type: &'static str,
    pub detail: Option<String>,
    pub message_role: Option<Role>,
    pub message_content: Option<String>,
    pub insert_message: bool,
    pub now_ms: i64,
}

pub fn transition_run_sql(
    conn: &mut Connection,
    run_id: &RunId,
    spec: &TransitionSpec,
) -> Result<Option<Run>, StorageError> {
    let tx = immediate(conn)?;
    let run_sql = format!("SELECT {RUN_COLS} FROM runs WHERE id = ?1");
    let current: Option<Run> = tx
        .query_row(&run_sql, params![run_id.as_str()], run_from_row)
        .optional()
        .map_err(db_err)?;
    let Some(current) = current else {
        return Err(StorageError::NotFound("run"));
    };

    if !spec.expected.contains(&current.state) {
        return Ok(None);
    }

    let next_seq = current
        .last_event_seq
        .checked_add(1)
        .ok_or_else(|| StorageError::Backend("event sequence overflow".to_owned()))?;
    let next_seq_i64 = i64::try_from(next_seq)
        .map_err(|_| StorageError::Backend("event sequence overflow".to_owned()))?;
    let current_seq_i64 = i64::try_from(current.last_event_seq)
        .map_err(|_| StorageError::Backend("invalid sequence".to_owned()))?;

    let changed = tx
        .execute(
            "UPDATE runs SET state = ?1, stop_reason = ?2, result_text = COALESCE(?3, result_text),
                started_at_ms = CASE WHEN ?4 = 1 THEN COALESCE(started_at_ms, ?5) ELSE started_at_ms END,
                finished_at_ms = CASE WHEN ?6 = 1 THEN ?5 ELSE finished_at_ms END,
                last_event_seq = ?7
             WHERE id = ?8 AND last_event_seq = ?9 AND state = ?10",
            params![
                spec.to_state.as_str(),
                spec.stop_reason,
                spec.result_text,
                i64::from(spec.set_started),
                spec.now_ms,
                i64::from(spec.set_finished),
                next_seq_i64,
                run_id.as_str(),
                current_seq_i64,
                current.state.as_str(),
            ],
        )
        .map_err(db_err)?;
    if changed != 1 {
        return Ok(None);
    }

    if spec.insert_message
        && let Some(content) = &spec.message_content
    {
        tx.execute(
                "INSERT INTO messages (session_id, run_id, role, content, created_at_ms) VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    current.session_id.as_str(),
                    run_id.as_str(),
                    spec.message_role.unwrap_or(Role::Assistant).as_str(),
                    content,
                    spec.now_ms
                ],
            )
            .map_err(db_err)?;
    }

    tx.execute(
        "INSERT INTO events (run_id, seq, event_type, state, message_role, message_content, detail, created_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            run_id.as_str(),
            next_seq_i64,
            spec.event_type,
            spec.to_state.as_str(),
            spec.message_role.map(Role::as_str),
            spec.message_content,
            spec.detail,
            spec.now_ms
        ],
    )
    .map_err(db_err)?;

    let updated = Run {
        id: current.id.clone(),
        session_id: current.session_id.clone(),
        request_key: current.request_key.clone(),
        request_payload: current.request_payload.clone(),
        prompt: current.prompt.clone(),
        state: spec.to_state,
        stop_reason: spec.stop_reason.clone().or(current.stop_reason),
        result_text: spec.result_text.clone().or(current.result_text),
        created_at_ms: current.created_at_ms,
        started_at_ms: if spec.set_started {
            Some(current.started_at_ms.unwrap_or(spec.now_ms))
        } else {
            current.started_at_ms
        },
        finished_at_ms: if spec.set_finished {
            Some(spec.now_ms)
        } else {
            current.finished_at_ms
        },
        last_event_seq: next_seq,
    };

    tx.commit().map_err(db_err)?;
    Ok(Some(updated))
}

pub fn cancel_run_sql(
    conn: &mut Connection,
    run_id: &RunId,
    reason: &str,
    now_ms: i64,
) -> Result<Run, StorageError> {
    let spec = TransitionSpec {
        expected: vec![RunState::Queued, RunState::Running],
        to_state: RunState::Cancelled,
        stop_reason: Some(reason.to_owned()),
        result_text: None,
        set_started: false,
        set_finished: true,
        event_type: "run.cancelled",
        detail: Some(reason.to_owned()),
        message_role: None,
        message_content: None,
        insert_message: false,
        now_ms,
    };
    if let Some(updated) = transition_run_sql(conn, run_id, &spec)? {
        return Ok(updated);
    }
    fetch_run(conn, run_id.as_str())
}

pub fn recover_interrupted_sql(conn: &mut Connection, now_ms: i64) -> Result<u32, StorageError> {
    let ids: Vec<String> = {
        let mut stmt = conn
            .prepare("SELECT id FROM runs WHERE state IN ('queued', 'running') ORDER BY created_at_ms ASC, rowid ASC")
            .map_err(db_err)?;

        stmt.query_map([], |row| row.get::<_, String>(0))
            .map_err(db_err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(db_err)?
    };

    let mut recovered = 0u32;
    for id_str in ids {
        let run_id = RunId::new(id_str).map_err(|e| StorageError::Backend(e.to_string()))?;
        let spec = TransitionSpec {
            expected: vec![RunState::Queued, RunState::Running],
            to_state: RunState::Interrupted,
            stop_reason: Some("interrupted_by_daemon_restart".to_owned()),
            result_text: None,
            set_started: false,
            set_finished: true,
            event_type: "run.interrupted",
            detail: Some("interrupted_by_daemon_restart".to_owned()),
            message_role: None,
            message_content: None,
            insert_message: false,
            now_ms,
        };
        if transition_run_sql(conn, &run_id, &spec)?.is_some() {
            recovered += 1;
        }
    }
    Ok(recovered)
}

pub fn events_page_sql(
    conn: &mut Connection,
    run_id: &RunId,
    after_seq: u64,
    limit: u32,
    max_bytes: usize,
) -> Result<EventPage, StorageError> {
    let tx = conn.transaction().map_err(db_err)?;
    let run = fetch_run(&tx, run_id.as_str())?;
    if after_seq > run.last_event_seq {
        return Err(StorageError::InvalidCursor {
            cursor: after_seq,
            tail: run.last_event_seq,
        });
    }

    let fetch_limit = i64::from(limit.clamp(1, 100)) + 1;
    let after_i64 = i64::try_from(after_seq).map_err(|_| StorageError::InvalidCursor {
        cursor: after_seq,
        tail: run.last_event_seq,
    })?;
    let sql = format!(
        "SELECT {EVENT_COLS} FROM events WHERE run_id = ?1 AND seq > ?2 ORDER BY seq ASC LIMIT ?3"
    );
    let mut stmt = tx.prepare(&sql).map_err(db_err)?;
    let fetched: Vec<DurableEvent> = stmt
        .query_map(
            params![run_id.as_str(), after_i64, fetch_limit],
            event_from_row,
        )
        .map_err(db_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(db_err)?;
    drop(stmt);

    let budget = max_bytes.max(1024);
    let mut events: Vec<DurableEvent> = Vec::new();
    let mut used = 128usize;
    for candidate in &fetched {
        if events.len() >= limit as usize {
            break;
        }
        let size = 128
            + candidate.kind.as_str().len()
            + candidate.detail.as_deref().map_or(0, str::len)
            + candidate.message_content.as_deref().map_or(0, str::len);
        if !events.is_empty() && used.saturating_add(size) > budget {
            break;
        }
        used = used.saturating_add(size);
        events.push(candidate.clone());
    }

    let has_more = events.len() < fetched.len();
    let next_cursor = events.last().map_or(after_seq, |event| event.seq);
    let result = EventPage {
        run_id: run_id.clone(),
        events,
        next_cursor,
        tail_seq: run.last_event_seq,
        has_more,
    };
    tx.commit().map_err(db_err)?;
    Ok(result)
}

pub fn get_session_detail_sql(
    conn: &mut Connection,
    session_id: &SessionId,
    runs_offset: u32,
    runs_limit: u32,
    messages_offset: u32,
    messages_limit: u32,
) -> Result<(Session, Vec<Run>, Vec<StoredMessage>), StorageError> {
    let tx = conn.transaction().map_err(db_err)?;
    let session_sql = format!("SELECT {SESSION_COLS} FROM sessions WHERE id = ?1");
    let session: Option<Session> = tx
        .query_row(&session_sql, params![session_id.as_str()], session_from_row)
        .optional()
        .map_err(db_err)?;
    let Some(session) = session else {
        return Err(StorageError::NotFound("session"));
    };

    let runs_sql = format!(
        "SELECT {RUN_COLS} FROM runs WHERE session_id = ?1 ORDER BY created_at_ms ASC, rowid ASC LIMIT ?2 OFFSET ?3"
    );
    let runs: Vec<Run> = {
        let mut stmt = tx.prepare(&runs_sql).map_err(db_err)?;
        stmt.query_map(
            params![
                session_id.as_str(),
                i64::from(runs_limit.clamp(1, 200)),
                i64::from(runs_offset)
            ],
            run_from_row,
        )
        .map_err(db_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(db_err)?
    };

    let messages_sql = format!(
        "SELECT {MESSAGE_COLS} FROM messages WHERE session_id = ?1 ORDER BY id ASC LIMIT ?2 OFFSET ?3"
    );
    let messages: Vec<StoredMessage> = {
        let mut stmt = tx.prepare(&messages_sql).map_err(db_err)?;
        stmt.query_map(
            params![
                session_id.as_str(),
                i64::from(messages_limit.clamp(1, 200)),
                i64::from(messages_offset)
            ],
            message_from_row,
        )
        .map_err(db_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(db_err)?
    };

    tx.commit().map_err(db_err)?;
    Ok((session, runs, messages))
}

pub fn get_run_detail_sql(
    conn: &mut Connection,
    run_id: &RunId,
    messages_offset: u32,
    messages_limit: u32,
) -> Result<(Run, Vec<StoredMessage>), StorageError> {
    let tx = conn.transaction().map_err(db_err)?;
    let run = fetch_run(&tx, run_id.as_str())?;
    let sql = format!(
        "SELECT {MESSAGE_COLS} FROM messages WHERE run_id = ?1 ORDER BY id ASC LIMIT ?2 OFFSET ?3"
    );
    let messages: Vec<StoredMessage> = {
        let mut stmt = tx.prepare(&sql).map_err(db_err)?;
        stmt.query_map(
            params![
                run_id.as_str(),
                i64::from(messages_limit.clamp(1, 200)),
                i64::from(messages_offset)
            ],
            message_from_row,
        )
        .map_err(db_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(db_err)?
    };
    tx.commit().map_err(db_err)?;
    Ok((run, messages))
}
