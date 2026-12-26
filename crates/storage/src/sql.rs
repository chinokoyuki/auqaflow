use rusqlite::{Connection, OptionalExtension, Row, Transaction, TransactionBehavior, params};

use auqaflow_core::{
    CreateStreamRunParams, DomainError, DurableEvent, EventPage, MAX_STREAM_SEGMENT_BYTES, Role,
    Run, RunEventKind, RunId, RunSelection, RunState, SNAPSHOT_INLINE_TEXT_MAX_BYTES, Session,
    SessionId, StartRunRecord, StorageError, StoredMessage, StreamBatchCommit,
    StreamFinalizeRequest, StreamMessageStatus, StreamOutputPage, Workspace, WorkspaceId,
};

use crate::migrations::db_err;

pub const RUN_COLS: &str = "id, session_id, request_key, request_payload, state, prompt, result_text, stop_reason, created_at_ms, started_at_ms, finished_at_ms, last_event_seq, selection_profile_id, selection_protocol, selection_model, selection_base_url, finish_reason, input_tokens, output_tokens, output_bytes";
pub const SESSION_COLS: &str = "id, workspace_id, title, created_at_ms, updated_at_ms";
pub const EVENT_COLS: &str = "run_id, seq, event_type, state, message_role, message_content, detail, created_at_ms, byte_offset";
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
        selection: match row.get::<_, Option<String>>(12)? {
            Some(profile_id) => Some(RunSelection {
                profile_id,
                protocol: row.get::<_, Option<String>>(13)?.unwrap_or_default(),
                model: row.get::<_, Option<String>>(14)?.unwrap_or_default(),
                base_url: row.get::<_, Option<String>>(15)?.unwrap_or_default(),
            }),
            None => None,
        },
        finish_reason: row.get(16)?,
        input_tokens: row
            .get::<_, Option<i64>>(17)?
            .map(|v| u32::try_from(v).map_err(|_| conv_err(17, "invalid input_tokens")))
            .transpose()?,
        output_tokens: row
            .get::<_, Option<i64>>(18)?
            .map(|v| u32::try_from(v).map_err(|_| conv_err(18, "invalid output_tokens")))
            .transpose()?,
        output_bytes: u64::try_from(row.get::<_, i64>(19)?)
            .map_err(|_| conv_err(19, "negative output_bytes"))?,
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
        byte_offset: row
            .get::<_, Option<i64>>(8)?
            .map(|v| u64::try_from(v).map_err(|_| conv_err(8, "negative byte_offset")))
            .transpose()?,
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

    let created_run = fetch_run(&tx, params_in.run_id.as_str())?;
    tx.commit().map_err(db_err)?;

    Ok(auqaflow_core::StartRunRecord {
        run: created_run,
        created: true,
    })
}

pub fn get_run_by_key_sql(
    conn: &Connection,
    session_id: &SessionId,
    request_key: &str,
) -> Result<Option<Run>, StorageError> {
    let sql = format!("SELECT {RUN_COLS} FROM runs WHERE session_id = ?1 AND request_key = ?2");
    conn.query_row(
        &sql,
        params![session_id.as_str(), request_key],
        run_from_row,
    )
    .optional()
    .map_err(db_err)
}

pub fn start_stream_run_sql(
    conn: &mut Connection,
    params_in: &CreateStreamRunParams,
) -> Result<StartRunRecord, StorageError> {
    let tx = immediate(conn)?;
    let record = start_stream_run_tx(&tx, params_in)?;
    tx.commit().map_err(db_err)?;
    Ok(record)
}

pub(crate) fn start_stream_run_tx(
    tx: &Transaction<'_>,
    params_in: &CreateStreamRunParams,
) -> Result<StartRunRecord, StorageError> {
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
        return Ok(StartRunRecord {
            run: existing_run,
            created: false,
        });
    }

    let sel = &params_in.selection;
    tx.execute(
        "INSERT INTO runs (
            id, session_id, request_key, request_payload, state, prompt, created_at_ms, last_event_seq,
            selection_profile_id, selection_protocol, selection_model, selection_base_url, output_bytes
         ) VALUES (?1, ?2, ?3, ?4, 'queued', ?5, ?6, 1, ?7, ?8, ?9, ?10, 0)",
        params![
            params_in.run_id.as_str(),
            params_in.session_id.as_str(),
            params_in.request_key,
            params_in.request_payload,
            params_in.prompt,
            params_in.now_ms,
            sel.profile_id,
            sel.protocol,
            sel.model,
            sel.base_url,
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
        "INSERT INTO messages (session_id, run_id, role, content, created_at_ms) VALUES (?1, ?2, 'assistant', '', ?3)",
        params![
            params_in.session_id.as_str(),
            params_in.run_id.as_str(),
            params_in.now_ms
        ],
    )
    .map_err(db_err)?;
    let message_id = tx.last_insert_rowid();

    tx.execute(
        "INSERT INTO run_streams (run_id, message_id, message_status, total_bytes) VALUES (?1, ?2, 'in_progress', 0)",
        params![params_in.run_id.as_str(), message_id],
    )
    .map_err(db_err)?;

    tx.execute(
        "INSERT INTO events (run_id, seq, event_type, state, created_at_ms) VALUES (?1, 1, 'run.queued', 'queued', ?2)",
        params![params_in.run_id.as_str(), params_in.now_ms],
    )
    .map_err(db_err)?;

    let created_run = fetch_run(tx, params_in.run_id.as_str())?;
    Ok(StartRunRecord {
        run: created_run,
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
    pub stream_segment_text: Option<String>,
    pub stream_finish_reason: Option<String>,
    pub input_tokens: Option<u32>,
    pub output_tokens: Option<u32>,
}

pub fn transition_run_sql(
    conn: &mut Connection,
    run_id: &RunId,
    spec: &TransitionSpec,
) -> Result<Option<Run>, StorageError> {
    let tx = immediate(conn)?;
    let updated = transition_run_inner(&tx, run_id, spec)?;
    tx.commit().map_err(db_err)?;
    Ok(updated)
}

fn transition_run_inner(
    tx: &Transaction<'_>,
    run_id: &RunId,
    spec: &TransitionSpec,
) -> Result<Option<Run>, StorageError> {
    if spec
        .stream_segment_text
        .as_deref()
        .is_some_and(|segment| segment.len() > MAX_STREAM_SEGMENT_BYTES)
    {
        return Err(StorageError::InvalidStreamSegment);
    }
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

    let stream_meta: Option<(i64, i64)> = tx
        .query_row(
            "SELECT message_id, total_bytes FROM run_streams WHERE run_id = ?1",
            params![run_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(db_err)?;

    let mut event_byte_offset: Option<u64> = None;
    let mut event_message_content = spec.message_content.clone();
    let mut event_message_role = spec.message_role.map(Role::as_str);

    if let Some((message_id, meta_total_i64)) = stream_meta {
        let mut total_bytes = u64::try_from(meta_total_i64)
            .map_err(|_| StorageError::Backend("negative stream total_bytes".to_owned()))?;
        let pre_segment_total = total_bytes;

        if let Some(seg_text) = spec.stream_segment_text.as_deref()
            && !seg_text.is_empty()
        {
            let byte_len = seg_text.len() as u64;
            let offset_i64 = i64::try_from(pre_segment_total)
                .map_err(|_| StorageError::Backend("stream offset overflow".to_owned()))?;
            let len_i64 = i64::try_from(byte_len)
                .map_err(|_| StorageError::Backend("stream length overflow".to_owned()))?;
            tx.execute(
                "INSERT INTO run_stream_segments (run_id, byte_offset, byte_len, content, event_seq, created_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    run_id.as_str(),
                    offset_i64,
                    len_i64,
                    seg_text,
                    next_seq_i64,
                    spec.now_ms
                ],
            )
            .map_err(db_err)?;
            total_bytes = total_bytes
                .checked_add(byte_len)
                .ok_or_else(|| StorageError::Backend("stream total overflow".to_owned()))?;
        }

        event_byte_offset = if spec.to_state.is_terminal() || spec.stream_segment_text.is_some() {
            Some(pre_segment_total)
        } else {
            None
        };

        if spec.to_state.is_terminal() {
            let full_text = read_stream_text_tx(tx, run_id, total_bytes)?;
            let finish_reason = spec
                .stream_finish_reason
                .clone()
                .or_else(|| current.finish_reason.clone())
                .or_else(|| match spec.to_state {
                    RunState::Succeeded => Some("stop".to_owned()),
                    RunState::Cancelled => Some("cancelled".to_owned()),
                    RunState::Interrupted => Some("interrupted".to_owned()),
                    _ => None,
                });
            let message_status = if spec.to_state == RunState::Succeeded
                && finish_reason.as_deref() == Some("stop")
            {
                StreamMessageStatus::Complete
            } else {
                StreamMessageStatus::Partial
            };

            let inline_text = if total_bytes <= SNAPSHOT_INLINE_TEXT_MAX_BYTES as u64 {
                Some(full_text.as_str())
            } else {
                None
            };
            let result_text = if message_status == StreamMessageStatus::Complete {
                inline_text
            } else {
                None
            };
            let total_i64 = i64::try_from(total_bytes)
                .map_err(|_| StorageError::Backend("stream total overflow".to_owned()))?;
            tx.execute(
                "UPDATE runs SET result_text = ?1, finish_reason = ?2,
                    input_tokens = COALESCE(?3, input_tokens),
                    output_tokens = COALESCE(?4, output_tokens),
                    output_bytes = ?5 WHERE id = ?6",
                params![
                    result_text,
                    finish_reason.as_deref(),
                    spec.input_tokens.map(i64::from),
                    spec.output_tokens.map(i64::from),
                    total_i64,
                    run_id.as_str(),
                ],
            )
            .map_err(db_err)?;

            if let Some(text) = inline_text {
                tx.execute(
                    "UPDATE messages SET content = ?1 WHERE id = ?2",
                    params![text, message_id],
                )
                .map_err(db_err)?;
            } else {
                tx.execute("DELETE FROM messages WHERE id = ?1", params![message_id])
                    .map_err(db_err)?;
            }

            tx.execute(
                "UPDATE run_streams SET total_bytes = ?1, message_status = ?2, finish_reason = ?3 WHERE run_id = ?4",
                params![
                    total_i64,
                    message_status.as_str(),
                    finish_reason.as_deref(),
                    run_id.as_str()
                ],
            )
            .map_err(db_err)?;

            event_message_content = spec.stream_segment_text.clone().filter(|s| !s.is_empty());
            event_message_role = if event_message_content.is_some() {
                Some(Role::Assistant.as_str())
            } else {
                None
            };
        } else {
            let total_i64 = i64::try_from(total_bytes)
                .map_err(|_| StorageError::Backend("stream total overflow".to_owned()))?;
            tx.execute(
                "UPDATE run_streams SET total_bytes = ?1 WHERE run_id = ?2",
                params![total_i64, run_id.as_str()],
            )
            .map_err(db_err)?;
            tx.execute(
                "UPDATE runs SET output_bytes = ?1 WHERE id = ?2",
                params![total_i64, run_id.as_str()],
            )
            .map_err(db_err)?;
        }
    } else if spec.stream_segment_text.is_some() {
        return Err(StorageError::Backend(
            "stream segment write on non-stream run".to_owned(),
        ));
    }

    if spec.insert_message
        && stream_meta.is_none()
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
        "INSERT INTO events (run_id, seq, event_type, state, message_role, message_content, detail, created_at_ms, byte_offset)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            run_id.as_str(),
            next_seq_i64,
            spec.event_type,
            spec.to_state.as_str(),
            event_message_role,
            event_message_content,
            spec.detail,
            spec.now_ms,
            event_byte_offset.map(i64::try_from).transpose().map_err(|_| StorageError::Backend("byte offset overflow".to_owned()))?,
        ],
    )
    .map_err(db_err)?;

    let updated = fetch_run(tx, run_id.as_str())?;
    Ok(Some(updated))
}

pub fn append_stream_batch_sql(
    conn: &mut Connection,
    run_id: &RunId,
    byte_offset: u64,
    text: &str,
    now_ms: i64,
) -> Result<StreamBatchCommit, StorageError> {
    if text.len() > MAX_STREAM_SEGMENT_BYTES {
        return Err(StorageError::InvalidStreamSegment);
    }
    if text.is_empty() {
        let run = fetch_run(conn, run_id.as_str())?;
        return Ok(StreamBatchCommit {
            total_bytes: run.output_bytes,
            run,
            appended: false,
        });
    }
    let tx = immediate(conn)?;
    let run = fetch_run(&tx, run_id.as_str())?;
    let total_bytes: i64 = tx
        .query_row(
            "SELECT total_bytes FROM run_streams WHERE run_id = ?1",
            params![run_id.as_str()],
            |row| row.get(0),
        )
        .optional()
        .map_err(db_err)?
        .ok_or(StorageError::NotFound("run output"))?;
    let total_u64 = u64::try_from(total_bytes)
        .map_err(|_| StorageError::Backend("negative total_bytes".to_owned()))?;

    if run.state != RunState::Running {
        return Ok(StreamBatchCommit {
            run,
            total_bytes: total_u64,
            appended: false,
        });
    }

    if byte_offset < total_u64 {
        let offset_i64 = i64::try_from(byte_offset)
            .map_err(|_| StorageError::Backend("byte offset overflow".to_owned()))?;
        let existing: Option<(i64, String)> = tx
            .query_row(
                "SELECT byte_len, content FROM run_stream_segments WHERE run_id = ?1 AND byte_offset = ?2",
                params![run_id.as_str(), offset_i64],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(db_err)?;
        let matches_batch = existing
            .as_ref()
            .is_some_and(|(len, content)| *len as usize == text.len() && content == text);
        if !matches_batch {
            return Err(StorageError::IdempotencyConflict);
        }
        return Ok(StreamBatchCommit {
            run,
            total_bytes: total_u64,
            appended: false,
        });
    }

    if byte_offset > total_u64 {
        return Err(StorageError::IdempotencyConflict);
    }

    let spec = TransitionSpec {
        expected: vec![RunState::Running],
        to_state: RunState::Running,
        stop_reason: None,
        result_text: None,
        set_started: false,
        set_finished: false,
        event_type: "run.progress",
        detail: None,
        message_role: Some(Role::Assistant),
        message_content: Some(text.to_owned()),
        insert_message: false,
        now_ms,
        stream_segment_text: Some(text.to_owned()),
        stream_finish_reason: None,
        input_tokens: None,
        output_tokens: None,
    };
    let updated = transition_run_inner(&tx, run_id, &spec)?;
    let updated_run = match updated {
        Some(run) => run,
        None => {
            let current = fetch_run(&tx, run_id.as_str())?;
            let current_total = current.output_bytes;
            tx.commit().map_err(db_err)?;
            return Ok(StreamBatchCommit {
                run: current,
                total_bytes: current_total,
                appended: false,
            });
        }
    };
    let new_total = updated_run.output_bytes;
    tx.commit().map_err(db_err)?;
    Ok(StreamBatchCommit {
        run: updated_run,
        total_bytes: new_total,
        appended: true,
    })
}

pub fn finalize_stream_run_sql(
    conn: &mut Connection,
    request: &StreamFinalizeRequest,
) -> Result<Run, StorageError> {
    let tail = request.tail_text.as_deref().unwrap_or("");
    if tail.len() > MAX_STREAM_SEGMENT_BYTES {
        return Err(StorageError::InvalidStreamSegment);
    }
    let spec = TransitionSpec {
        expected: request.expected.clone(),
        to_state: request.to_state,
        stop_reason: Some(request.stop_reason.clone()),
        result_text: None,
        set_started: false,
        set_finished: true,
        event_type: stream_terminal_event_label(request.to_state),
        detail: Some(request.stop_reason.clone()),
        message_role: None,
        message_content: if tail.is_empty() {
            None
        } else {
            Some(tail.to_owned())
        },
        insert_message: false,
        now_ms: request.now_ms,
        stream_segment_text: if tail.is_empty() {
            None
        } else {
            Some(tail.to_owned())
        },
        stream_finish_reason: request.finish_reason.clone(),
        input_tokens: request.input_tokens,
        output_tokens: request.output_tokens,
    };
    if let Some(updated) = transition_run_sql(conn, &request.run_id, &spec)? {
        return Ok(updated);
    }
    fetch_run(conn, request.run_id.as_str())
}

fn stream_terminal_event_label(state: RunState) -> &'static str {
    match state {
        RunState::Succeeded => "run.succeeded",
        RunState::Failed => "run.failed",
        RunState::Cancelled => "run.cancelled",
        RunState::Interrupted => "run.interrupted",
        _ => "run.progress",
    }
}

pub(crate) fn read_stream_text_tx(
    tx: &Transaction<'_>,
    run_id: &RunId,
    expected_total: u64,
) -> Result<String, StorageError> {
    let mut stmt = tx
        .prepare(
            "SELECT byte_offset, byte_len, content FROM run_stream_segments WHERE run_id = ?1 ORDER BY byte_offset ASC",
        )
        .map_err(db_err)?;
    let rows = stmt
        .query_map(params![run_id.as_str()], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .map_err(db_err)?;

    let mut expected_offset = 0u64;
    let mut full = String::new();
    for row in rows {
        let (offset, len, content) = row.map_err(db_err)?;
        let offset_u64 = u64::try_from(offset)
            .map_err(|_| StorageError::Backend("negative segment offset".to_owned()))?;
        let len_u64 = u64::try_from(len)
            .map_err(|_| StorageError::Backend("negative segment length".to_owned()))?;
        if offset_u64 != expected_offset || len_u64 as usize != content.len() {
            return Err(StorageError::Backend(
                "non-contiguous stream segments".to_owned(),
            ));
        }
        expected_offset = expected_offset
            .checked_add(len_u64)
            .ok_or_else(|| StorageError::Backend("stream byte overflow".to_owned()))?;
        full.push_str(&content);
    }
    if expected_offset != expected_total || full.len() as u64 != expected_total {
        return Err(StorageError::Backend(
            "stream byte total mismatch".to_owned(),
        ));
    }
    Ok(full)
}

pub fn get_stream_output_page_sql(
    conn: &mut Connection,
    run_id: &RunId,
    after_byte: u64,
    max_bytes: usize,
) -> Result<StreamOutputPage, StorageError> {
    let tx = conn.transaction().map_err(db_err)?;
    let run = fetch_run(&tx, run_id.as_str())?;
    let meta: Option<(i64, String, i64)> = tx
        .query_row(
            "SELECT message_id, message_status, total_bytes FROM run_streams WHERE run_id = ?1",
            params![run_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(db_err)?;
    let Some((message_id, status_label, total_i64)) = meta else {
        return Err(StorageError::NotFound("run output"));
    };
    let total_bytes = u64::try_from(total_i64)
        .map_err(|_| StorageError::Backend("negative total_bytes".to_owned()))?;
    if after_byte > total_bytes {
        return Err(StorageError::InvalidCursor {
            cursor: after_byte,
            tail: total_bytes,
        });
    }
    let message_status = StreamMessageStatus::from_label(&status_label)
        .ok_or_else(|| StorageError::Backend("unknown stream message status".to_owned()))?;

    if after_byte > 0 && after_byte < total_bytes {
        let after_i64 = i64::try_from(after_byte).map_err(|_| StorageError::InvalidByteOffset)?;
        let containing: Option<(i64, String)> = tx
            .query_row(
                "SELECT byte_offset, content FROM run_stream_segments
                 WHERE run_id = ?1 AND byte_offset <= ?2 AND byte_offset + byte_len > ?2
                 ORDER BY byte_offset DESC LIMIT 1",
                params![run_id.as_str(), after_i64],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(db_err)?;
        if let Some((seg_off, content)) = containing {
            let seg_off_u = u64::try_from(seg_off).map_err(|_| StorageError::InvalidByteOffset)?;
            let rel = (after_byte - seg_off_u) as usize;
            if !content.is_char_boundary(rel) {
                return Err(StorageError::InvalidByteOffset);
            }
        }
    }

    let target_end = after_byte
        .saturating_add(max_bytes.max(1) as u64)
        .min(total_bytes);
    let mut text = String::new();
    if after_byte < target_end {
        let start_i64 = i64::try_from(after_byte)
            .map_err(|_| StorageError::Backend("byte offset overflow".to_owned()))?;
        let end_i64 = i64::try_from(target_end)
            .map_err(|_| StorageError::Backend("byte offset overflow".to_owned()))?;
        let mut stmt = tx
            .prepare(
                "SELECT byte_offset, byte_len, content FROM run_stream_segments
                 WHERE run_id = ?1 AND byte_offset + byte_len > ?2 AND byte_offset < ?3
                 ORDER BY byte_offset ASC",
            )
            .map_err(db_err)?;
        let rows = stmt
            .query_map(params![run_id.as_str(), start_i64, end_i64], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })
            .map_err(db_err)?;

        let mut covered = after_byte;
        for row in rows {
            let (seg_off, seg_len, content) = row.map_err(db_err)?;
            let seg_off = u64::try_from(seg_off)
                .map_err(|_| StorageError::Backend("negative segment offset".to_owned()))?;
            let seg_end = seg_off
                + u64::try_from(seg_len)
                    .map_err(|_| StorageError::Backend("negative segment length".to_owned()))?;
            if seg_off > covered {
                return Err(StorageError::Backend("gap in stream segments".to_owned()));
            }
            let slice_start = covered.saturating_sub(seg_off) as usize;
            let mut slice_end = (target_end.min(seg_end) - seg_off) as usize;
            while slice_end > slice_start && !content.is_char_boundary(slice_end) {
                slice_end -= 1;
            }
            if slice_end == slice_start
                && let Some(ch) = content[slice_start..].chars().next()
            {
                slice_end = (slice_start + ch.len_utf8()).min(content.len());
            }
            let slice = content.get(slice_start..slice_end).ok_or_else(|| {
                StorageError::Backend("byte slice is not a char boundary".to_owned())
            })?;
            text.push_str(slice);
            covered = covered.max(seg_off + slice_end as u64);
        }
    }

    let next_byte = after_byte + text.len() as u64;
    let has_more = next_byte < total_bytes;
    tx.commit().map_err(db_err)?;
    Ok(StreamOutputPage {
        run,
        message_id,
        message_status,
        text,
        byte_offset: after_byte,
        next_byte,
        total_bytes,
        has_more,
    })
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
        stream_segment_text: None,
        stream_finish_reason: Some("cancelled".to_owned()),
        input_tokens: None,
        output_tokens: None,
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
            stream_segment_text: None,
            stream_finish_reason: Some("interrupted".to_owned()),
            input_tokens: None,
            output_tokens: None,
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
        let size = 192
            + candidate.kind.as_str().len().saturating_mul(2)
            + candidate
                .detail
                .as_deref()
                .map_or(0, |s| s.len().saturating_mul(6))
            + candidate
                .message_content
                .as_deref()
                .map_or(0, |s| s.len().saturating_mul(6));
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
