use rusqlite::{Connection, OptionalExtension, Transaction, params};

use auqaflow_core::{
    CHAT_HISTORY_MAX_LIMIT, ChatContextBudget, ChatHistoryPage, ChatTurnHistoryItem,
    HistoryCandidateMeta, HistoryCandidatesSnapshot, HistoryPairText, OmittedReasonCount,
    OmittedRunInfo, Run, RunId, RunSelection, RunState, Session, SessionId, StartRunRecord,
    StorageError, StreamMessageStatus, TurnContextMeta, TurnContextRecord, TurnRunRecord,
    history_watermark_hash,
};

use crate::migrations::db_err;
use crate::sql::{
    RUN_COLS, immediate, read_stream_text_tx, run_from_row, session_from_row, start_stream_run_tx,
};

fn encode_lines(items: &[String]) -> String {
    items.join("\n")
}

fn decode_lines(raw: &str) -> Vec<String> {
    if raw.is_empty() {
        Vec::new()
    } else {
        raw.split('\n').map(str::to_owned).collect()
    }
}

fn encode_i64s(items: &[i64]) -> String {
    items
        .iter()
        .map(|v| v.to_string())
        .collect::<Vec<_>>()
        .join(",")
}

fn decode_i64s(raw: &str) -> Result<Vec<i64>, StorageError> {
    if raw.is_empty() {
        return Ok(Vec::new());
    }
    raw.split(',')
        .map(|part| {
            part.parse::<i64>()
                .map_err(|_| StorageError::Backend("corrupt turn context message id".to_owned()))
        })
        .collect()
}

fn encode_reason_counts(items: &[OmittedReasonCount]) -> String {
    items
        .iter()
        .map(|c| format!("{}\t{}", c.reason, c.count))
        .collect::<Vec<_>>()
        .join("\n")
}

fn decode_reason_counts(raw: &str) -> Result<Vec<OmittedReasonCount>, StorageError> {
    if raw.is_empty() {
        return Ok(Vec::new());
    }
    raw.split('\n')
        .map(|line| {
            let (reason, count) = line.split_once('\t').ok_or_else(|| {
                StorageError::Backend("corrupt turn context reason count".to_owned())
            })?;
            let count = count.parse::<u32>().map_err(|_| {
                StorageError::Backend("corrupt turn context reason count".to_owned())
            })?;
            Ok(OmittedReasonCount {
                reason: reason.to_owned(),
                count,
            })
        })
        .collect()
}

fn encode_omitted_sample(items: &[OmittedRunInfo]) -> String {
    items
        .iter()
        .map(|item| format!("{}\t{}", item.run_id, item.reason))
        .collect::<Vec<_>>()
        .join("\n")
}

fn decode_omitted_sample(raw: &str) -> Result<Vec<OmittedRunInfo>, StorageError> {
    if raw.is_empty() {
        return Ok(Vec::new());
    }
    raw.split('\n')
        .map(|line| {
            let (run_id, reason) = line.split_once('\t').ok_or_else(|| {
                StorageError::Backend("corrupt turn context omitted sample".to_owned())
            })?;
            Ok(OmittedRunInfo {
                run_id: run_id.to_owned(),
                reason: reason.to_owned(),
            })
        })
        .collect()
}

pub fn get_turn_context_tx(
    conn: &Connection,
    run_id: &RunId,
) -> Result<Option<TurnContextRecord>, StorageError> {
    conn.query_row(
        "SELECT run_id, policy_version, history_watermark, context_hash, max_bytes, max_turns,
            max_estimated_tokens, history_bytes, estimated_tokens, total_input_bytes,
            session_total_runs, scanned_runs, included_run_ids, included_message_ids,
            omitted_by_reason, omitted_sample, omitted_total
         FROM turn_contexts WHERE run_id = ?1",
        params![run_id.as_str()],
        turn_context_row,
    )
    .optional()
    .map_err(db_err)?
    .transpose()
}

fn turn_context_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<Result<TurnContextRecord, StorageError>> {
    let run_id_str: String = row.get(0)?;
    let policy_version: String = row.get(1)?;
    let history_watermark: String = row.get(2)?;
    let context_hash: String = row.get(3)?;
    let max_bytes: i64 = row.get(4)?;
    let max_turns: i64 = row.get(5)?;
    let max_estimated_tokens: i64 = row.get(6)?;
    let history_bytes: i64 = row.get(7)?;
    let estimated_tokens: i64 = row.get(8)?;
    let total_input_bytes: i64 = row.get(9)?;
    let session_total_runs: i64 = row.get(10)?;
    let scanned_runs: i64 = row.get(11)?;
    let included_run_ids: String = row.get(12)?;
    let included_message_ids: String = row.get(13)?;
    let omitted_by_reason: String = row.get(14)?;
    let omitted_sample: String = row.get(15)?;
    let omitted_total: i64 = row.get(16)?;

    Ok((|| {
        let run_id = RunId::new(run_id_str)
            .map_err(|_| StorageError::Backend("invalid run_id in turn_contexts".to_owned()))?;
        let u = |v: i64, name: &str| {
            u64::try_from(v)
                .map_err(|_| StorageError::Backend(format!("negative {name} in turn_contexts")))
        };
        let u32v = |v: i64, name: &str| {
            u32::try_from(v)
                .map_err(|_| StorageError::Backend(format!("invalid {name} in turn_contexts")))
        };
        Ok(TurnContextRecord {
            run_id,
            meta: TurnContextMeta {
                policy_version,
                history_watermark,
                context_hash,
                max_bytes: u(max_bytes, "max_bytes")?,
                max_turns: u32v(max_turns, "max_turns")?,
                max_estimated_tokens: u(max_estimated_tokens, "max_estimated_tokens")?,
                history_bytes: u(history_bytes, "history_bytes")?,
                estimated_tokens: u(estimated_tokens, "estimated_tokens")?,
                total_input_bytes: u(total_input_bytes, "total_input_bytes")?,
                session_total_runs: u(session_total_runs, "session_total_runs")?,
                scanned_runs: u(scanned_runs, "scanned_runs")?,
                included_run_ids: decode_lines(&included_run_ids),
                included_message_ids: decode_i64s(&included_message_ids)?,
                omitted_by_reason: decode_reason_counts(&omitted_by_reason)?,
                omitted_sample: decode_omitted_sample(&omitted_sample)?,
                omitted_total: u(omitted_total, "omitted_total")?,
            },
        })
    })())
}

fn insert_turn_context_tx(
    tx: &Transaction<'_>,
    record: &TurnContextRecord,
) -> Result<(), StorageError> {
    let m = &record.meta;
    tx.execute(
        "INSERT INTO turn_contexts (
            run_id, policy_version, history_watermark, context_hash, max_bytes, max_turns,
            max_estimated_tokens, history_bytes, estimated_tokens, total_input_bytes,
            session_total_runs, scanned_runs, included_run_ids, included_message_ids,
            omitted_by_reason, omitted_sample, omitted_total
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17)",
        params![
            record.run_id.as_str(),
            m.policy_version,
            m.history_watermark,
            m.context_hash,
            m.max_bytes as i64,
            m.max_turns as i64,
            m.max_estimated_tokens as i64,
            m.history_bytes as i64,
            m.estimated_tokens as i64,
            m.total_input_bytes as i64,
            m.session_total_runs as i64,
            m.scanned_runs as i64,
            encode_lines(&m.included_run_ids),
            encode_i64s(&m.included_message_ids),
            encode_reason_counts(&m.omitted_by_reason),
            encode_omitted_sample(&m.omitted_sample),
            m.omitted_total as i64,
        ],
    )
    .map_err(db_err)?;
    Ok(())
}

pub fn fetch_history_candidates_tx(
    conn: &Connection,
    session_id: &SessionId,
    scan_limit: u32,
) -> Result<(Session, HistoryCandidatesSnapshot), StorageError> {
    let session: Session = {
        let sql = "SELECT id, workspace_id, title, created_at_ms, updated_at_ms FROM sessions WHERE id = ?1";
        conn.query_row(sql, params![session_id.as_str()], session_from_row)
            .optional()
            .map_err(db_err)?
            .ok_or(StorageError::NotFound("session"))?
    };

    let (total_runs, max_ordinal, active_runs): (i64, i64, i64) = conn
        .query_row(
            "SELECT COUNT(*), COALESCE(MAX(rowid), 0),
                COALESCE(SUM(CASE WHEN state IN ('queued','running') THEN 1 ELSE 0 END), 0)
             FROM runs WHERE session_id = ?1",
            params![session_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .map_err(db_err)?;
    let session_total_runs = u64::try_from(total_runs)
        .map_err(|_| StorageError::Backend("negative run count".to_owned()))?;
    let active_runs_count = u64::try_from(active_runs)
        .map_err(|_| StorageError::Backend("negative active count".to_owned()))?;

    let mut stmt = conn
        .prepare(
            "SELECT ordinal, id, state, last_event_seq, prompt_byte_len, assistant_bytes,
                    user_message_id, assistant_message_id, has_stream, message_status,
                    finish_reason, selection_profile_id, selection_protocol, selection_model, selection_base_url
             FROM (
                SELECT r.rowid AS ordinal, r.id AS id, r.state AS state, r.last_event_seq AS last_event_seq,
                       LENGTH(CAST(r.prompt AS BLOB)) AS prompt_byte_len,
                       COALESCE(rs.total_bytes, 0) AS assistant_bytes,
                       (SELECT m.id FROM messages m WHERE m.run_id = r.id AND m.role = 'user' ORDER BY m.id ASC LIMIT 1) AS user_message_id,
                       rs.message_id AS assistant_message_id,
                       (rs.run_id IS NOT NULL) AS has_stream,
                       rs.message_status AS message_status,
                       r.finish_reason AS finish_reason,
                       r.selection_profile_id AS selection_profile_id,
                       r.selection_protocol AS selection_protocol,
                       r.selection_model AS selection_model,
                       r.selection_base_url AS selection_base_url
                FROM runs r LEFT JOIN run_streams rs ON rs.run_id = r.id
                WHERE r.session_id = ?1
                ORDER BY r.rowid DESC LIMIT ?2
             ) ORDER BY ordinal ASC",
        )
        .map_err(db_err)?;

    let rows = stmt
        .query_map(params![session_id.as_str(), scan_limit as i64], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, i64>(5)?,
                row.get::<_, Option<i64>>(6)?,
                row.get::<_, Option<i64>>(7)?,
                row.get::<_, bool>(8)?,
                row.get::<_, Option<String>>(9)?,
                row.get::<_, Option<String>>(10)?,
                row.get::<_, Option<String>>(11)?,
                row.get::<_, Option<String>>(12)?,
                row.get::<_, Option<String>>(13)?,
                row.get::<_, Option<String>>(14)?,
            ))
        })
        .map_err(db_err)?;

    let mut candidates = Vec::new();
    for row in rows {
        let (
            ordinal,
            run_id,
            state_str,
            last_event_seq,
            prompt_bytes,
            assistant_bytes,
            user_message_id,
            assistant_message_id,
            has_stream,
            status_label,
            finish_reason,
            sel_profile,
            sel_protocol,
            sel_model,
            sel_base,
        ) = row.map_err(db_err)?;
        let state = RunState::from_label(&state_str)
            .ok_or_else(|| StorageError::Backend("unknown run state".to_owned()))?;
        let message_status = status_label
            .as_deref()
            .map(|s| {
                StreamMessageStatus::from_label(s)
                    .ok_or_else(|| StorageError::Backend("unknown message status".to_owned()))
            })
            .transpose()?;
        let last_event_seq = u64::try_from(last_event_seq)
            .map_err(|_| StorageError::Backend("negative last_event_seq".to_owned()))?;
        let prompt_bytes = u64::try_from(prompt_bytes)
            .map_err(|_| StorageError::Backend("negative prompt bytes".to_owned()))?;
        let assistant_bytes = u64::try_from(assistant_bytes)
            .map_err(|_| StorageError::Backend("negative assistant bytes".to_owned()))?;
        let selection = sel_profile.map(|profile_id| RunSelection {
            profile_id,
            protocol: sel_protocol.unwrap_or_default(),
            model: sel_model.unwrap_or_default(),
            base_url: sel_base.unwrap_or_default(),
        });
        candidates.push(HistoryCandidateMeta {
            ordinal,
            run_id,
            state,
            last_event_seq,
            prompt_bytes,
            assistant_bytes,
            user_message_id,
            assistant_message_id: if has_stream {
                assistant_message_id
            } else {
                None
            },
            has_stream,
            message_status,
            finish_reason,
            selection,
        });
    }
    drop(stmt);

    let history_watermark = history_watermark_hash(
        session_total_runs,
        max_ordinal,
        active_runs_count,
        &candidates,
    );
    Ok((
        session,
        HistoryCandidatesSnapshot {
            session_total_runs,
            max_ordinal,
            active_runs_count,
            history_watermark,
            candidates,
        },
    ))
}

pub fn read_history_candidates_sql(
    conn: &mut Connection,
    session_id: &SessionId,
    scan_limit: u32,
) -> Result<HistoryCandidatesSnapshot, StorageError> {
    let tx = conn.transaction().map_err(db_err)?;
    let (_, snapshot) = fetch_history_candidates_tx(&tx, session_id, scan_limit)?;
    tx.commit().map_err(db_err)?;
    Ok(snapshot)
}

pub fn read_history_pair_texts_sql(
    conn: &mut Connection,
    session_id: &SessionId,
    expected: &[(String, u64, u64)],
) -> Result<Vec<HistoryPairText>, StorageError> {
    let tx = conn.transaction().map_err(db_err)?;
    let mut out = Vec::with_capacity(expected.len());
    for (run_id_str, exp_prompt_bytes, exp_assistant_bytes) in expected {
        let run_id = RunId::new(run_id_str.clone()).map_err(|_| StorageError::HistoryChanged)?;
        let row: Option<(String, String, i64, String, i64)> = tx
            .query_row(
                "SELECT r.prompt, r.state, rs.message_id, rs.message_status, rs.total_bytes
                 FROM runs r JOIN run_streams rs ON rs.run_id = r.id
                 WHERE r.session_id = ?1 AND r.id = ?2",
                params![session_id.as_str(), run_id.as_str()],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .optional()
            .map_err(db_err)?;
        let Some((prompt, state_str, message_id, status_label, total_i64)) = row else {
            return Err(StorageError::HistoryChanged);
        };
        let total = u64::try_from(total_i64).map_err(|_| StorageError::HistoryChanged)?;
        if state_str != "succeeded"
            || status_label != "complete"
            || total != *exp_assistant_bytes
            || prompt.len() as u64 != *exp_prompt_bytes
        {
            return Err(StorageError::HistoryChanged);
        }
        let assistant_text = read_stream_text_tx(&tx, &run_id, total)?;
        if assistant_text.len() as u64 != total {
            return Err(StorageError::HistoryChanged);
        }
        let user_message_id: Option<i64> = tx
            .query_row(
                "SELECT id FROM messages WHERE run_id = ?1 AND role = 'user' ORDER BY id ASC LIMIT 1",
                params![run_id.as_str()],
                |r| r.get(0),
            )
            .optional()
            .map_err(db_err)?;
        let Some(user_message_id) = user_message_id else {
            return Err(StorageError::HistoryChanged);
        };
        out.push(HistoryPairText {
            run_id: run_id_str.clone(),
            user_message_id,
            assistant_message_id: message_id,
            prompt,
            assistant_text,
        });
    }
    tx.commit().map_err(db_err)?;
    Ok(out)
}

pub fn get_turn_context_sql(
    conn: &mut Connection,
    run_id: &RunId,
) -> Result<Option<TurnContextRecord>, StorageError> {
    get_turn_context_tx(conn, run_id)
}

pub fn start_turn_run_sql(
    conn: &mut Connection,
    params_in: &auqaflow_core::CreateTurnRunParams,
) -> Result<TurnRunRecord, StorageError> {
    let tx = immediate(conn)?;
    let session_exists: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sessions WHERE id = ?1)",
            params![params_in.stream.session_id.as_str()],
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
            params![
                params_in.stream.session_id.as_str(),
                params_in.stream.request_key
            ],
            run_from_row,
        )
        .optional()
        .map_err(db_err)?;
    if let Some(existing_run) = existing {
        if existing_run.request_payload != params_in.stream.request_payload {
            return Err(StorageError::IdempotencyConflict);
        }
        let context = get_turn_context_tx(&tx, &existing_run.id)?.ok_or_else(|| {
            StorageError::Backend("turn context missing for admitted turn".to_owned())
        })?;
        tx.commit().map_err(db_err)?;
        return Ok(TurnRunRecord {
            run: existing_run,
            created: false,
            context,
        });
    }

    if params_in.context.run_id != params_in.stream.run_id {
        return Err(StorageError::Backend(
            "turn context run_id mismatch".to_owned(),
        ));
    }

    let has_active: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM runs WHERE session_id = ?1 AND state IN ('queued','running'))",
            params![params_in.stream.session_id.as_str()],
            |row| row.get(0),
        )
        .map_err(db_err)?;
    if has_active {
        return Err(StorageError::ConcurrentTurn);
    }

    let budget = ChatContextBudget {
        max_bytes: params_in.context.meta.max_bytes,
        max_turns: params_in.context.meta.max_turns,
        max_estimated_tokens: params_in.context.meta.max_estimated_tokens,
    };
    let (_, snapshot) =
        fetch_history_candidates_tx(&tx, &params_in.stream.session_id, budget.scan_limit())?;
    if snapshot.history_watermark != params_in.context.meta.history_watermark {
        return Err(StorageError::HistoryChanged);
    }
    if params_in.context.meta.included_run_ids.len() as u64 + params_in.context.meta.omitted_total
        != snapshot.session_total_runs
    {
        return Err(StorageError::Backend(
            "context run accounting mismatch".to_owned(),
        ));
    }

    let record: StartRunRecord = start_stream_run_tx(&tx, &params_in.stream)?;
    if !record.created {
        return Err(StorageError::Backend(
            "unexpected non-created turn record".to_owned(),
        ));
    }
    insert_turn_context_tx(&tx, &params_in.context)?;
    tx.commit().map_err(db_err)?;
    Ok(TurnRunRecord {
        run: record.run,
        created: true,
        context: params_in.context.clone(),
    })
}

pub fn list_chat_history_sql(
    conn: &mut Connection,
    session_id: &SessionId,
    offset: u32,
    limit: u32,
) -> Result<ChatHistoryPage, StorageError> {
    let tx = conn.transaction().map_err(db_err)?;
    let session: Session = {
        let sql = "SELECT id, workspace_id, title, created_at_ms, updated_at_ms FROM sessions WHERE id = ?1";
        tx.query_row(sql, params![session_id.as_str()], session_from_row)
            .optional()
            .map_err(db_err)?
            .ok_or(StorageError::NotFound("session"))?
    };
    let limit = limit.clamp(1, CHAT_HISTORY_MAX_LIMIT);
    let fetch_limit = limit + 1;
    let mut stmt = tx
        .prepare(&format!(
            "SELECT {RUN_COLS} FROM runs WHERE session_id = ?1 ORDER BY rowid DESC LIMIT ?2 OFFSET ?3"
        ))
        .map_err(db_err)?;
    let runs: Vec<Run> = stmt
        .query_map(
            params![session_id.as_str(), fetch_limit as i64, offset as i64],
            run_from_row,
        )
        .map_err(db_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(db_err)?;
    drop(stmt);

    let has_more = runs.len() as u32 > limit;
    let mut items = Vec::new();
    for run in runs.into_iter().take(limit as usize) {
        let message_status: Option<String> = tx
            .query_row(
                "SELECT message_status FROM run_streams WHERE run_id = ?1",
                params![run.id.as_str()],
                |row| row.get(0),
            )
            .optional()
            .map_err(db_err)?;
        let message_status = message_status
            .as_deref()
            .map(|s| {
                StreamMessageStatus::from_label(s)
                    .ok_or_else(|| StorageError::Backend("unknown message status".to_owned()))
            })
            .transpose()?;
        let context = get_turn_context_tx(&tx, &run.id)?;
        items.push(ChatTurnHistoryItem {
            run,
            message_status,
            context,
        });
    }
    items.reverse();
    let next_offset = if has_more {
        Some(offset.saturating_add(limit))
    } else {
        None
    };
    tx.commit().map_err(db_err)?;
    Ok(ChatHistoryPage {
        session,
        items,
        next_offset,
        has_more,
    })
}
