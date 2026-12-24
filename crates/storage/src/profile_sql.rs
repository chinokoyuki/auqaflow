use rusqlite::{Connection, OptionalExtension, Row, params};

use auqaflow_core::{
    ModelCapabilityOverrides, NewProfile, ProfileDuplicateMode, ProfileImportStorageResult,
    ProfileUpdateStorageResult, ProfileUpdateValues, ProtocolFamily, ProviderProfile, StorageError,
    VaultJournalEntry, VaultRefState,
};

use crate::migrations::db_err;
use crate::sql::{conv_err, immediate};

const PROFILE_COLS: &str = "id, protocol, base_url, model, timeout_ms, cap_streaming, cap_tool_use, cap_parallel_tool_calls, cap_model_discovery, cap_usage, credential_ref, credential_base_url, created_at_ms, updated_at_ms, revision";

fn opt_bool_from_i64(value: Option<i64>) -> Option<bool> {
    value.map(|v| v != 0)
}

fn opt_bool_to_i64(value: Option<bool>) -> Option<i64> {
    value.map(|v| if v { 1 } else { 0 })
}

pub fn profile_from_row(row: &Row<'_>) -> rusqlite::Result<ProviderProfile> {
    let protocol_str: String = row.get(1)?;
    let timeout_raw: i64 = row.get(4)?;
    Ok(ProviderProfile {
        id: row.get(0)?,
        protocol: ProtocolFamily::from_label(&protocol_str)
            .ok_or_else(|| conv_err(1, "unknown protocol family"))?,
        base_url: row.get(2)?,
        model: row.get(3)?,
        timeout_ms: u64::try_from(timeout_raw).map_err(|_| conv_err(4, "negative timeout_ms"))?,
        capability_overrides: ModelCapabilityOverrides {
            streaming: opt_bool_from_i64(row.get(5)?),
            tool_use: opt_bool_from_i64(row.get(6)?),
            parallel_tool_calls: opt_bool_from_i64(row.get(7)?),
            model_discovery: opt_bool_from_i64(row.get(8)?),
            usage: opt_bool_from_i64(row.get(9)?),
        },
        credential_ref: row.get(10)?,
        credential_base_url: row.get(11)?,
        created_at_ms: row.get(12)?,
        updated_at_ms: row.get(13)?,
        revision: row.get(14)?,
    })
}

fn fetch_profile_tx(conn: &Connection, id: &str) -> Result<Option<ProviderProfile>, StorageError> {
    let sql = format!("SELECT {PROFILE_COLS} FROM provider_profiles WHERE id = ?1");
    conn.query_row(&sql, params![id], profile_from_row)
        .optional()
        .map_err(db_err)
}

fn fetch_profile_required(conn: &Connection, id: &str) -> Result<ProviderProfile, StorageError> {
    fetch_profile_tx(conn, id)?.ok_or(StorageError::NotFound("profile"))
}

fn retire_unreferenced_journal_for_profile(
    conn: &Connection,
    profile_id: &str,
    now_ms: i64,
) -> Result<(), StorageError> {
    conn.execute(
        "UPDATE vault_ref_journal SET state = 'cleanup_pending', updated_at_ms = ?2
         WHERE profile_id = ?1 AND state = 'active'
           AND ref_suffix NOT IN (SELECT credential_ref FROM provider_profiles WHERE credential_ref IS NOT NULL)",
        params![profile_id, now_ms],
    )
    .map_err(db_err)?;
    Ok(())
}

fn insert_new_profile_sql(
    conn: &Connection,
    profile: &NewProfile,
    now_ms: i64,
) -> Result<ProviderProfile, StorageError> {
    let o = &profile.capability_overrides;
    conn.execute(
        "INSERT INTO provider_profiles (
            id, protocol, base_url, model, timeout_ms,
            cap_streaming, cap_tool_use, cap_parallel_tool_calls, cap_model_discovery, cap_usage,
            credential_ref, credential_base_url, created_at_ms, updated_at_ms, revision
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, NULL, NULL, ?11, ?11, lower(hex(randomblob(16))))",
        params![
            profile.id,
            profile.protocol.as_str(),
            profile.base_url,
            profile.model,
            i64::try_from(profile.timeout_ms)
                .map_err(|_| StorageError::Backend("timeout overflow".to_owned()))?,
            opt_bool_to_i64(o.streaming),
            opt_bool_to_i64(o.tool_use),
            opt_bool_to_i64(o.parallel_tool_calls),
            opt_bool_to_i64(o.model_discovery),
            opt_bool_to_i64(o.usage),
            now_ms,
        ],
    )
    .map_err(db_err)?;
    fetch_profile_required(conn, &profile.id)
}

pub fn import_profile_sql(
    conn: &mut Connection,
    profile: &NewProfile,
    duplicate: ProfileDuplicateMode,
    now_ms: i64,
) -> Result<ProfileImportStorageResult, StorageError> {
    let tx = immediate(conn)?;
    let existing = fetch_profile_tx(&tx, &profile.id)?;
    match (existing, duplicate) {
        (None, _) => {
            let inserted = insert_new_profile_sql(&tx, profile, now_ms)?;
            tx.commit().map_err(db_err)?;
            Ok(ProfileImportStorageResult {
                profile: inserted,
                created: true,
                replaced: false,
                cleared_credential_ref: None,
            })
        }
        (Some(_), ProfileDuplicateMode::Reject) => Err(StorageError::ProfileConflict),
        (Some(prev), ProfileDuplicateMode::Replace) => {
            let keep_binding = prev.base_url == profile.base_url;
            let cleared = if keep_binding {
                None
            } else {
                prev.credential_ref.clone()
            };
            let o = &profile.capability_overrides;
            tx.execute(
                "UPDATE provider_profiles SET
                    protocol = ?1, base_url = ?2, model = ?3, timeout_ms = ?4,
                    cap_streaming = ?5, cap_tool_use = ?6, cap_parallel_tool_calls = ?7,
                    cap_model_discovery = ?8, cap_usage = ?9, updated_at_ms = ?10,
                    credential_ref = CASE WHEN ?11 = 1 THEN credential_ref ELSE NULL END,
                    credential_base_url = CASE WHEN ?11 = 1 THEN credential_base_url ELSE NULL END,
                    revision = lower(hex(randomblob(16)))
                 WHERE id = ?12",
                params![
                    profile.protocol.as_str(),
                    profile.base_url,
                    profile.model,
                    i64::try_from(profile.timeout_ms)
                        .map_err(|_| StorageError::Backend("timeout overflow".to_owned()))?,
                    opt_bool_to_i64(o.streaming),
                    opt_bool_to_i64(o.tool_use),
                    opt_bool_to_i64(o.parallel_tool_calls),
                    opt_bool_to_i64(o.model_discovery),
                    opt_bool_to_i64(o.usage),
                    now_ms,
                    i64::from(keep_binding),
                    profile.id,
                ],
            )
            .map_err(db_err)?;
            retire_unreferenced_journal_for_profile(&tx, &profile.id, now_ms)?;
            let updated = fetch_profile_required(&tx, &profile.id)?;
            tx.commit().map_err(db_err)?;
            Ok(ProfileImportStorageResult {
                profile: updated,
                created: false,
                replaced: true,
                cleared_credential_ref: cleared,
            })
        }
    }
}

pub fn list_profiles_sql(
    conn: &Connection,
    limit: u32,
) -> Result<Vec<ProviderProfile>, StorageError> {
    let sql = format!("SELECT {PROFILE_COLS} FROM provider_profiles ORDER BY id ASC LIMIT ?1");
    let mut stmt = conn.prepare(&sql).map_err(db_err)?;
    stmt.query_map(params![i64::from(limit.clamp(1, 100))], profile_from_row)
        .map_err(db_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(db_err)
}

pub fn get_profile_sql(
    conn: &Connection,
    id: &str,
) -> Result<Option<ProviderProfile>, StorageError> {
    fetch_profile_tx(conn, id)
}

pub fn update_profile_sql(
    conn: &mut Connection,
    id: &str,
    values: &ProfileUpdateValues,
    now_ms: i64,
) -> Result<ProfileUpdateStorageResult, StorageError> {
    let tx = immediate(conn)?;
    let prev = fetch_profile_required(&tx, id)?;
    let keep_binding = prev.base_url == values.base_url;
    let cleared = if keep_binding {
        None
    } else {
        prev.credential_ref.clone()
    };
    let o = &values.capability_overrides;
    tx.execute(
        "UPDATE provider_profiles SET
            protocol = ?1, base_url = ?2, model = ?3, timeout_ms = ?4,
            cap_streaming = ?5, cap_tool_use = ?6, cap_parallel_tool_calls = ?7,
            cap_model_discovery = ?8, cap_usage = ?9, updated_at_ms = ?10,
            credential_ref = CASE WHEN ?11 = 1 THEN credential_ref ELSE NULL END,
            credential_base_url = CASE WHEN ?11 = 1 THEN credential_base_url ELSE NULL END,
            revision = lower(hex(randomblob(16)))
         WHERE id = ?12",
        params![
            values.protocol.as_str(),
            values.base_url,
            values.model,
            i64::try_from(values.timeout_ms)
                .map_err(|_| StorageError::Backend("timeout overflow".to_owned()))?,
            opt_bool_to_i64(o.streaming),
            opt_bool_to_i64(o.tool_use),
            opt_bool_to_i64(o.parallel_tool_calls),
            opt_bool_to_i64(o.model_discovery),
            opt_bool_to_i64(o.usage),
            now_ms,
            i64::from(keep_binding),
            id,
        ],
    )
    .map_err(db_err)?;
    retire_unreferenced_journal_for_profile(&tx, id, now_ms)?;
    let updated = fetch_profile_required(&tx, id)?;
    tx.commit().map_err(db_err)?;
    Ok(ProfileUpdateStorageResult {
        profile: updated,
        cleared_credential_ref: cleared,
    })
}

pub fn delete_profile_sql(
    conn: &mut Connection,
    id: &str,
) -> Result<Option<ProviderProfile>, StorageError> {
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis().min(i64::MAX as u128) as i64);
    let tx = immediate(conn)?;
    let prev = fetch_profile_tx(&tx, id)?;
    tx.execute("DELETE FROM provider_profiles WHERE id = ?1", params![id])
        .map_err(db_err)?;
    tx.execute(
        "UPDATE vault_ref_journal SET state = 'cleanup_pending', updated_at_ms = ?2 WHERE profile_id = ?1",
        params![id, now_ms],
    )
    .map_err(db_err)?;
    tx.commit().map_err(db_err)?;
    Ok(prev)
}

pub fn bind_profile_credential_sql(
    conn: &mut Connection,
    id: &str,
    expected_base_url: &str,
    expected_revision: &str,
    new_ref_suffix: &str,
    now_ms: i64,
) -> Result<ProviderProfile, StorageError> {
    let tx = immediate(conn)?;
    let prev = fetch_profile_required(&tx, id)?;
    if prev.base_url != expected_base_url {
        return Err(StorageError::ProfileEndpointChanged);
    }
    if prev.revision != expected_revision {
        return Err(StorageError::ProfileRevisionChanged);
    }
    tx.execute(
        "UPDATE provider_profiles SET
            credential_ref = ?1, credential_base_url = ?2, revision = lower(hex(randomblob(16))), updated_at_ms = ?3
         WHERE id = ?4",
        params![new_ref_suffix, prev.base_url, now_ms, id],
    )
    .map_err(db_err)?;
    tx.execute(
        "INSERT INTO vault_ref_journal (ref_suffix, profile_id, state, created_at_ms, updated_at_ms)
         VALUES (?1, ?2, 'active', ?3, ?3)
         ON CONFLICT(ref_suffix) DO UPDATE SET state = 'active', updated_at_ms = ?3",
        params![new_ref_suffix, id, now_ms],
    )
    .map_err(db_err)?;
    retire_unreferenced_journal_for_profile(&tx, id, now_ms)?;
    let updated = fetch_profile_required(&tx, id)?;
    tx.commit().map_err(db_err)?;
    Ok(updated)
}

pub fn clear_profile_credential_sql(
    conn: &mut Connection,
    id: &str,
    now_ms: i64,
) -> Result<ProviderProfile, StorageError> {
    let tx = immediate(conn)?;
    let prev = fetch_profile_required(&tx, id)?;
    tx.execute(
        "UPDATE provider_profiles SET
            credential_ref = NULL, credential_base_url = NULL,
            revision = lower(hex(randomblob(16))), updated_at_ms = ?1
         WHERE id = ?2",
        params![now_ms, id],
    )
    .map_err(db_err)?;
    if let Some(old_ref) = &prev.credential_ref {
        tx.execute(
            "INSERT INTO vault_ref_journal (ref_suffix, profile_id, state, created_at_ms, updated_at_ms)
             VALUES (?1, ?2, 'cleanup_pending', ?3, ?3)
             ON CONFLICT(ref_suffix) DO UPDATE SET state = 'cleanup_pending', updated_at_ms = ?3",
            params![old_ref, id, now_ms],
        )
        .map_err(db_err)?;
    }
    retire_unreferenced_journal_for_profile(&tx, id, now_ms)?;
    let updated = fetch_profile_required(&tx, id)?;
    tx.commit().map_err(db_err)?;
    Ok(updated)
}

pub fn record_vault_ref_pending_write_sql(
    conn: &mut Connection,
    profile_id: &str,
    ref_suffix: &str,
    now_ms: i64,
) -> Result<(), StorageError> {
    conn.execute(
        "INSERT INTO vault_ref_journal (ref_suffix, profile_id, state, created_at_ms, updated_at_ms)
         VALUES (?1, ?2, 'pending_write', ?3, ?3)
         ON CONFLICT(ref_suffix) DO UPDATE SET state = 'pending_write', updated_at_ms = ?3",
        params![ref_suffix, profile_id, now_ms],
    )
    .map_err(db_err)?;
    Ok(())
}

pub fn mark_vault_ref_cleanup_pending_sql(
    conn: &mut Connection,
    ref_suffix: &str,
    now_ms: i64,
) -> Result<(), StorageError> {
    conn.execute(
        "UPDATE vault_ref_journal SET state = 'cleanup_pending', updated_at_ms = ?2
         WHERE ref_suffix = ?1
           AND ref_suffix NOT IN (SELECT credential_ref FROM provider_profiles WHERE credential_ref IS NOT NULL)",
        params![ref_suffix, now_ms],
    )
    .map_err(db_err)?;
    Ok(())
}

pub fn reconcile_vault_journal_sql(
    conn: &mut Connection,
    now_ms: i64,
    exclude_suffixes: &[String],
) -> Result<Vec<VaultJournalEntry>, StorageError> {
    let tx = immediate(conn)?;
    tx.execute(
        "UPDATE vault_ref_journal SET state = 'active', updated_at_ms = ?1
         WHERE ref_suffix IN (SELECT credential_ref FROM provider_profiles WHERE credential_ref IS NOT NULL)",
        params![now_ms],
    )
    .map_err(db_err)?;

    let demote_sql = if exclude_suffixes.is_empty() {
        "UPDATE vault_ref_journal SET state = 'cleanup_pending', updated_at_ms = ?1
         WHERE ref_suffix NOT IN (SELECT credential_ref FROM provider_profiles WHERE credential_ref IS NOT NULL)"
            .to_owned()
    } else {
        let placeholders = vec!["?"; exclude_suffixes.len()].join(", ");
        format!(
            "UPDATE vault_ref_journal SET state = 'cleanup_pending', updated_at_ms = ?1
             WHERE ref_suffix NOT IN (SELECT credential_ref FROM provider_profiles WHERE credential_ref IS NOT NULL)
               AND ref_suffix NOT IN ({placeholders})"
        )
    };
    {
        use rusqlite::ToSql;
        let params_iter = std::iter::once(&now_ms as &dyn ToSql)
            .chain(exclude_suffixes.iter().map(|s| s as &dyn ToSql));
        tx.execute(&demote_sql, rusqlite::params_from_iter(params_iter))
            .map_err(db_err)?;
    }

    let select_sql = if exclude_suffixes.is_empty() {
        "SELECT profile_id, ref_suffix, state FROM vault_ref_journal
         WHERE state = 'cleanup_pending' ORDER BY created_at_ms ASC, ref_suffix ASC"
            .to_owned()
    } else {
        let placeholders = vec!["?"; exclude_suffixes.len()].join(", ");
        format!(
            "SELECT profile_id, ref_suffix, state FROM vault_ref_journal
             WHERE state = 'cleanup_pending' AND ref_suffix NOT IN ({placeholders})
             ORDER BY created_at_ms ASC, ref_suffix ASC"
        )
    };
    let rows: Vec<VaultJournalEntry> = {
        use rusqlite::ToSql;
        let mut stmt = tx.prepare(&select_sql).map_err(db_err)?;
        let param_refs: Vec<&dyn ToSql> =
            exclude_suffixes.iter().map(|s| s as &dyn ToSql).collect();
        stmt.query_map(rusqlite::params_from_iter(param_refs), |row| {
            let state_str: String = row.get(2)?;
            Ok(VaultJournalEntry {
                profile_id: row.get(0)?,
                ref_suffix: row.get(1)?,
                state: VaultRefState::from_label(&state_str)
                    .ok_or_else(|| conv_err(2, "unknown journal state"))?,
            })
        })
        .map_err(db_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(db_err)?
    };
    tx.commit().map_err(db_err)?;
    Ok(rows)
}

pub fn delete_vault_journal_entries_sql(
    conn: &mut Connection,
    ref_suffixes: &[String],
    now_ms: i64,
) -> Result<(), StorageError> {
    let tx = immediate(conn)?;
    for suffix in ref_suffixes {
        tx.execute(
            "DELETE FROM vault_ref_journal
             WHERE ref_suffix = ?1 AND state = 'cleanup_pending'
               AND ref_suffix NOT IN (SELECT credential_ref FROM provider_profiles WHERE credential_ref IS NOT NULL)",
            params![suffix],
        )
        .map_err(db_err)?;
    }
    let _ = now_ms;
    tx.commit().map_err(db_err)?;
    Ok(())
}
