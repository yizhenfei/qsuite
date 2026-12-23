use crate::FactorServiceError;
type Result<T> = std::result::Result<T, FactorServiceError>;
use chrono::Utc;
use qsuite_factor_types::{
    gate::{redact_mining_toml, upgrade_mining_toml},
    gru::{GruMineConfig, upgrade_gru_toml},
};
use qsuite_storage::tasks::{has_column_in, table_exists_in};
use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

fn err(msg: impl Into<String>) -> FactorServiceError {
    FactorServiceError::Storage(msg.into())
}

fn now() -> String {
    Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
}

fn upgrade_diagnostic_json(record_id: i64, raw: &str) -> Result<(String, bool)> {
    let mut val: Value = serde_json::from_str(raw).map_err(|e| {
        err(format!(
            "gru_mining_attempts.id={record_id}: invalid diagnostic_json: {e}"
        ))
    })?;
    let Some(obj) = val.as_object_mut() else {
        return Ok((raw.to_owned(), false));
    };
    let mut changed = false;
    for (old, new) in [("gate1", "quality_gate"), ("gate2", "dedup_gate")] {
        if let Some(old_val) = obj.remove(old) {
            match obj.get(new) {
                Some(existing) if existing != &old_val => {
                    return Err(err(format!(
                        "gru_mining_attempts.id={record_id}: conflicting diagnostic_json keys {old} vs {new}"
                    )));
                }
                Some(_) => {}
                None => {
                    obj.insert(new.to_owned(), old_val);
                }
            }
            changed = true;
        }
    }
    if changed {
        Ok((serde_json::to_string(&val)?, true))
    } else {
        Ok((raw.to_owned(), false))
    }
}

fn map_gru_outcome(record_id: i64, raw: &str) -> Result<&'static str> {
    match raw {
        "hash_dup" => Ok("hash_dup"),
        "train_failed" => Ok("train_failed"),
        "gate1_failed" | "quality_failed" => Ok("quality_failed"),
        "gate2_dup" | "too_correlated" => Ok("too_correlated"),
        "accepted" => Ok("accepted"),
        other => Err(err(format!(
            "gru_mining_attempts.id={record_id}: unknown outcome {other:?}"
        ))),
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn mining_config_digest_redacted(toml_raw: &str) -> Option<String> {
    let mut table = toml::from_str::<toml::Table>(toml_raw).ok()?;
    if let Some(llm) = table.get_mut("llm").and_then(toml::Value::as_table_mut) {
        llm.remove("api_key");
    }
    let mut val = serde_json::to_value(table).ok()?;
    val.sort_all_objects();
    Some(sha256_hex(val.to_string().as_bytes()))
}

fn record_audit(
    tx: &Transaction<'_>,
    domain: &str,
    record_id: &str,
    old_digest: Option<&str>,
    new_digest: Option<&str>,
    audit: Value,
) -> Result<()> {
    tx.execute(
        "INSERT INTO schema_upgrade_audit(domain, record_id, old_digest, new_digest, audit_json, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            domain,
            record_id,
            old_digest,
            new_digest,
            serde_json::to_string(&audit)?,
            now(),
        ],
    )?;
    Ok(())
}

pub(crate) fn upgrade_factor_v20_in(tx: &Transaction<'_>) -> Result<()> {
    // 1. Rebuild gru_mining_attempts with semantic outcome CHECK and upgraded diagnostic_json.
    if table_exists_in(tx, "gru_mining_attempts")? {
        let has_seq: Option<i64> = if table_exists_in(tx, "sqlite_sequence")? {
            tx.query_row(
                "SELECT seq FROM sqlite_sequence WHERE name = 'gru_mining_attempts'",
                [],
                |r| r.get(0),
            )
            .optional()?
        } else {
            None
        };
        let mut rows = Vec::new();
        let original_count: i64 =
            tx.query_row("SELECT count(*) FROM gru_mining_attempts", [], |r| r.get(0))?;
        {
            let mut stmt = tx.prepare(
                "SELECT id, run_id, trial_index, factor_id, spec_hash, candidate_json, outcome, diagnostic_json, elapsed_ms, created_at
                 FROM gru_mining_attempts ORDER BY id ASC",
            )?;
            let mut q = stmt.query([])?;
            while let Some(r) = q.next()? {
                let id: i64 = r.get(0)?;
                let run_id: i64 = r.get(1)?;
                let trial_index: i64 = r.get(2)?;
                let factor_id: Option<i64> = r.get(3)?;
                let spec_hash: String = r.get(4)?;
                let candidate_json: String = r.get(5)?;
                let outcome_raw: String = r.get(6)?;
                let diag_raw: String = r.get(7)?;
                let elapsed_ms: i64 = r.get(8)?;
                let created_at: String = r.get(9)?;
                let new_outcome = map_gru_outcome(id, &outcome_raw)?;
                let (new_diag, diag_changed) = upgrade_diagnostic_json(id, &diag_raw)?;
                rows.push((
                    id,
                    run_id,
                    trial_index,
                    factor_id,
                    spec_hash,
                    candidate_json,
                    outcome_raw,
                    new_outcome,
                    new_diag,
                    diag_changed,
                    elapsed_ms,
                    created_at,
                ));
            }
        }
        let fk_target = if has_column_in(tx, "gru_mining_runs", "task_id")? {
            "task_id"
        } else {
            "id"
        };
        tx.execute_batch(&format!(
            "DROP TABLE IF EXISTS gru_mining_attempts_v20;
             CREATE TABLE gru_mining_attempts_v20 (
                 id              INTEGER PRIMARY KEY AUTOINCREMENT,
                 run_id          INTEGER NOT NULL REFERENCES gru_mining_runs({fk_target}) ON DELETE CASCADE,
                 trial_index     INTEGER NOT NULL,
                 factor_id       INTEGER REFERENCES factors(id) ON DELETE SET NULL,
                 spec_hash       TEXT NOT NULL,
                 candidate_json  TEXT NOT NULL,
                 outcome         TEXT NOT NULL CHECK (outcome IN ('hash_dup', 'train_failed', 'quality_failed', 'too_correlated', 'accepted')),
                 diagnostic_json TEXT NOT NULL,
                 elapsed_ms      INTEGER NOT NULL DEFAULT 0,
                 created_at      TEXT NOT NULL
             );"
        ))?;
        let mut max_id = 0i64;
        for (
            id,
            run_id,
            trial_index,
            factor_id,
            spec_hash,
            candidate_json,
            old_outcome,
            new_outcome,
            new_diag,
            diag_changed,
            elapsed_ms,
            created_at,
        ) in rows
        {
            max_id = max_id.max(id);
            tx.execute(
                "INSERT INTO gru_mining_attempts_v20(
                     id, run_id, trial_index, factor_id, spec_hash, candidate_json,
                     outcome, diagnostic_json, elapsed_ms, created_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                params![
                    id,
                    run_id,
                    trial_index,
                    factor_id,
                    spec_hash,
                    candidate_json,
                    new_outcome,
                    new_diag,
                    elapsed_ms,
                    created_at
                ],
            )?;
            if old_outcome != new_outcome || diag_changed {
                record_audit(
                    tx,
                    "gru_mining_attempts",
                    &id.to_string(),
                    None,
                    None,
                    json!({
                        "old_outcome": old_outcome,
                        "new_outcome": new_outcome,
                        "diagnostic_renamed": diag_changed,
                    }),
                )?;
            }
        }
        let new_count: i64 =
            tx.query_row("SELECT count(*) FROM gru_mining_attempts_v20", [], |r| {
                r.get(0)
            })?;
        if new_count != original_count {
            return Err(err(format!(
                "gru_mining_attempts row count mismatch during v20 rebuild: {original_count} != {new_count}"
            )));
        }
        tx.execute_batch(
            "DROP INDEX IF EXISTS idx_gru_mining_attempts_run;
             DROP TABLE gru_mining_attempts;
             ALTER TABLE gru_mining_attempts_v20 RENAME TO gru_mining_attempts;
             CREATE INDEX idx_gru_mining_attempts_run ON gru_mining_attempts(run_id, trial_index);",
        )?;
        let target_seq = has_seq.unwrap_or(0).max(max_id);
        if target_seq > 0 && table_exists_in(tx, "sqlite_sequence")? {
            let exists: bool = tx
                .prepare("SELECT 1 FROM sqlite_sequence WHERE name = 'gru_mining_attempts'")?
                .exists([])?;
            if exists {
                tx.execute(
                    "UPDATE sqlite_sequence SET seq = ?1 WHERE name = 'gru_mining_attempts'",
                    [target_seq],
                )?;
            } else {
                tx.execute(
                    "INSERT INTO sqlite_sequence(name, seq) VALUES ('gru_mining_attempts', ?1)",
                    [target_seq],
                )?;
            }
        }
    }

    // 2. Upgrade gru_mining_runs.config_toml & config_hash.
    if table_exists_in(tx, "gru_mining_runs")? {
        let pk_col = if has_column_in(tx, "gru_mining_runs", "task_id")? {
            "task_id"
        } else {
            "id"
        };
        let mut updates = Vec::new();
        {
            let mut stmt = tx.prepare(&format!(
                "SELECT {pk_col}, config_hash, config_toml FROM gru_mining_runs ORDER BY {pk_col} ASC"
            ))?;
            let mut q = stmt.query([])?;
            while let Some(r) = q.next()? {
                let id: i64 = r.get(0)?;
                let old_hash: String = r.get(1)?;
                let old_toml: String = r.get(2)?;
                let upgraded = upgrade_gru_toml(&old_toml).map_err(|e| {
                    err(format!(
                        "gru_mining_runs.{pk_col}={id}: failed to upgrade config_toml: {e}"
                    ))
                })?;
                if upgraded.changed {
                    let new_hash = match GruMineConfig::deserialize_toml(&upgraded.toml)
                        .and_then(|c| c.config_hash())
                    {
                        Ok(h) => h,
                        Err(_) => sha256_hex(upgraded.toml.as_bytes()),
                    };
                    updates.push((id, old_hash, new_hash, upgraded));
                }
            }
        }
        for (id, old_hash, new_hash, upgraded) in updates {
            tx.execute(
                &format!(
                    "UPDATE gru_mining_runs SET config_hash = ?1, config_toml = ?2 WHERE {pk_col} = ?3"
                ),
                params![new_hash, upgraded.toml, id],
            )?;
            record_audit(
                tx,
                "gru_mining_runs",
                &id.to_string(),
                Some(&old_hash),
                Some(&new_hash),
                json!({
                    "renamed_sections": upgraded.renamed_sections,
                    "removed_keys": upgraded.removed_keys,
                }),
            )?;
        }
    }

    // 3. Upgrade mining_runs.config_toml & config_hash (redacted in audit log).
    if table_exists_in(tx, "mining_runs")? {
        let mut updates = Vec::new();
        {
            let mut stmt =
                tx.prepare("SELECT id, config_hash, config_toml FROM mining_runs ORDER BY id ASC")?;
            let mut q = stmt.query([])?;
            while let Some(r) = q.next()? {
                let id: i64 = r.get(0)?;
                let old_hash: String = r.get(1)?;
                let old_toml: String = r.get(2)?;
                let upgraded = upgrade_mining_toml(&old_toml).map_err(|e| {
                    err(format!(
                        "mining_runs.id={id}: failed to upgrade config_toml: {e}"
                    ))
                })?;
                if upgraded.changed {
                    let new_hash =
                        mining_config_digest_redacted(&upgraded.toml).unwrap_or_else(|| {
                            sha256_hex(redact_mining_toml(&upgraded.toml).as_bytes())
                        });
                    updates.push((id, old_hash, new_hash, upgraded));
                }
            }
        }
        for (id, old_hash, new_hash, upgraded) in updates {
            tx.execute(
                "UPDATE mining_runs SET config_hash = ?1, config_toml = ?2 WHERE id = ?3",
                params![new_hash, upgraded.toml, id],
            )?;
            record_audit(
                tx,
                "mining_runs",
                &id.to_string(),
                Some(&old_hash),
                Some(&new_hash),
                json!({
                    "renamed_sections": upgraded.renamed_sections,
                    "removed_keys": upgraded.removed_keys,
                }),
            )?;
        }
    }

    Ok(())
}
