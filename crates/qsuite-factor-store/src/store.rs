use crate::*;
use chrono::{DateTime, NaiveDate, Utc};
use qsuite_factor::{FactorSpec, check_factor};
use qsuite_storage::sqlite::{self, Migration, PooledReader, SqliteConfig, SqlitePool};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
};

mod study;
use study::{load_study, require_phase};
pub mod convergence;
pub mod curation;
mod eval;
pub(crate) mod factor_sets;
mod fingerprint;
pub use fingerprint::{
    AcceptedExprFpMeta, PreparedRawFingerprint, RawFingerprintRow, active_blob_hashes_in,
    active_fingerprint_blob_hashes_in, fingerprint_control_plane_codec_ops,
};
pub const EXPR_ANALYSIS_VERSION: i64 = 1;
pub mod gp;
mod gru;
mod lgbm;
#[cfg(test)]
pub(crate) use lgbm::enqueue_segment_eval_in;
pub use lgbm::{SegmentEvalTaskRecord, active_model_blob_hashes_in, resolve_ts_zscore_col_indices};
pub(crate) mod migrate_v23;
pub(crate) mod mining;
pub mod mining_ranges;
pub mod shard_checkpoint;
pub use shard_checkpoint::{
    SHARD_CHECKPOINT_KEY, ShardCheckpointState, active_shard_checkpoint_blob_hashes_in,
};
pub(crate) mod upgrade_v20;
pub(crate) mod upgrade_v21;

#[derive(Debug, Clone)]
pub struct FactorStore {
    pool: SqlitePool,
    blobs_dir: Option<PathBuf>,
}

type Result<T> = std::result::Result<T, FactorStoreError>;
const NAMESPACE: &str = "factor";
pub const FACTOR_MIGRATIONS: &[Migration] = &[
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 1,
        name: "init_factors",
        sql: include_str!("schema.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 2,
        name: "factor_fingerprints",
        sql: include_str!("schema_v2.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 3,
        name: "mining_runs_and_attempts",
        sql: include_str!("schema_v3.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 4,
        name: "mining_messages",
        sql: include_str!("schema_v4.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 5,
        name: "factor_lgbm_specs",
        sql: include_str!("schema_v5.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 6,
        name: "rename_mining_outcomes",
        sql: include_str!("schema_v6.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 7,
        name: "factor_source_model",
        sql: include_str!("schema_v7.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 8,
        name: "factor_canonical_hashes",
        sql: include_str!("schema_v8.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 9,
        name: "research_studies",
        sql: include_str!("schema_v9.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 10,
        name: "factor_curation",
        sql: include_str!("schema_v10.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 11,
        name: "study_seed_runs",
        sql: include_str!("schema_v11.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 12,
        name: "study_combine_runs",
        sql: include_str!("schema_v12.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 13,
        name: "study_factor_sets",
        sql: include_str!("schema_v13.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 14,
        name: "lgbm_model_blobs",
        sql: "ALTER TABLE factor_lgbm_specs ADD COLUMN model_blob_sha256 TEXT NOT NULL DEFAULT '';",
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 15,
        name: "factor_fingerprints_meta_idx",
        sql: "CREATE INDEX IF NOT EXISTS idx_factor_fingerprints_factor_meta \
              ON factor_fingerprints(factor_id, universe, fp_config_hash, sample_days, security_count, data_latest_date);",
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 16,
        name: "factor_fingerprint_blobs",
        sql: "ALTER TABLE factor_fingerprints ADD COLUMN blob_sha256 TEXT NOT NULL DEFAULT '';",
    },
    Migration {
        disable_foreign_keys: true,
        namespace: NAMESPACE,
        version: 17,
        name: "gru_factors",
        sql: include_str!("schema_v17.sql"),
    },
    Migration {
        disable_foreign_keys: true,
        namespace: NAMESPACE,
        version: 18,
        name: "converge_factor_tasks",
        sql: include_str!("schema_v18.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 19,
        name: "study_accepted_expr_generation",
        sql: include_str!("schema_v19.sql"),
    },
    Migration {
        disable_foreign_keys: true,
        namespace: NAMESPACE,
        version: 20,
        name: "semantic_gru_and_mining_contracts",
        sql: include_str!("schema_v20.sql"),
    },
    Migration {
        disable_foreign_keys: true,
        namespace: NAMESPACE,
        version: 21,
        name: "study_seed_contract_convergence",
        sql: include_str!("schema_v21.sql"),
    },
    Migration {
        disable_foreign_keys: true,
        namespace: NAMESPACE,
        version: 22,
        name: "multi_market_crypto",
        sql: include_str!("schema_v22.sql"),
    },
    Migration {
        disable_foreign_keys: true,
        namespace: NAMESPACE,
        version: 23,
        name: "global_factor_mining",
        sql: include_str!("schema_v23.sql"),
    },
    Migration {
        disable_foreign_keys: true,
        namespace: NAMESPACE,
        version: 24,
        name: "size_neutralize_modes",
        sql: include_str!("schema_v24.sql"),
    },
    Migration {
        disable_foreign_keys: true,
        namespace: NAMESPACE,
        version: 25,
        name: "linear_combine",
        sql: include_str!("schema_v25.sql"),
    },
    Migration {
        disable_foreign_keys: true,
        namespace: NAMESPACE,
        version: 26,
        name: "gp_mining",
        sql: include_str!("schema_v26.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 27,
        name: "experiment_asset_tags_and_archive",
        sql: include_str!("schema_v27.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 28,
        name: "factor_is_composite",
        sql: include_str!("schema_v28.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 29,
        name: "pit_factor_sets_and_combine_context",
        sql: include_str!("schema_v29.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 30,
        name: "multifactor_rolling_pipeline",
        sql: include_str!("schema_v30.sql"),
    },
];

fn needs_backfill(conn: &Connection) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM factors WHERE kind = 'expr' AND canonical_hash IS NULL)
         OR EXISTS(SELECT 1 FROM mining_attempts WHERE expr_hash IS NOT NULL AND canonical_hash IS NULL)",
        [], |row| row.get(0),
    )?)
}

fn reject_partial_shared_upgrade(conn: &Connection) -> Result<()> {
    let has_shared: bool = conn
        .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name IN ('jobs','background_tasks')")?
        .exists([])?;
    if !has_shared {
        return Ok(());
    }
    let has_migrations: bool = conn
        .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='schema_migrations'")?
        .exists([])?;
    let jobs_converged = has_migrations
        && conn
            .prepare("SELECT 1 FROM schema_migrations WHERE namespace='jobs' AND version>=16")?
            .exists([])?;
    if !jobs_converged {
        return Err(FactorStoreError::Storage(
            "shared QSuite database requires full qsuited migration before standalone factor-store access".into(),
        ));
    }
    Ok(())
}

fn restore_jobs_v19_views_if_present_in(tx: &rusqlite::Transaction<'_>) -> Result<()> {
    let jobs_v19_applied: bool = tx
        .prepare("SELECT 1 FROM schema_migrations WHERE namespace = 'jobs' AND version >= 19")?
        .exists([])?;
    if jobs_v19_applied {
        tx.execute_batch(
            "DROP VIEW IF EXISTS accepted_attempt_fitness;
             CREATE VIEW accepted_attempt_fitness AS
             SELECT a.run_id, a.round_no, r.mining_range_id, e.fitness
             FROM mining_attempts a
             JOIN mining_runs r ON r.id = a.run_id
             JOIN mining_range_factors rf ON rf.range_id = r.mining_range_id AND rf.factor_id = a.factor_id
             JOIN factor_evals e ON e.id = rf.eval_id
             WHERE a.outcome = 'accepted';",
        )?;
    }
    Ok(())
}

pub fn migrate_factor_schema(conn: &mut Connection) -> Result<()> {
    reject_partial_shared_upgrade(conn)?;
    migrate_factor_pre_convergence_with_paths(conn, None, None)?;
    qsuite_storage::tasks::migrate_task_schema(conn)?;
    sqlite::migrate_with(
        conn,
        NAMESPACE,
        FACTOR_MIGRATIONS,
        |tx, migration| -> Result<()> {
            if migration.version == 18 {
                convergence::converge_factor_tasks_in(tx, false)?;
                qsuite_storage::tasks::verify_foreign_keys_in(tx)?;
            }
            if migration.version == 20 {
                upgrade_v20::upgrade_factor_v20_in(tx)?;
                qsuite_storage::tasks::verify_foreign_keys_in(tx)?;
            }
            if migration.version == 21 {
                upgrade_v21::upgrade_factor_v21_in(tx)?;
                qsuite_storage::tasks::verify_foreign_keys_in(tx)?;
            }
            if migration.version == 23 {
                migrate_v23::apply(tx)?;
                qsuite_storage::tasks::verify_foreign_keys_in(tx)?;
            }
            if migration.version == 24 {
                qsuite_storage::tasks::verify_foreign_keys_in(tx)?;
            }
            if migration.version == 26 {
                restore_jobs_v19_views_if_present_in(tx)?;
                qsuite_storage::tasks::verify_foreign_keys_in(tx)?;
            }
            Ok(())
        },
    )?;
    Ok(())
}
fn home_for_db(path: &Path) -> Option<&Path> {
    if path.extension()? != "db" {
        return None;
    }
    path.parent()
        .filter(|dir| dir.ends_with("db"))
        .and_then(Path::parent)
}

fn blobs_dir_for_db(db_path: &Path) -> PathBuf {
    home_for_db(db_path).map_or_else(
        || db_path.with_extension("blobs"),
        |home| home.join("blobs"),
    )
}

pub fn migrate_factor_namespace(conn: &mut Connection) -> Result<()> {
    migrate_with_override(conn, None)
}

fn migrate_with_override(conn: &mut Connection, override_dir: Option<&Path>) -> Result<()> {
    let path = conn
        .path()
        .map(Path::new)
        .filter(|p| !p.as_os_str().is_empty());
    let legacy = path
        .and_then(home_for_db)
        .map(|p| p.join("artifacts/models"));
    let blobs = override_dir
        .map(Path::to_owned)
        .or_else(|| path.map(blobs_dir_for_db));
    migrate_factor_namespace_with_paths(conn, legacy.as_deref(), blobs.as_deref())
}

pub fn migrate_factor_namespace_with_paths(
    conn: &mut Connection,
    legacy_models_dir: Option<&Path>,
    blobs_dir: Option<&Path>,
) -> Result<()> {
    reject_partial_shared_upgrade(conn)?;
    migrate_factor_pre_convergence_with_paths(conn, legacy_models_dir, blobs_dir)?;
    qsuite_storage::tasks::migrate_task_schema(conn)?;
    sqlite::migrate_with(
        conn,
        NAMESPACE,
        FACTOR_MIGRATIONS,
        |tx, migration| -> Result<()> {
            if migration.version == 18 {
                convergence::converge_factor_tasks_in(tx, false)?;
                qsuite_storage::tasks::verify_foreign_keys_in(tx)?;
            }
            if migration.version == 20 {
                upgrade_v20::upgrade_factor_v20_in(tx)?;
                qsuite_storage::tasks::verify_foreign_keys_in(tx)?;
            }
            if migration.version == 21 {
                upgrade_v21::upgrade_factor_v21_in(tx)?;
                qsuite_storage::tasks::verify_foreign_keys_in(tx)?;
            }
            if migration.version == 23 {
                migrate_v23::apply(tx)?;
                qsuite_storage::tasks::verify_foreign_keys_in(tx)?;
            }
            if migration.version == 24 {
                qsuite_storage::tasks::verify_foreign_keys_in(tx)?;
            }
            if migration.version == 26 {
                restore_jobs_v19_views_if_present_in(tx)?;
                qsuite_storage::tasks::verify_foreign_keys_in(tx)?;
            }
            Ok(())
        },
    )?;
    Ok(())
}

pub fn migrate_factor_pre_convergence_with_paths(
    conn: &mut Connection,
    legacy_models_dir: Option<&Path>,
    blobs_dir: Option<&Path>,
) -> Result<()> {
    let current = sqlite::validate_migrations(conn, NAMESPACE, FACTOR_MIGRATIONS)?;
    if current >= 18 {
        return Ok(());
    }
    let mut vacuum_after_v16 = false;
    sqlite::migrate_with(
        conn,
        NAMESPACE,
        &FACTOR_MIGRATIONS[..17],
        |tx, migration| -> Result<()> {
            if migration.version == 14 {
                lgbm::migrate_model_blobs(tx, legacy_models_dir, blobs_dir)?;
            }
            if migration.version == 16 {
                vacuum_after_v16 = fingerprint::migrate_fingerprint_blobs(tx, blobs_dir)? > 0;
            }
            Ok(())
        },
    )?;
    if vacuum_after_v16 {
        conn.execute_batch("VACUUM;")?;
    }
    if !needs_backfill(conn)? {
        return Ok(());
    }
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    for (table, column, predicate) in [
        ("factors", "expr_toml", "kind = 'expr'"),
        ("mining_attempts", "raw_expr_toml", "expr_hash IS NOT NULL"),
    ] {
        let mut select = tx.prepare(&format!(
            "SELECT id, {column}, expr_hash FROM {table} WHERE {predicate} AND canonical_hash IS NULL
             AND id > ?1 ORDER BY id LIMIT 512"
        ))?;
        let mut update =
            tx.prepare(&format!("UPDATE {table} SET canonical_hash=?1 WHERE id=?2"))?;
        let mut last = i64::MIN;
        loop {
            let rows = select
                .query_map([last], |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if rows.is_empty() {
                break;
            }
            for (id, raw, fallback) in rows {
                let hash = FactorSpec::parse_toml(&raw)
                    .and_then(|spec| check_factor(&spec))
                    .map_or(fallback, |checked| checked.canonical_hash);
                update.execute(params![hash, id])?;
                last = id;
            }
        }
    }
    tx.commit()?;
    Ok(())
}

const TIMESTAMP_FORMAT: &str = "%Y-%m-%dT%H:%M:%SZ";

fn now() -> String {
    Utc::now().format(TIMESTAMP_FORMAT).to_string()
}
fn normalize_since(since: &str) -> Result<String> {
    const DATE_FORMAT: &str = "%Y-%m-%d";
    let timestamp = if since.len() == 10 {
        NaiveDate::parse_from_str(since, DATE_FORMAT)
            .ok()
            .filter(|date| date.format(DATE_FORMAT).to_string() == since)
            .and_then(|date| date.and_hms_opt(0, 0, 0))
            .map(|date| date.and_utc())
    } else {
        DateTime::parse_from_rfc3339(since)
            .ok()
            .map(|date| date.to_utc())
    };
    timestamp
        .map(|date| date.format(TIMESTAMP_FORMAT).to_string())
        .ok_or_else(|| {
            FactorStoreError::InvalidInput(format!(
                "invalid since {since:?} (expected YYYY-MM-DD or RFC3339)"
            ))
        })
}
fn resolve(conn: &Connection, raw: &str) -> Result<i64> {
    let id = match TargetRef::parse(raw)? {
        TargetRef::Id(id) => {
            conn.query_row("SELECT id FROM factors WHERE id=?1", [id], |r| r.get(0))
        }
        TargetRef::Name(name) => conn.query_row(
            "SELECT id FROM factors WHERE name=?1 ORDER BY (market='cn_a') DESC, id ASC LIMIT 1",
            [name],
            |r| r.get(0),
        ),
    };
    id.optional()?
        .ok_or_else(|| FactorStoreError::NotFound(raw.into()))
}
fn resolve_in_market(conn: &Connection, market: &str, raw: &str) -> Result<i64> {
    let id = match TargetRef::parse(raw)? {
        TargetRef::Id(id) => conn.query_row(
            "SELECT id FROM factors WHERE id=?1 AND market=?2",
            params![id, market],
            |r| r.get(0),
        ),
        TargetRef::Name(name) => conn.query_row(
            "SELECT id FROM factors WHERE name=?1 AND market=?2",
            params![name, market],
            |r| r.get(0),
        ),
    };
    id.optional()?
        .ok_or_else(|| FactorStoreError::NotFound(raw.into()))
}
fn global_record(conn: &Connection, id: i64) -> Result<FactorRecord> {
    let mut stmt = conn.prepare_cached(
        "SELECT f.*, 'draft' AS status, NULL AS status_note FROM factors f WHERE f.id=?1",
    )?;
    let mut rows = stmt.query([id])?;
    let r = rows
        .next()?
        .ok_or_else(|| FactorStoreError::NotFound(id.to_string()))?;
    let mut parents = conn.prepare_cached(
        "SELECT parent_id FROM factor_parents WHERE child_id=?1 ORDER BY parent_id",
    )?;
    let parent_ids = parents
        .query_map([id], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    record_from_row(r, parent_ids)
}
fn range_record(conn: &Connection, range_id: i64, id: i64) -> Result<FactorRecord> {
    let mut stmt = conn.prepare_cached(
        "SELECT f.*, COALESCE(rf.status, 'draft') AS status, rf.status_note AS status_note
         FROM factors f
         LEFT JOIN mining_range_factors rf ON rf.factor_id=f.id AND rf.range_id=?2
         WHERE f.id=?1",
    )?;
    let mut rows = stmt.query([id, range_id])?;
    let r = rows
        .next()?
        .ok_or_else(|| FactorStoreError::NotFound(id.to_string()))?;
    let mut parents = conn.prepare_cached(
        "SELECT parent_id FROM factor_parents WHERE child_id=?1 ORDER BY parent_id",
    )?;
    let parent_ids = parents
        .query_map([id], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    record_from_row(r, parent_ids)
}
fn record(conn: &Connection, study_id: i64, id: i64) -> Result<FactorRecord> {
    let mut stmt = conn.prepare_cached(
        "SELECT f.*,sf.status,sf.status_note
             FROM factors f
             JOIN study_factors sf ON sf.factor_id=f.id
             WHERE f.id=?1 AND sf.study_id=?2",
    )?;
    let mut rows = stmt.query([id, study_id])?;
    let r = rows
        .next()?
        .ok_or_else(|| FactorStoreError::NotFound(id.to_string()))?;
    let mut parents = conn.prepare_cached(
        "SELECT parent_id
             FROM factor_parents
             WHERE child_id=?1
             ORDER BY parent_id",
    )?;
    let parent_ids = parents
        .query_map([id], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    record_from_row(r, parent_ids)
}

fn record_from_row(r: &rusqlite::Row<'_>, parent_ids: Vec<i64>) -> Result<FactorRecord> {
    Ok(FactorRecord {
        id: r.get("id")?,
        kind: parse_stored(r.get("kind")?)?,
        name: r.get("name")?,
        description: r.get("description")?,
        expr_toml: r.get("expr_toml")?,
        expr_hash: r.get("expr_hash")?,
        canonical_hash: r.get("canonical_hash")?,
        status: parse_stored(r.get("status")?)?,
        status_note: r.get("status_note")?,
        source: parse_stored(r.get("source")?)?,
        source_model: r.get("source_model")?,
        discovery_end_date: r.get("discovery_end_date")?,
        is_composite: r.get::<_, i64>("is_composite")? != 0,
        created_at: r.get("created_at")?,
        updated_at: r.get("updated_at")?,
        parent_ids,
    })
}
fn parse_stored<T: std::str::FromStr>(value: String) -> Result<T>
where
    T::Err: std::fmt::Display,
{
    value
        .parse::<T>()
        .map_err(|e| FactorStoreError::Storage(e.to_string()))
}
fn check_name(conn: &Connection, market: &str, name: Option<&str>, skip: i64) -> Result<()> {
    if let Some(name) = name
        && let Some(existing_id) = conn
            .query_row(
                "SELECT id FROM factors WHERE market=?1 AND name=?2 AND id!=?3",
                params![market, name, skip],
                |r| r.get(0),
            )
            .optional()?
    {
        return Err(FactorStoreError::DuplicateName {
            existing_id,
            name: name.into(),
        });
    }
    Ok(())
}
fn reusable(conn: &Connection, study_id: i64, hash: &str, kind: FactorKind) -> Result<Option<i64>> {
    let found = conn
        .query_row(
            "SELECT f.id,f.kind,sf.factor_id IS NOT NULL
             FROM factors f
             LEFT JOIN study_factors sf ON sf.factor_id=f.id AND sf.study_id=?1
             WHERE f.market=(SELECT market FROM studies WHERE id=?1) AND f.expr_hash=?2",
            params![study_id, hash],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, bool>(2)?,
                ))
            },
        )
        .optional()?;
    match found {
        Some((existing_id, k, attached)) if attached || k != kind.to_string() => {
            Err(FactorStoreError::DuplicateExprHash {
                existing_id,
                expr_hash: hash.into(),
            })
        }
        Some((id, _, _)) => Ok(Some(id)),
        None => Ok(None),
    }
}
fn attach(db: &Connection, study_id: i64, id: i64, origin: StudyFactorOrigin) -> Result<()> {
    let status = if origin == StudyFactorOrigin::Combined {
        "evaluated"
    } else {
        "draft"
    };
    db.execute(
        "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
             VALUES(?1,?2,?3,?4,?5,?5)",
        params![study_id, id, status, origin.to_string(), now()],
    )?;
    Ok(())
}
fn production_phase_for_factor(
    db: &Connection,
    kind: FactorKind,
    factor_id: i64,
) -> Result<PhaseKind> {
    match kind {
        FactorKind::Expr => Ok(PhaseKind::FactorScreening),
        FactorKind::Lgbm | FactorKind::Linear => Ok(PhaseKind::FactorCombine),
        FactorKind::Gru => {
            let is_combine: bool = db
                .query_row(
                    "SELECT factor_set_id IS NOT NULL FROM factor_gru_specs WHERE factor_id=?1",
                    [factor_id],
                    |r| r.get(0),
                )
                .optional()?
                .unwrap_or(false);
            Ok(if is_combine {
                PhaseKind::FactorCombine
            } else {
                PhaseKind::FactorScreening
            })
        }
    }
}
impl FactorStore {
    fn default_id_if_any(&self) -> Result<Option<i64>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(None);
        };
        Ok(conn
            .query_row(
                "SELECT id FROM studies WHERE is_default=1 ORDER BY (market='cn_a') DESC, id ASC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .optional()?)
    }
    pub fn lookup_factor_hashes(
        &self,
        hashes: &[&str],
    ) -> Result<std::collections::HashMap<String, (i64, FactorStatus)>> {
        let Some(study_id) = self.default_id_if_any()? else {
            return Ok(Default::default());
        };
        self.lookup_factor_hashes_in_study(study_id, hashes)
    }
    pub fn lookup_factor_hashes_in_study(
        &self,
        study_id: i64,
        hashes: &[&str],
    ) -> Result<std::collections::HashMap<String, (i64, FactorStatus)>> {
        let mut found = std::collections::HashMap::new();
        if hashes.is_empty() {
            return Ok(found);
        }
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(found);
        };
        for chunk in hashes.chunks(900) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let mut stmt = conn.prepare(&format!(
                "SELECT expr_hash,id,sf.status
             FROM factors f
             JOIN study_factors sf ON sf.factor_id=f.id
             WHERE sf.study_id={study_id} AND expr_hash IN ({placeholders})"
            ))?;
            let mut rows = stmt.query(rusqlite::params_from_iter(chunk))?;
            while let Some(row) = rows.next()? {
                found.insert(row.get(0)?, (row.get(1)?, parse_stored(row.get(2)?)?));
            }
        }
        Ok(found)
    }
    pub fn lookup_factor_hashes_in_range(
        &self,
        range_id: i64,
        hashes: &[&str],
    ) -> Result<std::collections::HashMap<String, (i64, FactorStatus)>> {
        let mut found = std::collections::HashMap::new();
        if hashes.is_empty() {
            return Ok(found);
        }
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(found);
        };
        for chunk in hashes.chunks(900) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let mut stmt = conn.prepare(&format!(
                "SELECT f.expr_hash, f.id, rf.status
                 FROM factors f
                 JOIN mining_range_factors rf ON rf.factor_id = f.id
                 WHERE rf.range_id = {range_id} AND f.expr_hash IN ({placeholders})"
            ))?;
            let mut rows = stmt.query(rusqlite::params_from_iter(chunk))?;
            while let Some(row) = rows.next()? {
                found.insert(row.get(0)?, (row.get(1)?, parse_stored(row.get(2)?)?));
            }
        }
        Ok(found)
    }
    pub fn list_accepted_expressions_in_range(&self, range_id: i64) -> Result<Vec<FactorRecord>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let mut stmt = conn.prepare(
            "SELECT f.*, rf.status, rf.status_note, p.parent_id
             FROM factors f
             JOIN mining_range_factors rf ON rf.factor_id = f.id
             LEFT JOIN factor_parents p ON p.child_id = f.id
             WHERE rf.range_id = ?1 AND rf.status = 'accepted' AND f.kind = 'expr'
             ORDER BY f.id, p.parent_id",
        )?;
        let mut rows = stmt.query([range_id])?;
        let mut records = Vec::<FactorRecord>::new();
        while let Some(row) = rows.next()? {
            let id: i64 = row.get("id")?;
            if records.last().is_none_or(|r| r.id != id) {
                records.push(record_from_row(row, Vec::new())?);
            }
            if let Some(parent) = row.get::<_, Option<i64>>("parent_id")? {
                records
                    .last_mut()
                    .expect("current record")
                    .parent_ids
                    .push(parent);
            }
        }
        Ok(records)
    }
    pub fn list_accepted_expressions(&self) -> Result<Vec<FactorRecord>> {
        let Some(study_id) = self.default_id_if_any()? else {
            return Ok(Vec::new());
        };
        self.list_accepted_expressions_in_study(study_id)
    }
    pub fn list_accepted_expressions_in_study(&self, study_id: i64) -> Result<Vec<FactorRecord>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let mut stmt = conn.prepare(
            "SELECT f.*,sf.status,sf.status_note,p.parent_id FROM factors f JOIN study_factors sf ON sf.factor_id=f.id LEFT JOIN factor_parents p ON p.child_id=f.id
            WHERE sf.study_id=?1 AND sf.status='accepted' AND f.kind='expr' ORDER BY f.id,p.parent_id",
        )?;
        let mut rows = stmt.query([study_id])?;
        let mut records = Vec::<FactorRecord>::new();
        while let Some(row) = rows.next()? {
            let id: i64 = row.get("id")?;
            if records.last().is_none_or(|r| r.id != id) {
                records.push(record_from_row(row, Vec::new())?);
            }
            if let Some(parent) = row.get::<_, Option<i64>>("parent_id")? {
                records
                    .last_mut()
                    .expect("current record")
                    .parent_ids
                    .push(parent);
            }
        }
        Ok(records)
    }
    pub fn open_pool_default(path: impl Into<PathBuf>) -> Result<Self> {
        Self::open_pool(path, &SqliteConfig::default())
    }

    pub fn open_pool(path: impl Into<PathBuf>, config: &SqliteConfig) -> Result<Self> {
        let path = path.into();
        let pool = SqlitePool::open_with_init(&path, config, 4, |conn| {
            reject_partial_shared_upgrade(conn)?;
            migrate_factor_namespace(conn)
        })?;
        Ok(Self {
            pool,
            blobs_dir: None,
        })
    }

    /// Opens a read-only `FactorStore` pool if and only if the database file already exists and is migrated.
    /// Returns `Ok(None)` without creating any file or directory when missing.
    pub fn open_read_only_if_exists(
        path: impl AsRef<Path>,
        config: &SqliteConfig,
    ) -> Result<Option<Self>> {
        let Some(pool) = SqlitePool::open_read_only_if_exists(path, config, 2)? else {
            return Ok(None);
        };
        let valid = {
            let mut conn = pool.read();
            let has_factors: bool = conn.query_row(
                "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'factors')",
                [],
                |row| row.get(0),
            )?;
            match sqlite::validate_migrations(&mut conn, NAMESPACE, FACTOR_MIGRATIONS)? {
                0 if has_factors => {
                    return Err(FactorStoreError::Storage(
                        "factor schema has no migration metadata. Record a migration baseline before reading.".into(),
                    ));
                }
                0 => false,
                version if version == i64::from(CURRENT_DB_VERSION) => true,
                found => {
                    return Err(FactorStoreError::UnsupportedVersion {
                        found,
                        supported: i64::from(CURRENT_DB_VERSION),
                    });
                }
            }
        };
        Ok(valid.then_some(Self {
            pool,
            blobs_dir: None,
        }))
    }

    pub fn from_pool(pool: SqlitePool) -> Self {
        Self {
            blobs_dir: None,
            pool,
        }
    }

    pub fn with_blobs_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.blobs_dir = Some(dir.into());
        self
    }

    pub fn blobs_dir(&self) -> PathBuf {
        self.blobs_dir
            .clone()
            .unwrap_or_else(|| blobs_dir_for_db(self.path()))
    }

    pub fn path(&self) -> &Path {
        self.pool.path()
    }

    fn require_database(&self, _target: &str) -> Result<()> {
        Ok(())
    }

    pub fn write_tx<T>(&self, work: impl FnOnce(&Transaction<'_>) -> Result<T>) -> Result<T> {
        self.pool.write_tx(work)
    }

    fn initialized_reader(&self) -> Result<PooledReader<'_>> {
        Ok(self.pool.read())
    }

    fn open_ro_if_exists(&self) -> Result<Option<PooledReader<'_>>> {
        Ok(Some(self.pool.read()))
    }
    pub fn create_factor(&self, input: CreateFactorInput<'_>) -> Result<FactorRecord> {
        self.create_factor_in_study(self.resolve_study(None)?.id, input)
    }
    pub fn create_factor_in_study(
        &self,
        study_id: i64,
        input: CreateFactorInput<'_>,
    ) -> Result<FactorRecord> {
        self.write_tx(|tx| Self::create_factor_in_study_in(tx, study_id, input))
    }

    pub fn create_global_factor(
        &self,
        market: &str,
        input: CreateFactorInput<'_>,
        mining_range_id: Option<i64>,
        stamp_watermark: bool,
    ) -> Result<FactorRecord> {
        self.write_tx(|tx| {
            Self::create_global_factor_in(tx, market, input, mining_range_id, stamp_watermark)
        })
    }

    pub fn create_global_factor_in(
        tx: &Transaction<'_>,
        market: &str,
        input: CreateFactorInput<'_>,
        mining_range_id: Option<i64>,
        stamp_watermark: bool,
    ) -> Result<FactorRecord> {
        let range = mining_range_id
            .map(|id| mining_ranges::load_mining_range(tx, id))
            .transpose()?;
        if let Some(ref r) = range {
            mining_ranges::require_active_range(r)?;
            if r.market != market {
                return Err(FactorStoreError::InvalidInput(format!(
                    "mining range market ({}) does not match factor market ({market})",
                    r.market
                )));
            }
        }
        let market_domain = market
            .parse::<qsuite_core::MarketDomain>()
            .map_err(|e| FactorStoreError::InvalidInput(e.to_string()))?;
        let spec = FactorSpec::parse_toml(input.expr_toml).map_err(FactorStoreError::Factor)?;
        let checked = qsuite_factor::check_factor_for_market(&spec, market_domain)
            .map_err(FactorStoreError::Factor)?;
        let hash = checked.expr_hash;
        if input.source == FactorSource::Gru {
            return Err(FactorStoreError::InvalidInput(
                "expression factors cannot use GRU source".into(),
            ));
        }
        let found: Option<(i64, String, bool)> = if let Some(rid) = mining_range_id {
            tx.query_row(
                "SELECT f.id, f.kind, rf.factor_id IS NOT NULL
                 FROM factors f
                 LEFT JOIN mining_range_factors rf ON rf.factor_id=f.id AND rf.range_id=?1
                 WHERE f.market=?2 AND f.expr_hash=?3",
                params![rid, market, hash],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?
        } else {
            tx.query_row(
                "SELECT f.id, f.kind, 1 FROM factors f WHERE f.market=?1 AND f.expr_hash=?2",
                params![market, hash],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?
        };
        let mut reuse = match found {
            Some((existing_id, k, attached)) if attached || k != "expr" => {
                return Err(FactorStoreError::DuplicateExprHash {
                    existing_id,
                    expr_hash: hash,
                });
            }
            Some((id, _, _)) => Some(id),
            None => None,
        };
        if reuse.is_none()
            && input.source == FactorSource::Llm
            && let Some(rid) = mining_range_id
        {
            let mut stmt = tx.prepare(
                "SELECT f.id, f.expr_toml, rf.factor_id IS NOT NULL
                 FROM factors f
                 LEFT JOIN mining_range_factors rf ON rf.factor_id=f.id AND rf.range_id=?1
                 WHERE f.market=?2 AND f.kind='expr' AND f.canonical_hash=?3
                 ORDER BY (f.source='manual') DESC, f.id ASC",
            )?;
            let mut rows = stmt.query(params![rid, market, checked.canonical_hash])?;
            while let Some(row) = rows.next()? {
                let raw: String = row.get(1)?;
                if FactorSpec::parse_toml(&raw)
                    .and_then(|s| qsuite_factor::check_factor_for_market(&s, market_domain))
                    .is_ok_and(|c| c.oriented_canonical_hash == checked.oriented_canonical_hash)
                {
                    let existing_id = row.get(0)?;
                    if row.get::<_, bool>(2)? {
                        return Err(FactorStoreError::DuplicateExprHash {
                            existing_id,
                            expr_hash: hash,
                        });
                    }
                    reuse = Some(existing_id);
                    break;
                }
            }
        }
        let discovery_end = range
            .as_ref()
            .filter(|_| input.source == FactorSource::Llm || stamp_watermark)
            .map(|r| r.end_date.as_str());
        let id = if let Some(id) = reuse {
            tx.execute(
                "UPDATE factors SET canonical_hash=?1 WHERE id=?2 AND canonical_hash IS NULL",
                params![checked.canonical_hash, id],
            )?;
            if let Some(end) = discovery_end {
                mining_ranges::tighten_discovery_watermark_in(tx, id, end, stamp_watermark)?;
            }
            id
        } else {
            if let Some(name) = input.name {
                validate_factor_name(name)?;
            }
            check_name(tx, market, input.name, 0)?;
            let parents = input
                .parents
                .iter()
                .map(|p| resolve_in_market(tx, market, p))
                .collect::<Result<BTreeSet<_>>>()?;
            let source_model = input.source_model.map(str::trim).filter(|s| !s.is_empty());
            let is_composite = i64::from(input.is_composite || !parents.is_empty());
            tx.execute(
                "INSERT INTO factors (market,name,description,expr_toml,expr_hash,source,source_model,discovery_end_date,is_composite,created_at,updated_at,canonical_hash)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?10,?11)",
                params![
                    market,
                    input.name,
                    input.description,
                    input.expr_toml,
                    hash,
                    input.source.to_string(),
                    source_model,
                    discovery_end,
                    is_composite,
                    now(),
                    checked.canonical_hash
                ],
            )?;
            let id = tx.last_insert_rowid();
            for parent in parents {
                tx.execute(
                    "INSERT INTO factor_parents(child_id,parent_id) VALUES (?1,?2)",
                    [id, parent],
                )?;
            }
            id
        };
        global_record(tx, id)
    }

    pub fn create_factor_in_study_in(
        tx: &Transaction<'_>,
        study_id: i64,
        input: CreateFactorInput<'_>,
    ) -> Result<FactorRecord> {
        let study = load_study(tx, Some(study_id))?;
        require_phase(&study, PhaseKind::FactorScreening)?;
        let market_domain = study
            .market
            .parse::<qsuite_core::MarketDomain>()
            .map_err(|e| FactorStoreError::InvalidInput(e.to_string()))?;
        let spec = FactorSpec::parse_toml(input.expr_toml).map_err(FactorStoreError::Factor)?;
        let checked = qsuite_factor::check_factor_for_market(&spec, market_domain)
            .map_err(FactorStoreError::Factor)?;
        let hash = checked.expr_hash;
        let mut reuse = reusable(tx, study_id, &hash, FactorKind::Expr)?;
        if reuse.is_none() && input.source == FactorSource::Llm {
            let mut stmt=tx.prepare("SELECT f.id,f.expr_toml,sf.factor_id IS NOT NULL
                 FROM factors f LEFT JOIN study_factors sf ON sf.factor_id=f.id AND sf.study_id=?1
                 WHERE f.market=?2 AND f.kind='expr' AND f.canonical_hash=?3 ORDER BY (f.source='manual') DESC,f.id ASC")?;
            let mut rows = stmt.query(params![study_id, study.market, checked.canonical_hash])?;
            while let Some(row) = rows.next()? {
                let raw: String = row.get(1)?;
                if FactorSpec::parse_toml(&raw)
                    .and_then(|s| qsuite_factor::check_factor_for_market(&s, market_domain))
                    .is_ok_and(|c| c.oriented_canonical_hash == checked.oriented_canonical_hash)
                {
                    let existing_id = row.get(0)?;
                    if row.get::<_, bool>(2)? {
                        return Err(FactorStoreError::DuplicateExprHash {
                            existing_id,
                            expr_hash: hash,
                        });
                    }
                    reuse = Some(existing_id);
                    break;
                }
            }
        }
        let id = if let Some(id) = reuse {
            tx.execute(
                "UPDATE factors SET canonical_hash=?1 WHERE id=?2 AND canonical_hash IS NULL",
                params![checked.canonical_hash, id],
            )?;
            id
        } else {
            if let Some(name) = input.name {
                validate_factor_name(name)?;
            }
            check_name(tx, &study.market, input.name, 0)?;
            let parents = input
                .parents
                .iter()
                .map(|p| resolve(tx, p))
                .collect::<Result<BTreeSet<_>>>()?;
            let source_model = input.source_model.map(str::trim).filter(|s| !s.is_empty());
            let is_composite = i64::from(input.is_composite || !parents.is_empty());
            tx.execute(
     "INSERT INTO factors (market,name,description,expr_toml,expr_hash,source,source_model,is_composite,created_at,updated_at,canonical_hash)
                        VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?9,?10)",
                        params![study.market,input.name,input.description,input.expr_toml,hash,input.source.to_string(),source_model,is_composite,now(),checked.canonical_hash])?;
            let id = tx.last_insert_rowid();
            for parent in parents {
                tx.execute(
                    "INSERT INTO factor_parents(child_id,parent_id) VALUES (?1,?2)",
                    [id, parent],
                )?;
            }
            id
        };
        tx.execute(
            "INSERT INTO factor_expr_analysis(expr_hash, analysis_version, warmup_days)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(expr_hash, analysis_version) DO UPDATE SET warmup_days = excluded.warmup_days",
            params![hash, EXPR_ANALYSIS_VERSION, checked.warmup_days as i64],
        )?;
        attach(
            tx,
            study_id,
            id,
            match input.source {
                FactorSource::Gru => {
                    return Err(FactorStoreError::InvalidInput(
                        "expression factors cannot use GRU source".into(),
                    ));
                }
                FactorSource::Llm | FactorSource::Gp => StudyFactorOrigin::Mined,
                FactorSource::Manual => StudyFactorOrigin::Manual,
            },
        )?;
        record(tx, study_id, id)
    }
    pub fn study_accepted_generation(&self, study_id: i64) -> Result<i64> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(0);
        };
        Self::study_accepted_generation_in(&conn, study_id)
    }

    pub fn study_accepted_generation_in(tx: &Connection, study_id: i64) -> Result<i64> {
        Ok(tx
            .query_row(
                "SELECT accepted_expr_generation FROM studies WHERE id = ?1",
                [study_id],
                |row| row.get(0),
            )
            .optional()?
            .unwrap_or(0))
    }

    pub fn range_accepted_generation(&self, range_id: i64) -> Result<i64> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(0);
        };
        Self::range_accepted_generation_in(&conn, range_id)
    }

    pub fn range_accepted_generation_in(tx: &Connection, range_id: i64) -> Result<i64> {
        Ok(tx
            .query_row(
                "SELECT accepted_expr_generation FROM mining_ranges WHERE id = ?1",
                [range_id],
                |row| row.get(0),
            )
            .optional()?
            .unwrap_or(0))
    }

    pub fn is_factor_accepted_in(tx: &Connection, study_id: i64, factor_id: i64) -> Result<bool> {
        Ok(tx.query_row(
            "SELECT EXISTS(
                     SELECT 1 FROM study_factors sf
                     JOIN factors f ON f.id = sf.factor_id
                     WHERE sf.study_id = ?1 AND sf.factor_id = ?2
                       AND sf.status = 'accepted' AND f.kind = 'expr'
                 )",
            params![study_id, factor_id],
            |row| row.get::<_, i64>(0),
        )? != 0)
    }

    pub fn is_factor_accepted_in_range(
        tx: &Connection,
        range_id: i64,
        factor_id: i64,
    ) -> Result<bool> {
        Ok(tx.query_row(
            "SELECT EXISTS(
                     SELECT 1 FROM mining_range_factors rf
                     JOIN factors f ON f.id = rf.factor_id
                     WHERE rf.range_id = ?1 AND rf.factor_id = ?2
                       AND rf.status = 'accepted' AND f.kind = 'expr'
                 )",
            params![range_id, factor_id],
            |row| row.get::<_, i64>(0),
        )? != 0)
    }

    pub fn scan_accepted_expr_page(
        &self,
        study_id: i64,
        after_id: i64,
        limit: usize,
    ) -> Result<Vec<(i64, String)>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let mut stmt = conn.prepare_cached(
            "SELECT f.id, f.expr_toml
             FROM study_factors sf
             JOIN factors f ON f.id = sf.factor_id
             WHERE sf.study_id = ?1 AND sf.status = 'accepted' AND f.kind = 'expr'
               AND f.id > ?2
             ORDER BY f.id ASC
             LIMIT ?3",
        )?;
        let rows = stmt
            .query_map(params![study_id, after_id, limit as i64], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn scan_accepted_expr_page_in_range(
        &self,
        range_id: i64,
        after_id: i64,
        limit: usize,
    ) -> Result<Vec<(i64, String)>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let mut stmt = conn.prepare_cached(
            "SELECT f.id, f.expr_toml
             FROM mining_range_factors rf
             JOIN factors f ON f.id = rf.factor_id
             WHERE rf.range_id = ?1 AND rf.status = 'accepted' AND f.kind = 'expr'
               AND f.id > ?2
             ORDER BY f.id ASC
             LIMIT ?3",
        )?;
        let rows = stmt
            .query_map(params![range_id, after_id, limit as i64], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn load_factor_exprs_by_ids(
        &self,
        study_id: i64,
        ids: &[i64],
    ) -> Result<std::collections::BTreeMap<i64, String>> {
        let mut out = std::collections::BTreeMap::new();
        if ids.is_empty() {
            return Ok(out);
        }
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(out);
        };
        let mut unique: Vec<i64> = ids
            .iter()
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        unique.sort_unstable();
        for chunk in unique.chunks(500) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let mut stmt = conn.prepare_cached(&format!(
                "SELECT f.id, f.expr_toml
                 FROM study_factors sf
                 JOIN factors f ON f.id = sf.factor_id
                 WHERE sf.study_id = ?1 AND f.kind = 'expr' AND f.id IN ({placeholders})"
            ))?;
            stmt.raw_bind_parameter(1, study_id)?;
            for (idx, id) in chunk.iter().enumerate() {
                stmt.raw_bind_parameter(idx + 2, id)?;
            }
            let mut rows = stmt.raw_query();
            while let Some(row) = rows.next()? {
                out.insert(row.get(0)?, row.get(1)?);
            }
        }
        Ok(out)
    }

    pub fn load_factor_exprs_by_ids_in_range(
        &self,
        range_id: i64,
        ids: &[i64],
    ) -> Result<std::collections::BTreeMap<i64, String>> {
        let mut out = std::collections::BTreeMap::new();
        if ids.is_empty() {
            return Ok(out);
        }
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(out);
        };
        let mut unique: Vec<i64> = ids
            .iter()
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        unique.sort_unstable();
        for chunk in unique.chunks(500) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let mut stmt = conn.prepare_cached(&format!(
                "SELECT f.id, f.expr_toml
                 FROM mining_range_factors rf
                 JOIN factors f ON f.id = rf.factor_id
                 WHERE rf.range_id = ?1 AND f.kind = 'expr' AND f.id IN ({placeholders})"
            ))?;
            stmt.raw_bind_parameter(1, range_id)?;
            for (idx, id) in chunk.iter().enumerate() {
                stmt.raw_bind_parameter(idx + 2, id)?;
            }
            let mut rows = stmt.raw_query();
            while let Some(row) = rows.next()? {
                out.insert(row.get(0)?, row.get(1)?);
            }
        }
        Ok(out)
    }

    pub fn max_accepted_expr_warmup_in_study(&self, study_id: i64) -> Result<usize> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(0);
        };
        let mut after_id = i64::MIN;
        let mut missing_to_write: Vec<(String, i64)> = Vec::new();
        loop {
            let page: Vec<(i64, String, String)> = {
                let mut stmt = conn.prepare_cached(
                    "SELECT f.id, f.expr_hash, f.expr_toml
                     FROM study_factors sf
                     JOIN factors f ON f.id = sf.factor_id
                     LEFT JOIN factor_expr_analysis a
                       ON a.expr_hash = f.expr_hash AND a.analysis_version = ?2
                     WHERE sf.study_id = ?1 AND sf.status = 'accepted' AND f.kind = 'expr'
                       AND f.id > ?3 AND a.warmup_days IS NULL
                     ORDER BY f.id ASC
                     LIMIT 256",
                )?;
                stmt.query_map(params![study_id, EXPR_ANALYSIS_VERSION, after_id], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?
            };
            if page.is_empty() {
                break;
            }
            for (id, expr_hash, expr_toml) in page {
                after_id = id;
                let spec = FactorSpec::parse_toml(&expr_toml).map_err(FactorStoreError::Factor)?;
                let checked = check_factor(&spec).map_err(FactorStoreError::Factor)?;
                missing_to_write.push((expr_hash, checked.warmup_days as i64));
            }
        }
        drop(conn);
        if !missing_to_write.is_empty() {
            self.write_tx(|tx| {
                let mut stmt = tx.prepare_cached(
                    "INSERT INTO factor_expr_analysis(expr_hash, analysis_version, warmup_days)
                     VALUES (?1, ?2, ?3)
                     ON CONFLICT(expr_hash, analysis_version) DO UPDATE SET warmup_days = excluded.warmup_days",
                )?;
                for (expr_hash, warmup_days) in &missing_to_write {
                    stmt.execute(params![expr_hash, EXPR_ANALYSIS_VERSION, warmup_days])?;
                }
                Ok(())
            })?;
        }
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(0);
        };
        let max_warmup: i64 = conn.query_row(
            "SELECT COALESCE(MAX(a.warmup_days), 0)
             FROM study_factors sf
             JOIN factors f ON f.id = sf.factor_id
             JOIN factor_expr_analysis a
               ON a.expr_hash = f.expr_hash AND a.analysis_version = ?2
             WHERE sf.study_id = ?1 AND sf.status = 'accepted' AND f.kind = 'expr'",
            params![study_id, EXPR_ANALYSIS_VERSION],
            |row| row.get(0),
        )?;
        Ok(usize::try_from(max_warmup.max(0)).unwrap_or(0))
    }

    pub fn max_accepted_expr_warmup_in_range(&self, range_id: i64) -> Result<usize> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(0);
        };
        let mut after_id = i64::MIN;
        let mut missing_to_write: Vec<(String, i64)> = Vec::new();
        loop {
            let page: Vec<(i64, String, String)> = {
                let mut stmt = conn.prepare_cached(
                    "SELECT f.id, f.expr_hash, f.expr_toml
                     FROM mining_range_factors rf
                     JOIN factors f ON f.id = rf.factor_id
                     LEFT JOIN factor_expr_analysis a
                       ON a.expr_hash = f.expr_hash AND a.analysis_version = ?2
                     WHERE rf.range_id = ?1 AND rf.status = 'accepted' AND f.kind = 'expr'
                       AND f.id > ?3 AND a.warmup_days IS NULL
                     ORDER BY f.id ASC
                     LIMIT 256",
                )?;
                stmt.query_map(params![range_id, EXPR_ANALYSIS_VERSION, after_id], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?
            };
            if page.is_empty() {
                break;
            }
            for (id, expr_hash, expr_toml) in page {
                after_id = id;
                let spec = FactorSpec::parse_toml(&expr_toml).map_err(FactorStoreError::Factor)?;
                let checked = check_factor(&spec).map_err(FactorStoreError::Factor)?;
                missing_to_write.push((expr_hash, checked.warmup_days as i64));
            }
        }
        drop(conn);
        if !missing_to_write.is_empty() {
            self.write_tx(|tx| {
                let mut stmt = tx.prepare_cached(
                    "INSERT INTO factor_expr_analysis(expr_hash, analysis_version, warmup_days)
                     VALUES (?1, ?2, ?3)
                     ON CONFLICT(expr_hash, analysis_version) DO UPDATE SET warmup_days = excluded.warmup_days",
                )?;
                for (expr_hash, warmup_days) in &missing_to_write {
                    stmt.execute(params![expr_hash, EXPR_ANALYSIS_VERSION, warmup_days])?;
                }
                Ok(())
            })?;
        }
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(0);
        };
        let max_warmup: i64 = conn.query_row(
            "SELECT COALESCE(MAX(a.warmup_days), 0)
             FROM mining_range_factors rf
             JOIN factors f ON f.id = rf.factor_id
             JOIN factor_expr_analysis a
               ON a.expr_hash = f.expr_hash AND a.analysis_version = ?2
             WHERE rf.range_id = ?1 AND rf.status = 'accepted' AND f.kind = 'expr'",
            params![range_id, EXPR_ANALYSIS_VERSION],
            |row| row.get(0),
        )?;
        Ok(usize::try_from(max_warmup.max(0)).unwrap_or(0))
    }

    pub fn get_global_factor(&self, target: &str) -> Result<FactorRecord> {
        let conn = self
            .open_ro_if_exists()?
            .ok_or_else(|| FactorStoreError::NotFound(target.into()))?;
        let tx = conn.unchecked_transaction()?;
        global_record(&tx, resolve(&tx, target)?)
    }

    pub fn update_global_factor(
        &self,
        target: &str,
        name: Option<Option<&str>>,
        description: Option<Option<&str>>,
    ) -> Result<FactorRecord> {
        self.write_tx(|tx| {
            let id = resolve(tx, target)?;
            let existing = global_record(tx, id)?;
            if let Some(Some(n)) = name {
                validate_factor_name(n)?;
                let market: String =
                    tx.query_row("SELECT market FROM factors WHERE id=?1", [id], |r| r.get(0))?;
                check_name(tx, &market, Some(n), id)?;
            }
            if name.is_some() || description.is_some() {
                tx.execute(
                    "UPDATE factors SET name=?, description=?, updated_at=? WHERE id=?",
                    params![
                        name.unwrap_or(existing.name.as_deref()),
                        description.unwrap_or(existing.description.as_deref()),
                        now(),
                        id
                    ],
                )?;
            }
            global_record(tx, id)
        })
    }
    pub fn get_factor(&self, target: &str) -> Result<FactorRecord> {
        self.get_factor_in_study(None, target)
    }
    pub fn get_factor_in_study(&self, study_id: Option<i64>, target: &str) -> Result<FactorRecord> {
        let mut conn = self
            .open_ro_if_exists()?
            .ok_or_else(|| FactorStoreError::NotFound(target.into()))?;
        let tx = conn.transaction()?;
        record(&tx, load_study(&tx, study_id)?.id, resolve(&tx, target)?)
    }
    pub fn get_factor_in_study_in(
        tx: &Transaction<'_>,
        study_id: Option<i64>,
        target: &str,
    ) -> Result<FactorRecord> {
        record(tx, load_study(tx, study_id)?.id, resolve(tx, target)?)
    }
    pub fn update_factor_status(&self, input: UpdateStatusInput<'_>) -> Result<FactorRecord> {
        self.require_database(input.target)?;
        self.update_factor_status_in_study(self.resolve_study(None)?.id, input)
    }
    pub fn update_factor_status_in_study(
        &self,
        study_id: i64,
        input: UpdateStatusInput<'_>,
    ) -> Result<FactorRecord> {
        if let Some(name) = input.name {
            validate_factor_name(name)?;
        }
        self.update_factor_in_study(
            study_id,
            UpdateFactorInput {
                target: input.target,
                status: Some(input.new_status),
                name: input.name.map(Some),
                description: input.description.map(Some),
                status_note: input.status_note.map(Some),
            },
        )
    }
    pub fn update_factor_status_in_study_in(
        tx: &Transaction<'_>,
        study_id: i64,
        input: UpdateStatusInput<'_>,
    ) -> Result<FactorRecord> {
        if let Some(name) = input.name {
            validate_factor_name(name)?;
        }
        Self::update_factor_in_study_in(
            tx,
            study_id,
            UpdateFactorInput {
                target: input.target,
                status: Some(input.new_status),
                name: input.name.map(Some),
                description: input.description.map(Some),
                status_note: input.status_note.map(Some),
            },
        )
    }

    pub fn update_factor(&self, input: UpdateFactorInput<'_>) -> Result<FactorRecord> {
        self.require_database(input.target)?;
        self.update_factor_in_study(self.resolve_study(None)?.id, input)
    }
    pub fn update_factor_in_study(
        &self,
        study_id: i64,
        input: UpdateFactorInput<'_>,
    ) -> Result<FactorRecord> {
        self.require_database(input.target)?;
        self.write_tx(|tx| Self::update_factor_in_study_in(tx, study_id, input))
    }
    pub fn update_factor_in_study_in(
        tx: &Transaction<'_>,
        study_id: i64,
        input: UpdateFactorInput<'_>,
    ) -> Result<FactorRecord> {
        let id = resolve(tx, input.target)?;
        let study = load_study(tx, Some(study_id))?;
        let existing = record(tx, study_id, id)?;
        if input.status.is_some() || input.status_note.is_some() {
            require_phase(&study, production_phase_for_factor(tx, existing.kind, id)?)?;
        }
        let status = input.status.unwrap_or(existing.status).to_string();
        if matches!(
            input.status,
            Some(FactorStatus::Accepted | FactorStatus::Evaluated)
        ) && !tx.query_row(
            "SELECT EXISTS(SELECT 1
             FROM study_segment_evals
             WHERE factor_id=?1 AND study_id=?2 AND segment_seq<=?3)",
            params![id, study_id, study.current_segment_seq],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(FactorStoreError::InvalidStatusTransition(format!(
                "cannot mark factor as '{status}' without at least one evaluation record"
            )));
        }
        if let Some(Some(name)) = input.name {
            validate_factor_name(name)?;
            let m: String =
                tx.query_row("SELECT market FROM factors WHERE id=?1", [id], |r| r.get(0))?;
            check_name(tx, &m, Some(name), id)?;
        }
        let stamp = now();
        if input.status.is_some() || input.status_note.is_some() {
            tx.execute(
                "UPDATE study_factors SET status=?,status_note=?,updated_at=?
                 WHERE study_id=? AND factor_id=?",
                params![
                    status,
                    input.status_note.unwrap_or(existing.status_note.as_deref()),
                    stamp,
                    study_id,
                    id
                ],
            )?;
        }
        if input.name.is_some() || input.description.is_some() {
            tx.execute(
                "UPDATE factors SET name=?,description=?,updated_at=? WHERE id=?",
                params![
                    input.name.unwrap_or(existing.name.as_deref()),
                    input.description.unwrap_or(existing.description.as_deref()),
                    stamp,
                    id
                ],
            )?;
        }
        record(tx, study_id, id)
    }
}
