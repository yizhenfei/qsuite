use super::{BacktestStore, Result, now};
use crate::{
    BacktestStoreError as Error,
    types::{json_column, text_column},
    workbench::*,
};
use rusqlite::{Connection, OptionalExtension, Row, params};
use serde::Deserialize;
use std::collections::{BTreeSet, HashSet};

pub fn valid_strategy_slot(slot: &str) -> bool {
    slot.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && slot.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
}

fn validate(
    name: &str,
    source: &str,
    slots: &[StrategyFactorSlot],
    params: &[StrategyParamSpec],
) -> Result<()> {
    if name.is_empty() || name.chars().count() > 128 || name.chars().all(char::is_numeric) {
        return Err(Error::InvalidInput(
            "strategy name must contain 1..=128 characters and cannot be numeric".into(),
        ));
    }
    validate_snapshot(source, slots, params)
}

fn validate_snapshot(
    source: &str,
    slots: &[StrategyFactorSlot],
    params: &[StrategyParamSpec],
) -> Result<()> {
    if source.trim().is_empty() || source.len() > 256 * 1024 {
        return Err(Error::InvalidInput(
            "strategy source must contain 1..=262144 bytes of nonblank code".into(),
        ));
    }
    let mut seen = HashSet::new();
    for s in slots {
        if !valid_strategy_slot(&s.slot) || !seen.insert(s.slot.as_str()) {
            return Err(Error::InvalidInput(format!(
                "invalid or duplicate slot {:?}",
                s.slot
            )));
        }
    }
    let mut keys = HashSet::new();
    for p in params {
        if p.key.trim().is_empty() || !keys.insert(p.key.trim()) {
            return Err(Error::InvalidInput(format!(
                "empty or duplicate parameter {:?}",
                p.key
            )));
        }
    }
    Ok(())
}

fn strategy_id(db: &Connection, target: &str) -> Result<i64> {
    let target = target.trim();
    let id = target
        .bytes()
        .all(|b| b.is_ascii_digit())
        .then(|| target.parse::<i64>().ok())
        .flatten();
    db.query_row(
        "SELECT id FROM strategies WHERE id=?1 OR name=?2",
        params![id, target],
        |r| r.get(0),
    )
    .optional()?
    .ok_or_else(|| Error::NotFound(format!("strategy {target}")))
}

fn build_summary(r: &Row<'_>) -> rusqlite::Result<StrategyBuildSummary> {
    Ok(StrategyBuildSummary {
        id: r.get("id")?,
        strategy_id: r.get("strategy_id")?,
        build_seq: r.get("build_seq")?,
        source_sha256: r.get("source_sha256")?,
        meta_name: r.get("meta_name")?,
        meta_version: r.get("meta_version")?,
        meta_description: r.get("meta_description")?,
        factor_slots: json_column(r, "factor_slots_json")?,
        param_specs: json_column(r, "param_specs_json")?,
        compile_duration_ms: r.get("compile_duration_ms")?,
        created_at: r.get("created_at")?,
    })
}

fn build(db: &Connection, owner: i64, id: i64) -> Result<StrategyBuildRecord> {
    db.query_row(
        "SELECT * FROM strategy_builds WHERE strategy_id=? AND id=?",
        [owner, id],
        |r| {
            let s = build_summary(r)?;
            Ok(StrategyBuildRecord {
                id: s.id,
                strategy_id: s.strategy_id,
                build_seq: s.build_seq,
                source_sha256: s.source_sha256,
                meta_name: s.meta_name,
                meta_version: s.meta_version,
                meta_description: s.meta_description,
                factor_slots: s.factor_slots,
                param_specs: s.param_specs,
                compile_duration_ms: s.compile_duration_ms,
                created_at: s.created_at,
                source_code: r.get("source_code")?,
                compiler_output: r.get("compiler_output")?,
            })
        },
    )
    .optional()?
    .ok_or_else(|| Error::NotFound(format!("strategy build {id}")))
}

const SUMMARY:&str="SELECT s.id, s.market, s.name, s.description, s.factor_slots_json, s.param_specs_json, s.last_compile_status, s.last_compiled_at, s.created_at, s.updated_at, s.latest_build_id,
 (SELECT count(*)
             FROM backtest_runs
             WHERE strategy_id=s.id) AS run_count
             FROM strategies s";

fn summary(db: &Connection, r: &Row<'_>) -> rusqlite::Result<StrategySummary> {
    let latest_build = r
        .get::<_, Option<i64>>("latest_build_id")?
        .map(|id| {
            db.query_row(
                "SELECT * FROM strategy_builds WHERE id=?",
                [id],
                build_summary,
            )
        })
        .transpose()?;
    Ok(StrategySummary {
        id: r.get("id")?,
        market: r.get("market")?,
        name: r.get("name")?,
        description: r.get("description")?,
        factor_slots: json_column(r, "factor_slots_json")?,
        param_specs: json_column(r, "param_specs_json")?,
        last_compile_status: text_column(r, "last_compile_status", |v| {
            StrategyCompileStatus::deserialize(serde::de::value::StrDeserializer::<
                serde::de::value::Error,
            >::new(v))
        })?,
        last_compiled_at: r.get("last_compiled_at")?,
        latest_build,
        run_count: r.get("run_count")?,
        created_at: r.get("created_at")?,
        updated_at: r.get("updated_at")?,
    })
}

fn detail(db: &Connection, id: i64) -> Result<StrategyDetail> {
    let s = db.query_row(&format!("{SUMMARY} WHERE s.id=?"), [id], |r| summary(db, r))?;
    let (source_code, last_compile_output, last_diagnostics) =
        db.query_row("SELECT * FROM strategies WHERE id=?", [id], |r| {
            Ok((
                r.get("source_code")?,
                r.get("last_compile_output")?,
                json_column(r, "last_diagnostics_json")?,
            ))
        })?;
    let latest_build = s
        .latest_build
        .as_ref()
        .map(|b| build(db, id, b.id))
        .transpose()?;
    let builds = db
        .prepare("SELECT * FROM strategy_builds WHERE strategy_id=? ORDER BY build_seq DESC")?
        .query_map([id], build_summary)?
        .collect::<rusqlite::Result<_>>()?;
    let run_count = s.run_count;
    Ok(StrategyDetail {
        strategy: StrategyRecord {
            id,
            market: s.market,
            name: s.name,
            description: s.description,
            factor_slots: s.factor_slots,
            param_specs: s.param_specs,
            last_compile_status: s.last_compile_status,
            last_compiled_at: s.last_compiled_at,
            latest_build: s.latest_build,
            run_count,
            created_at: s.created_at,
            updated_at: s.updated_at,
            source_code,
            last_compile_output,
            last_diagnostics,
        },
        latest_build,
        builds,
        run_count,
    })
}

impl BacktestStore {
    pub fn active_strategy_source_hashes(&self) -> Result<BTreeSet<String>> {
        Self::active_strategy_source_hashes_in(&self.pool.read())
    }

    pub fn active_strategy_source_hashes_in(conn: &Connection) -> Result<BTreeSet<String>> {
        let mut stmt = conn.prepare("SELECT DISTINCT source_sha256 FROM strategy_builds")?;
        Ok(stmt
            .query_map([], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn create_strategy(&self, input: &CreateStrategyInput) -> Result<StrategyDetail> {
        let name = input.name.trim();
        let market = input.market.trim();
        if !matches!(market, "cn_a" | "crypto") {
            return Err(Error::InvalidInput(format!("invalid market {market:?}")));
        }
        validate(
            name,
            &input.source_code,
            &input.factor_slots,
            &input.param_specs,
        )?;
        self.pool.write_tx(|tx| {
            let sql = "INSERT INTO strategies (
                market, name, description, source_code, factor_slots_json, param_specs_json,
                created_at, updated_at
             )
             VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7)
             ON CONFLICT(name) DO NOTHING";
            if tx.execute(
                sql,
                params![
                    market,
                    name,
                    input.description,
                    input.source_code,
                    serde_json::to_string(&input.factor_slots)?,
                    serde_json::to_string(&input.param_specs)?,
                    now()
                ],
            )? == 0
            {
                return Err(Error::DuplicateName(name.into()));
            }
            detail(tx, tx.last_insert_rowid())
        })
    }

    pub fn get_strategy_detail(&self, target: &str) -> Result<StrategyDetail> {
        let conn = self.pool.read();
        let tx = conn.unchecked_transaction()?;
        detail(&tx, strategy_id(&tx, target)?)
    }

    pub fn get_strategy_build(&self, target: &str, build_id: i64) -> Result<StrategyBuildRecord> {
        let conn = self.pool.read();
        build(&conn, strategy_id(&conn, target)?, build_id)
    }

    pub fn list_strategies(&self, q: &ListStrategiesQuery) -> Result<StrategyPage> {
        let conn = self.pool.read();
        let tx = conn.unchecked_transaction()?;
        let market = q.market.as_deref().map(str::trim).filter(|s| !s.is_empty());
        let filter = "WHERE (?1 IS NULL OR market=?1) AND (instr(lower(name),lower(?2))>0 OR instr(lower(description),lower(?2))>0)";
        let search = q.query.as_deref().unwrap_or_default().trim();
        let counts_sql=format!("SELECT count(*), count(latest_build_id), count(*) FILTER(WHERE last_compile_status='failed'), count(*) FILTER(WHERE last_compile_status='never')
             FROM strategies {filter}");
        let counts = tx.query_row(&counts_sql, params![market, search], |r| {
            Ok(StrategyStatusCounts {
                total: r.get(0)?,
                ready: r.get(1)?,
                failed: r.get(2)?,
                never: r.get(3)?,
            })
        })?;
        let (condition, total) = match q.status {
            None => ("1", counts.total),
            Some(StrategyFilterStatus::Ready) => ("latest_build_id IS NOT NULL", counts.ready),
            Some(StrategyFilterStatus::Failed) => ("last_compile_status='failed'", counts.failed),
            Some(StrategyFilterStatus::Never) => ("last_compile_status='never'", counts.never),
        };
        let items = tx
            .prepare(&format!(
                "{SUMMARY} {filter}
             AND {condition}
             ORDER BY updated_at DESC, id DESC LIMIT ?3 OFFSET ?4"
            ))?
            .query_map(params![market, search, q.limit, q.offset], |r| {
                summary(&tx, r)
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(StrategyPage {
            items,
            total,
            counts,
        })
    }

    pub fn update_strategy(
        &self,
        target: &str,
        input: &UpdateStrategyInput,
    ) -> Result<StrategyDetail> {
        self.pool.write_tx(|tx| {
            let id = strategy_id(tx, target)?;
            let old = detail(tx, id)?.strategy;
            let name = input.name.as_deref().unwrap_or(&old.name).trim();
            let description = input.description.as_ref().unwrap_or(&old.description);
            let source = input.source_code.as_ref().unwrap_or(&old.source_code);
            let slots = input.factor_slots.as_ref().unwrap_or(&old.factor_slots);
            let specs = input.param_specs.as_ref().unwrap_or(&old.param_specs);
            validate(name, source, slots, specs)?;
            let sql = "UPDATE OR IGNORE strategies
                 SET name=?, description=?, source_code=?, factor_slots_json=?, param_specs_json=?, updated_at=?
                 WHERE id=?";
            if tx.execute(
                sql,
                params![
                    name,
                    description,
                    source,
                    serde_json::to_string(slots)?,
                    serde_json::to_string(specs)?,
                    now(),
                    id
                ],
            )? == 0
            {
                return Err(Error::DuplicateName(name.into()));
            }
            detail(tx, id)
        })
    }

    pub fn delete_strategy(&self, target: &str) -> Result<()> {
        self.pool.write_tx(|tx| {
            let id = strategy_id(tx, target)?;
            if tx.execute(
                "DELETE FROM strategies
             WHERE id=?1
             AND NOT EXISTS(SELECT 1 FROM backtest_runs
             WHERE strategy_id=?1)
             AND NOT EXISTS(SELECT 1 FROM backtest_tasks
             WHERE strategy_id=?1)",
                [id],
            )? == 0
            {
                return Err(Error::Conflict(format!(
                    "strategy {id} referenced by a run or task"
                )));
            }

            Ok(())
        })
    }

    pub fn save_draft_and_begin_compile(
        &self,
        target: &str,
        draft_update: Option<&UpdateStrategyInput>,
    ) -> Result<StrategyRecord> {
        self.pool.write_tx(|tx| {
            let id = strategy_id(tx, target)?;
            let stamp = now();
            if let Some(input) = draft_update {
                let old = detail(tx, id)?.strategy;
                let name = input.name.as_deref().unwrap_or(&old.name).trim();
                let description = input.description.as_ref().unwrap_or(&old.description);
                let source = input.source_code.as_ref().unwrap_or(&old.source_code);
                let slots = input.factor_slots.as_ref().unwrap_or(&old.factor_slots);
                let specs = input.param_specs.as_ref().unwrap_or(&old.param_specs);
                validate(name, source, slots, specs)?;
                if tx.execute(
                    "UPDATE OR IGNORE strategies
                     SET name=?, description=?, source_code=?, factor_slots_json=?,
                         param_specs_json=?, last_compile_status='building', updated_at=?
                     WHERE id=?",
                    params![
                        name,
                        description,
                        source,
                        serde_json::to_string(slots)?,
                        serde_json::to_string(specs)?,
                        stamp,
                        id
                    ],
                )? == 0
                {
                    return Err(Error::DuplicateName(name.into()));
                }
            } else if tx.execute(
                "UPDATE strategies SET last_compile_status='building', updated_at=? WHERE id=?",
                params![stamp, id],
            )? == 0
            {
                return Err(Error::NotFound(format!("strategy {id}")));
            }
            Ok(detail(tx, id)?.strategy)
        })
    }

    pub fn record_strategy_build_success_if_version(
        &self,
        id: i64,
        expected_updated_at: &str,
        b: &RecordBuildSuccessInput,
    ) -> Result<Option<StrategyBuildRecord>> {
        validate_snapshot(&b.source_code, &b.factor_slots, &b.param_specs)?;
        self.pool.write_tx(|tx| {
            let matched: bool = tx
                .prepare(
                    "SELECT 1 FROM strategies
                     WHERE id=?1 AND last_compile_status='building' AND updated_at=?2",
                )?
                .exists(params![id, expected_updated_at])?;
            if !matched {
                return Ok(None);
            }
            let time = now();
            tx.execute(
                "INSERT INTO strategy_builds (
                    strategy_id, build_seq, source_code, source_sha256, meta_name, meta_version, meta_description,
                    factor_slots_json, param_specs_json, compiler_output, compile_duration_ms, created_at
                 )
                 SELECT ?1, COALESCE((SELECT MAX(build_seq) FROM strategy_builds WHERE strategy_id=?1),0)+1,
                        ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11
                 FROM strategies WHERE id=?1",
                params![
                    id,
                    b.source_code,
                    b.source_sha256,
                    b.meta_name,
                    b.meta_version,
                    b.meta_description,
                    serde_json::to_string(&b.factor_slots)?,
                    serde_json::to_string(&b.param_specs)?,
                    b.compiler_output,
                    b.compile_duration_ms,
                    time
                ],
            )?;
            let build_id = tx.last_insert_rowid();
            tx.execute(
                "UPDATE strategies
                 SET latest_build_id=?1, last_compile_status='succeeded', last_compile_output=?2,
                     last_diagnostics_json=?3, param_specs_json=?4, last_compiled_at=?5, updated_at=?5
                 WHERE id=?6 AND last_compile_status='building' AND updated_at=?7",
                params![
                    build_id,
                    b.compiler_output,
                    serde_json::to_string(&b.diagnostics)?,
                    serde_json::to_string(&b.param_specs)?,
                    time,
                    id,
                    expected_updated_at
                ],
            )?;
            Ok(Some(build(tx, id, build_id)?))
        })
    }

    pub fn record_strategy_build_failure_if_version(
        &self,
        id: i64,
        expected_updated_at: &str,
        b: &RecordBuildFailureInput,
    ) -> Result<bool> {
        self.pool.write_tx(|tx| {
            let changed = tx.execute(
                "UPDATE strategies
                 SET last_compile_status='failed', last_compile_output=?1,
                     last_diagnostics_json=?2, last_compiled_at=?3, updated_at=?3
                 WHERE id=?4 AND last_compile_status='building' AND updated_at=?5",
                params![
                    b.compiler_output,
                    serde_json::to_string(&b.diagnostics)?,
                    now(),
                    id,
                    expected_updated_at
                ],
            )?;
            Ok(changed == 1)
        })
    }

    pub fn mark_strategy_building(&self, id: i64) -> Result<()> {
        self.pool.write_tx(|tx| {
            if tx.execute(
                "UPDATE strategies SET last_compile_status='building',updated_at=? WHERE id=?",
                params![now(), id],
            )? == 0
            {
                return Err(Error::NotFound(format!("strategy {id}")));
            }
            Ok(())
        })
    }

    pub fn record_strategy_build_success(
        &self,
        id: i64,
        b: &RecordBuildSuccessInput,
    ) -> Result<StrategyBuildRecord> {
        validate_snapshot(&b.source_code, &b.factor_slots, &b.param_specs)?;
        self.pool.write_tx(|tx| {
            let time = now();
            let sql = "INSERT INTO strategy_builds (
                    strategy_id, build_seq, source_code, source_sha256, meta_name, meta_version, meta_description,
                    factor_slots_json, param_specs_json, compiler_output, compile_duration_ms, created_at
                 )
                 SELECT ?1, COALESCE((SELECT MAX(build_seq)
                 FROM strategy_builds
                 WHERE strategy_id=?1),0)+1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11
                 FROM strategies
                 WHERE id=?1";
            let changed = tx.execute(
                sql,
                params![
                    id,
                    b.source_code,
                    b.source_sha256,
                    b.meta_name,
                    b.meta_version,
                    b.meta_description,
                    serde_json::to_string(&b.factor_slots)?,
                    serde_json::to_string(&b.param_specs)?,
                    b.compiler_output,
                    b.compile_duration_ms,
                    time
                ],
            )?;
            if changed == 0 {
                return Err(Error::NotFound(format!("strategy {id}")));
            }
            let build_id = tx.last_insert_rowid();
            let sql = "UPDATE strategies
                 SET latest_build_id=?1, last_compile_status='succeeded', last_compile_output=?2,
                     last_diagnostics_json=?3, param_specs_json=?4, last_compiled_at=?5, updated_at=?5
                 WHERE id=?6";
            tx.execute(
                sql,
                params![
                    build_id,
                    b.compiler_output,
                    serde_json::to_string(&b.diagnostics)?,
                    serde_json::to_string(&b.param_specs)?,
                    time,
                    id
                ],
            )?;
            build(tx, id, build_id)
        })
    }

    pub fn record_strategy_build_failure(
        &self,
        id: i64,
        b: &RecordBuildFailureInput,
    ) -> Result<()> {
        let sql = "UPDATE strategies
             SET last_compile_status='failed', last_compile_output=?1, last_diagnostics_json=?2, last_compiled_at=?3, updated_at=?3
             WHERE id=?4";
        self.pool.write_tx(|tx| {
            if tx.execute(
                sql,
                params![
                    b.compiler_output,
                    serde_json::to_string(&b.diagnostics)?,
                    now(),
                    id
                ],
            )? == 0
            {
                return Err(Error::NotFound(format!("strategy {id}")));
            }
            Ok(())
        })
    }
}
