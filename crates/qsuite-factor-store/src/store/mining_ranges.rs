use super::*;
use FactorStoreError::{Conflict, InvalidInput, NotFound};
use qsuite_core::{CryptoInstrumentId, SecurityId, TradeDate};
use qsuite_factor_types::eval::{ExecPriceMode, NeutralizeMode, UniverseSpec};
use rust_decimal::Decimal;
use std::collections::BTreeMap;

fn has_table(db: &Connection, name: &str) -> Result<bool> {
    Ok(db
        .prepare_cached("SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1")?
        .exists([name])?)
}

fn parse_date(market: &str, raw: &str, label: &str) -> Result<String> {
    let raw = raw.trim();
    if market == "crypto" && raw.len() != 10 {
        return chrono::DateTime::parse_from_rfc3339(raw)
            .map(|dt| dt.to_utc().format("%Y-%m-%d").to_string())
            .map_err(|_| InvalidInput(format!("invalid crypto {label} {raw:?}")));
    }
    raw.parse::<TradeDate>()
        .ok()
        .filter(|d| d.to_string() == raw && raw.len() == 10)
        .map(|d| d.to_string())
        .ok_or_else(|| InvalidInput(format!("invalid {label} {raw:?} (expected YYYY-MM-DD)")))
}

fn validate_range_name(db: &Connection, name: &str, skip_id: i64) -> Result<String> {
    let name = name.trim();
    if name.is_empty() || name.chars().count() > 80 || name.chars().any(char::is_control) {
        return Err(InvalidInput(
            "mining range name must contain 1–80 printable characters".into(),
        ));
    }
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM mining_ranges WHERE name=?1 AND id<>?2)",
        params![name, skip_id],
        |r| r.get::<_, bool>(0),
    )? {
        return Err(Conflict(format!("duplicate mining range name {name:?}")));
    }
    Ok(name.to_owned())
}

#[allow(clippy::too_many_arguments)]
fn validate_range_contract(
    market: &str,
    bar_interval: &str,
    fee_bps: f64,
    universe: &str,
    benchmark: &str,
    min_list_days: i32,
    neutralize: &str,
    exec_price: &str,
    start_date: &str,
    end_date: &str,
) -> Result<(String, String)> {
    if !fee_bps.is_finite() || !(0.0..=500.0).contains(&fee_bps) {
        return Err(InvalidInput(
            "fee_bps must be finite and within 0..=500".into(),
        ));
    }
    match market {
        "cn_a" => {
            if bar_interval != "1d" {
                return Err(InvalidInput(
                    "cn_a mining ranges must use bar_interval '1d'".into(),
                ));
            }
            let Ok(spec) = universe.trim().parse::<UniverseSpec>() else {
                return Err(InvalidInput("invalid universe".into()));
            };
            if benchmark.trim().parse::<SecurityId>().is_err() {
                return Err(InvalidInput("invalid benchmark".into()));
            }
            if min_list_days < 0 {
                return Err(InvalidInput("negative min_list_days".into()));
            }
            let Ok(mode) = neutralize.parse::<NeutralizeMode>() else {
                return Err(InvalidInput("invalid neutralize".into()));
            };
            if matches!(spec, UniverseSpec::AllEtf) && mode.requires_stock_universe() {
                return Err(InvalidInput("invalid neutralize for all-etf".into()));
            }
            if !matches!(exec_price, "open" | "vwap")
                || exec_price.parse::<ExecPriceMode>().is_err()
            {
                return Err(InvalidInput("invalid exec_price".into()));
            }
        }
        "crypto" => {
            if !matches!(bar_interval, "15m" | "1h" | "4h" | "1d") {
                return Err(InvalidInput(
                    "crypto mining ranges must use bar_interval in 15m/1h/4h/1d".into(),
                ));
            }
            if universe.trim().parse::<CryptoInstrumentId>().is_err() {
                return Err(InvalidInput(format!(
                    "invalid crypto universe instrument {universe:?}"
                )));
            }
            if benchmark.trim().parse::<CryptoInstrumentId>().is_err() {
                return Err(InvalidInput(format!(
                    "invalid crypto benchmark instrument {benchmark:?}"
                )));
            }
            if neutralize != "none" {
                return Err(InvalidInput(
                    "crypto mining ranges must use neutralize 'none'".into(),
                ));
            }
            if min_list_days != 0 {
                return Err(InvalidInput(
                    "crypto mining ranges must use min_list_days 0".into(),
                ));
            }
            if !matches!(exec_price, "open" | "vwap")
                || exec_price.parse::<ExecPriceMode>().is_err()
            {
                return Err(InvalidInput("invalid exec_price".into()));
            }
        }
        other => return Err(InvalidInput(format!("invalid market {other:?}"))),
    }
    let start = parse_date(market, start_date, "start_date")?;
    let end = parse_date(market, end_date, "end_date")?;
    if start > end {
        return Err(InvalidInput(format!(
            "mining range start_date ({start}) must be <= end_date ({end})"
        )));
    }
    Ok((start, end))
}

fn read_range(r: &rusqlite::Row<'_>) -> Result<MiningRangeRecord> {
    Ok(MiningRangeRecord {
        id: r.get("id")?,
        market: r.get("market")?,
        bar_interval: r.get("bar_interval")?,
        fee_bps: r.get("fee_bps")?,
        name: r.get("name")?,
        description: r.get("description")?,
        universe: r.get("universe")?,
        benchmark: r.get("benchmark")?,
        min_list_days: r.get("min_list_days")?,
        neutralize: r.get("neutralize")?,
        exec_price: r.get("exec_price")?,
        start_date: r.get("start_date")?,
        end_date: r.get("end_date")?,
        status: parse_stored(r.get("status")?)?,
        created_at: r.get("created_at")?,
        updated_at: r.get("updated_at")?,
    })
}

pub(crate) fn load_mining_range(db: &Connection, id: i64) -> Result<MiningRangeRecord> {
    let mut stmt = db.prepare_cached("SELECT * FROM mining_ranges WHERE id=?1")?;
    stmt.query([id])?
        .next()?
        .map(read_range)
        .transpose()?
        .ok_or_else(|| NotFound(format!("mining range #{id}")))
}

pub(crate) fn resolve_mining_range_id(db: &Connection, raw: &str) -> Result<i64> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Err(InvalidInput("mining range target is required".into()));
    }
    let numeric = raw
        .parse::<i64>()
        .ok()
        .filter(|id| *id > 0 && raw.bytes().all(|b| b.is_ascii_digit()));
    db.query_row(
        "SELECT id FROM mining_ranges WHERE id=?1 OR name=?2 ORDER BY (id=?1) DESC LIMIT 1",
        params![numeric, raw],
        |r| r.get(0),
    )
    .optional()?
    .ok_or_else(|| NotFound(format!("mining range {raw:?}")))
}

pub(crate) fn require_active_range(range: &MiningRangeRecord) -> Result<()> {
    if range.status != MiningRangeStatus::Active {
        return Err(Conflict(format!(
            "mining range {:?} is archived and read-only",
            range.name
        )));
    }
    Ok(())
}

pub(crate) fn is_range_locked_in(db: &Connection, id: i64) -> Result<bool> {
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM mining_runs WHERE mining_range_id=?1)
             OR EXISTS(SELECT 1 FROM gru_mining_runs WHERE mining_range_id=?1)
             OR EXISTS(SELECT 1 FROM gp_mining_runs WHERE mining_range_id=?1)
             OR EXISTS(SELECT 1 FROM mining_range_factors WHERE range_id=?1)",
        [id],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(true);
    }
    if has_table(db, "jobs")?
        && db.query_row(
            "SELECT EXISTS(SELECT 1 FROM jobs WHERE mining_range_id=?1)",
            [id],
            |r| r.get::<_, bool>(0),
        )?
    {
        return Ok(true);
    }
    if has_table(db, "factor_eval_tasks")?
        && db.query_row(
            "SELECT EXISTS(SELECT 1 FROM factor_eval_tasks WHERE mining_range_id=?1)",
            [id],
            |r| r.get::<_, bool>(0),
        )?
    {
        return Ok(true);
    }
    Ok(false)
}

fn range_counts(db: &Connection, id: i64) -> Result<(usize, usize, usize, usize, usize, usize)> {
    let (accepted, rejected): (usize, usize) = db.query_row(
        "SELECT COALESCE(SUM(status='accepted'), 0), COALESCE(SUM(status='rejected'), 0)
         FROM mining_range_factors WHERE range_id=?1",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let gru_runs: usize = db.query_row(
        "SELECT COUNT(*) FROM gru_mining_runs WHERE mining_range_id=?1",
        [id],
        |r| r.get(0),
    )?;
    let gp_runs: usize = if has_table(db, "gp_mining_runs")? {
        db.query_row(
            "SELECT COUNT(*) FROM gp_mining_runs WHERE mining_range_id=?1",
            [id],
            |r| r.get(0),
        )?
    } else {
        0
    };
    let mut active_tasks: usize = if has_table(db, "tasks")? {
        db.query_row(
            "SELECT COUNT(*) FROM gru_mining_runs g JOIN tasks t USING(task_id)
             WHERE g.mining_range_id=?1 AND t.status IN ('queued','running','pausing','paused')",
            [id],
            |r| r.get(0),
        )?
    } else {
        0
    };
    if has_table(db, "gp_mining_runs")? && has_table(db, "tasks")? {
        active_tasks += db.query_row(
            "SELECT COUNT(*) FROM gp_mining_runs g JOIN tasks t USING(task_id)
             WHERE g.mining_range_id=?1 AND t.status IN ('queued','running','pausing','paused')",
            [id],
            |r| r.get::<_, usize>(0),
        )?;
    }
    let jobs_count: usize = if has_table(db, "jobs")? && has_table(db, "tasks")? {
        let (total, active): (usize, usize) = db.query_row(
            "SELECT COUNT(*), COALESCE(SUM(t.status IN ('queued','running','pausing','paused')), 0)
             FROM jobs j JOIN tasks t USING(task_id) WHERE j.mining_range_id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        active_tasks += active;
        total
    } else {
        0
    };
    if has_table(db, "factor_eval_tasks")? && has_table(db, "tasks")? {
        active_tasks += db.query_row(
            "SELECT COUNT(*) FROM factor_eval_tasks fe JOIN tasks t USING(task_id)
             WHERE fe.mining_range_id=?1 AND t.status IN ('queued','running','pausing','paused')",
            [id],
            |r| r.get::<_, usize>(0),
        )?;
    }
    Ok((
        accepted,
        rejected,
        jobs_count,
        gru_runs,
        gp_runs,
        active_tasks,
    ))
}

pub(crate) fn tighten_discovery_watermark_in(
    tx: &Transaction<'_>,
    factor_id: i64,
    range_end_date: &str,
    stamp_manual: bool,
) -> Result<()> {
    let sql = if stamp_manual {
        "UPDATE factors
         SET discovery_end_date = CASE
             WHEN discovery_end_date IS NULL OR ?2 < discovery_end_date THEN ?2
             ELSE discovery_end_date
         END
         WHERE id = ?1"
    } else {
        "UPDATE factors
         SET discovery_end_date = CASE
             WHEN discovery_end_date IS NULL OR ?2 < discovery_end_date THEN ?2
             ELSE discovery_end_date
         END
         WHERE id = ?1 AND source != 'manual'"
    };
    tx.execute(sql, params![factor_id, range_end_date])?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn upsert_mining_range_factor_in(
    tx: &Transaction<'_>,
    range_id: i64,
    factor_id: i64,
    eval_id: i64,
    status: MiningRangeFactorStatus,
    status_note: Option<&str>,
    origin: MiningRangeFactorOrigin,
    stamp_manual_watermark: bool,
) -> Result<()> {
    let range = load_mining_range(tx, range_id)?;
    let stamp = now();
    tx.execute(
        "INSERT INTO mining_range_factors(
            range_id, factor_id, eval_id, status, status_note, origin, added_at, updated_at
        ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7)
        ON CONFLICT(range_id, factor_id) DO UPDATE SET
            eval_id = excluded.eval_id,
            status = excluded.status,
            status_note = COALESCE(excluded.status_note, mining_range_factors.status_note),
            updated_at = excluded.updated_at",
        params![
            range_id,
            factor_id,
            eval_id,
            status.to_string(),
            status_note,
            origin.to_string(),
            stamp,
        ],
    )?;
    if status == MiningRangeFactorStatus::Accepted {
        tighten_discovery_watermark_in(tx, factor_id, &range.end_date, stamp_manual_watermark)?;
    }
    Ok(())
}

pub(crate) fn cancel_active_range_tasks_in(
    tx: &Transaction<'_>,
    range_id: i64,
) -> Result<Vec<i64>> {
    use qsuite_storage::tasks::{TaskStatus, TaskStore};
    let stamp = now();
    let reason = "挖掘靶场已归档，自动取消在途任务";
    let mut cancelled_ids = Vec::new();
    let has_tasks = has_table(tx, "tasks")?;
    if has_table(tx, "jobs")? {
        let job_pk = if tx
            .prepare("SELECT 1 FROM pragma_table_info('jobs') WHERE name='task_id'")?
            .exists([])?
        {
            "task_id"
        } else {
            "id"
        };
        if has_tasks && job_pk == "task_id" {
            let mut stmt = tx.prepare(
                "SELECT t.task_id, t.status, t.state_version
                 FROM jobs j JOIN tasks t USING(task_id)
                 WHERE j.mining_range_id=?1 AND t.status IN ('queued','running','pausing','paused')",
            )?;
            let rows = stmt
                .query_map([range_id], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, TaskStatus>(1)?,
                        r.get::<_, i64>(2)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for (tid, status, version) in rows {
                let next = if matches!(status, TaskStatus::Queued | TaskStatus::Paused) {
                    TaskStatus::Cancelled
                } else {
                    TaskStatus::Cancelling
                };
                TaskStore::transition_task_state_in(tx, tid, version, next, &stamp)?;
                tx.execute(
                    "UPDATE tasks SET stop_reason='range_archived', error_message=?2, wait_reason=NULL, wait_started_at=NULL WHERE task_id=?1",
                    params![tid, reason],
                )?;
                cancelled_ids.push(tid);
            }
        } else {
            let mut stmt = tx.prepare(&format!(
                "SELECT {job_pk} FROM jobs WHERE mining_range_id=?1 AND status IN ('queued','running')"
            ))?;
            let job_ids = stmt
                .query_map([range_id], |r| r.get::<_, i64>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            tx.execute(
                "UPDATE jobs SET stop_reason='range_archived', error_message=?2, updated_at=?3,
                    finished_at=CASE WHEN status='queued' THEN ?3 ELSE finished_at END,
                    status=CASE WHEN status='queued' THEN 'cancelled' ELSE status END
                 WHERE mining_range_id=?1 AND status IN ('queued','running')",
                params![range_id, reason, stamp],
            )?;
            cancelled_ids.extend(job_ids);
        }
    }
    let gru_pk = if tx
        .prepare("SELECT 1 FROM pragma_table_info('gru_mining_runs') WHERE name='task_id'")?
        .exists([])?
    {
        "task_id"
    } else {
        "id"
    };
    if gru_pk == "task_id" && has_tasks {
        let mut stmt = tx.prepare(
            "SELECT t.task_id, t.status, t.state_version
             FROM gru_mining_runs g JOIN tasks t USING(task_id)
             WHERE g.mining_range_id=?1 AND t.status IN ('queued','running','pausing','paused')",
        )?;
        let rows = stmt
            .query_map([range_id], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, TaskStatus>(1)?,
                    r.get::<_, i64>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for (tid, status, version) in rows {
            let next = if matches!(status, TaskStatus::Queued | TaskStatus::Paused) {
                TaskStatus::Cancelled
            } else {
                TaskStatus::Cancelling
            };
            TaskStore::transition_task_state_in(tx, tid, version, next, &stamp)?;
            tx.execute(
                "UPDATE tasks SET error_message=?2 WHERE task_id=?1",
                params![tid, reason],
            )?;
            cancelled_ids.push(tid);
        }
    }
    if has_table(tx, "factor_eval_tasks")? && has_tasks {
        let mut stmt = tx.prepare(
            "SELECT t.task_id, t.status, t.state_version
             FROM factor_eval_tasks fe JOIN tasks t USING(task_id)
             WHERE fe.mining_range_id=?1 AND t.status IN ('queued','running','pausing','paused')",
        )?;
        let rows = stmt
            .query_map([range_id], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, TaskStatus>(1)?,
                    r.get::<_, i64>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for (tid, status, version) in rows {
            let next = if matches!(status, TaskStatus::Queued | TaskStatus::Paused) {
                TaskStatus::Cancelled
            } else {
                TaskStatus::Cancelling
            };
            TaskStore::transition_task_state_in(tx, tid, version, next, &stamp)?;
            tx.execute(
                "UPDATE tasks SET error_message=?2 WHERE task_id=?1",
                params![tid, reason],
            )?;
            cancelled_ids.push(tid);
        }
    }
    if has_table(tx, "gp_mining_runs")? && has_tasks {
        let mut stmt = tx.prepare(
            "SELECT t.task_id, t.status, t.state_version
             FROM gp_mining_runs g JOIN tasks t USING(task_id)
             WHERE g.mining_range_id=?1 AND t.status IN ('queued','running','pausing','paused')",
        )?;
        let rows = stmt
            .query_map([range_id], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, TaskStatus>(1)?,
                    r.get::<_, i64>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for (tid, status, version) in rows {
            let next = if matches!(status, TaskStatus::Queued | TaskStatus::Paused) {
                TaskStatus::Cancelled
            } else {
                TaskStatus::Cancelling
            };
            TaskStore::transition_task_state_in(tx, tid, version, next, &stamp)?;
            tx.execute(
                "UPDATE tasks SET stop_reason='range_archived', error_message=?2, wait_reason=NULL, wait_started_at=NULL WHERE task_id=?1",
                params![tid, reason],
            )?;
            cancelled_ids.push(tid);
        }
    }
    cancelled_ids.sort_unstable();
    cancelled_ids.dedup();
    Ok(cancelled_ids)
}

impl FactorStore {
    pub fn resolve_mining_range_in(tx: &Connection, target: &str) -> Result<MiningRangeRecord> {
        let id = resolve_mining_range_id(tx, target)?;
        load_mining_range(tx, id)
    }

    pub fn create_mining_range(
        &self,
        input: CreateMiningRangeInput<'_>,
    ) -> Result<MiningRangeRecord> {
        self.write_tx(|tx| Self::create_mining_range_in(tx, input))
    }

    pub fn create_mining_range_in(
        tx: &Transaction<'_>,
        input: CreateMiningRangeInput<'_>,
    ) -> Result<MiningRangeRecord> {
        let name = validate_range_name(tx, input.name, 0)?;
        let (start, end) = validate_range_contract(
            input.market,
            input.bar_interval,
            input.fee_bps,
            input.universe,
            input.benchmark,
            input.min_list_days,
            input.neutralize,
            input.exec_price,
            input.start_date,
            input.end_date,
        )?;
        let stamp = now();
        let id = tx.query_row(
            "INSERT INTO mining_ranges(
                market, bar_interval, fee_bps, name, description,
                universe, benchmark, min_list_days, neutralize, exec_price,
                start_date, end_date, status, created_at, updated_at
            ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,'active',?13,?13)
            RETURNING id",
            params![
                input.market,
                input.bar_interval,
                input.fee_bps,
                name,
                input.description.trim(),
                input.universe.trim(),
                input.benchmark.trim(),
                input.min_list_days,
                input.neutralize,
                input.exec_price,
                start,
                end,
                stamp,
            ],
            |r| r.get::<_, i64>(0),
        )?;
        load_mining_range(tx, id)
    }

    pub fn get_mining_range(&self, target: &str) -> Result<MiningRangeDetail> {
        let mut conn = self
            .open_ro_if_exists()?
            .ok_or_else(|| NotFound(format!("mining range {target:?}")))?;
        let tx = conn.transaction()?;
        let id = resolve_mining_range_id(&tx, target)?;
        let range = load_mining_range(&tx, id)?;
        let is_locked = is_range_locked_in(&tx, id)?;
        let (
            accepted_factor_count,
            rejected_factor_count,
            job_count,
            gru_run_count,
            gp_run_count,
            active_task_count,
        ) = range_counts(&tx, id)?;
        Ok(MiningRangeDetail {
            range,
            is_locked,
            active_task_count,
            accepted_factor_count,
            rejected_factor_count,
            job_count,
            gru_run_count,
            gp_run_count,
        })
    }

    pub fn list_mining_ranges(&self, query: &ListMiningRangesQuery) -> Result<MiningRangePage> {
        let Some(mut conn) = self.open_ro_if_exists()? else {
            return Ok(MiningRangePage::default());
        };
        let tx = conn.transaction()?;
        let counts_row: (usize, usize, usize) = tx.query_row(
            "SELECT COUNT(*),
                    COALESCE(SUM(status='active'), 0),
                    COALESCE(SUM(status='archived'), 0)
             FROM mining_ranges
             WHERE (?1 IS NULL OR market=?1)",
            params![query.market.as_deref()],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        let universes = tx
            .prepare(
                "SELECT DISTINCT universe FROM mining_ranges
                 WHERE (?1 IS NULL OR market=?1) ORDER BY universe ASC",
            )?
            .query_map(params![query.market.as_deref()], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let pattern = query
            .query
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| {
                format!(
                    "%{}%",
                    s.replace('\\', "\\\\")
                        .replace('%', "\\%")
                        .replace('_', "\\_")
                )
            });
        let status_str = query.status.map(|s| s.to_string());
        let total: usize = tx.query_row(
            "SELECT COUNT(*) FROM mining_ranges
             WHERE (?1 IS NULL OR market=?1)
               AND (?2 IS NULL OR status=?2)
               AND (?3 IS NULL OR universe=?3)
               AND (?4 IS NULL OR name LIKE ?4 ESCAPE '\\' OR description LIKE ?4 ESCAPE '\\' OR universe LIKE ?4 ESCAPE '\\')",
            params![
                query.market.as_deref(),
                status_str.as_deref(),
                query.universe.as_deref(),
                pattern.as_deref(),
            ],
            |r| r.get(0),
        )?;
        let limit = i64::try_from(query.limit.clamp(1, 200)).unwrap_or(50);
        let offset = i64::try_from(query.offset).unwrap_or(0);
        let mut stmt = tx.prepare(
            "SELECT * FROM mining_ranges
             WHERE (?1 IS NULL OR market=?1)
               AND (?2 IS NULL OR status=?2)
               AND (?3 IS NULL OR universe=?3)
               AND (?4 IS NULL OR name LIKE ?4 ESCAPE '\\' OR description LIKE ?4 ESCAPE '\\' OR universe LIKE ?4 ESCAPE '\\')
             ORDER BY (status='active') DESC, id DESC
             LIMIT ?5 OFFSET ?6",
        )?;
        let rows = stmt
            .query_map(
                params![
                    query.market.as_deref(),
                    status_str.as_deref(),
                    query.universe.as_deref(),
                    pattern.as_deref(),
                    limit,
                    offset,
                ],
                |r| {
                    read_range(r).map_err(|e| {
                        rusqlite::Error::FromSqlConversionFailure(
                            0,
                            rusqlite::types::Type::Text,
                            Box::new(e),
                        )
                    })
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut items = Vec::with_capacity(rows.len());
        for range in rows {
            let (
                accepted_factor_count,
                rejected_factor_count,
                job_count,
                gru_run_count,
                gp_run_count,
                active_task_count,
            ) = range_counts(&tx, range.id)?;
            items.push(MiningRangeListItem {
                range,
                accepted_factor_count,
                rejected_factor_count,
                job_count,
                gru_run_count,
                gp_run_count,
                active_task_count,
            });
        }
        Ok(MiningRangePage {
            items,
            total,
            universes,
            status_counts: MiningRangeStatusCounts {
                total: counts_row.0,
                active: counts_row.1,
                archived: counts_row.2,
            },
        })
    }

    pub fn update_mining_range(
        &self,
        target: &str,
        input: UpdateMiningRangeInput<'_>,
    ) -> Result<MiningRangeDetail> {
        let (id, _) = self.write_tx(|tx| Self::update_mining_range_in(tx, target, input))?;
        self.get_mining_range(&id.to_string())
    }

    pub fn update_mining_range_in(
        tx: &Transaction<'_>,
        target: &str,
        input: UpdateMiningRangeInput<'_>,
    ) -> Result<(i64, Vec<i64>)> {
        let id = resolve_mining_range_id(tx, target)?;
        let existing = load_mining_range(tx, id)?;
        let locked = is_range_locked_in(tx, id)?;
        let contract_changed = input
            .bar_interval
            .is_some_and(|v| v != existing.bar_interval)
            || input
                .fee_bps
                .is_some_and(|v| v.to_bits() != existing.fee_bps.to_bits())
            || input
                .universe
                .is_some_and(|v| v.trim() != existing.universe)
            || input
                .benchmark
                .is_some_and(|v| v.trim() != existing.benchmark)
            || input
                .min_list_days
                .is_some_and(|v| v != existing.min_list_days)
            || input.neutralize.is_some_and(|v| v != existing.neutralize)
            || input.exec_price.is_some_and(|v| v != existing.exec_price)
            || input
                .start_date
                .is_some_and(|v| v.trim() != existing.start_date)
            || input
                .end_date
                .is_some_and(|v| v.trim() != existing.end_date);
        if locked && contract_changed {
            return Err(Conflict(format!(
                "mining range {:?} is locked after first task or factor and its contract/window cannot be modified",
                existing.name
            )));
        }
        let name = match input.name {
            Some(n) => validate_range_name(tx, n, id)?,
            None => existing.name.clone(),
        };
        let description = input
            .description
            .map(|d| d.trim().to_owned())
            .unwrap_or_else(|| existing.description.clone());
        let bar_interval = input.bar_interval.unwrap_or(&existing.bar_interval);
        let fee_bps = input.fee_bps.unwrap_or(existing.fee_bps);
        let universe = input.universe.unwrap_or(&existing.universe);
        let benchmark = input.benchmark.unwrap_or(&existing.benchmark);
        let min_list_days = input.min_list_days.unwrap_or(existing.min_list_days);
        let neutralize = input.neutralize.unwrap_or(&existing.neutralize);
        let exec_price = input.exec_price.unwrap_or(&existing.exec_price);
        let (start_date, end_date) = validate_range_contract(
            &existing.market,
            bar_interval,
            fee_bps,
            universe,
            benchmark,
            min_list_days,
            neutralize,
            exec_price,
            input.start_date.unwrap_or(&existing.start_date),
            input.end_date.unwrap_or(&existing.end_date),
        )?;
        let status = input.status.unwrap_or(existing.status);
        tx.execute(
            "UPDATE mining_ranges SET
                bar_interval=?2, fee_bps=?3, name=?4, description=?5,
                universe=?6, benchmark=?7, min_list_days=?8, neutralize=?9, exec_price=?10,
                start_date=?11, end_date=?12, status=?13, updated_at=?14
             WHERE id=?1",
            params![
                id,
                bar_interval,
                fee_bps,
                name,
                description,
                universe.trim(),
                benchmark.trim(),
                min_list_days,
                neutralize,
                exec_price,
                start_date,
                end_date,
                status.to_string(),
                now(),
            ],
        )?;
        let cancelled = if status == MiningRangeStatus::Archived
            && existing.status != MiningRangeStatus::Archived
        {
            cancel_active_range_tasks_in(tx, id)?
        } else {
            Vec::new()
        };
        Ok((id, cancelled))
    }

    pub fn list_mining_range_factors(
        &self,
        target: &str,
        query: &ListMiningRangeFactorsQuery,
    ) -> Result<MiningRangeFactorPage> {
        let Some(mut conn) = self.open_ro_if_exists()? else {
            return Ok(MiningRangeFactorPage::default());
        };
        let tx = conn.transaction()?;
        let range_id = resolve_mining_range_id(&tx, target)?;
        let (accepted_count, rejected_count): (usize, usize) = tx.query_row(
            "SELECT COALESCE(SUM(status='accepted'), 0), COALESCE(SUM(status='rejected'), 0)
             FROM mining_range_factors WHERE range_id=?1",
            [range_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let pattern = query
            .query
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| {
                format!(
                    "%{}%",
                    s.replace('\\', "\\\\")
                        .replace('%', "\\%")
                        .replace('_', "\\_")
                )
            });
        let kind_str = query.kind.map(|k| k.to_string());
        let status_str = query.status.map(|s| s.to_string());
        let origin_str = query.origin.map(|o| o.to_string());
        let where_sql = "WHERE rf.range_id=?1
            AND (?2 IS NULL OR f.kind=?2)
            AND (?3 IS NULL OR rf.status=?3)
            AND (?4 IS NULL OR rf.origin=?4)
            AND (?5 IS NULL OR CAST(f.id AS TEXT) LIKE ?5 ESCAPE '\\'
                 OR coalesce(f.name,'') LIKE ?5 ESCAPE '\\'
                 OR coalesce(f.description,'') LIKE ?5 ESCAPE '\\'
                 OR f.expr_toml LIKE ?5 ESCAPE '\\')";
        let total: usize = tx.query_row(
            &format!(
                "SELECT COUNT(*) FROM mining_range_factors rf
                 JOIN factors f ON f.id=rf.factor_id {where_sql}"
            ),
            params![
                range_id,
                kind_str.as_deref(),
                status_str.as_deref(),
                origin_str.as_deref(),
                pattern.as_deref(),
            ],
            |r| r.get(0),
        )?;
        let sort_expr = match query.sort {
            FactorSortField::Ir => "e.ir",
            FactorSortField::Fitness => "e.fitness",
            FactorSortField::RankIcIr => "e.rank_ic_ir",
            FactorSortField::AnnExcessReturn => "e.ann_excess_return",
            FactorSortField::MaxDrawdown => "e.max_drawdown",
            FactorSortField::TwoSidedTurnover => "e.two_sided_turnover",
            FactorSortField::NetTop5Excess5d => {
                "(json_extract(e.detail_json, '$.research.top5_ann_excess_5d') - json_extract(e.detail_json, '$.research.top5_one_sided_turnover_5d') * (242.0 / 5.0) * (35.0 / 10000.0))"
            }
            FactorSortField::NetTop5Excess10d => {
                "(json_extract(e.detail_json, '$.research.top5_ann_excess_10d') - json_extract(e.detail_json, '$.research.top5_one_sided_turnover_10d') * (242.0 / 10.0) * (35.0 / 10000.0))"
            }
            FactorSortField::CreatedAt => "rf.added_at",
            FactorSortField::UpdatedAt => "rf.updated_at",
            _ => "f.id",
        };
        let dir = match query.order {
            Some(FactorSortOrder::Asc) => "ASC",
            Some(FactorSortOrder::Desc) => "DESC",
            None => "DESC",
        };
        let limit = i64::try_from(query.limit.clamp(1, 200)).unwrap_or(50);
        let offset = i64::try_from(query.offset).unwrap_or(0);
        let mut stmt = tx.prepare(&format!(
            "SELECT e.*,
                    rf.range_id, rf.factor_id, rf.status AS rf_status, rf.status_note AS rf_status_note,
                    rf.origin AS rf_origin, rf.added_at AS rf_added_at, rf.updated_at AS rf_updated_at,
                    f.kind AS f_kind, f.name AS f_name, f.description AS f_description,
                    f.expr_toml AS f_expr_toml, f.source AS f_source, f.source_model AS f_source_model,
                    f.discovery_end_date AS f_discovery_end_date
             FROM mining_range_factors rf
             JOIN factors f ON f.id = rf.factor_id
             JOIN factor_evals e ON e.id = rf.eval_id
             {where_sql}
             ORDER BY {sort_expr} IS NULL, {sort_expr} {dir}, f.id DESC
             LIMIT ?6 OFFSET ?7"
        ))?;
        let mut rows = stmt.query(params![
            range_id,
            kind_str.as_deref(),
            status_str.as_deref(),
            origin_str.as_deref(),
            pattern.as_deref(),
            limit,
            offset,
        ])?;
        let mut items = Vec::new();
        while let Some(r) = rows.next()? {
            items.push(MiningRangeFactorItem {
                range_id: r.get("range_id")?,
                factor_id: r.get("factor_id")?,
                kind: parse_stored(r.get("f_kind")?)?,
                name: r.get("f_name")?,
                description: r.get("f_description")?,
                expr_toml: r.get("f_expr_toml")?,
                source: parse_stored(r.get("f_source")?)?,
                source_model: r.get("f_source_model")?,
                discovery_end_date: r.get("f_discovery_end_date")?,
                status: parse_stored(r.get("rf_status")?)?,
                status_note: r.get("rf_status_note")?,
                origin: parse_stored(r.get("rf_origin")?)?,
                eval: FactorEvalSummary::from_row(r)?,
                added_at: r.get("rf_added_at")?,
                updated_at: r.get("rf_updated_at")?,
            });
        }
        Ok(MiningRangeFactorPage {
            items,
            total,
            accepted_count,
            rejected_count,
        })
    }

    pub fn get_factor_in_range(&self, range_id: i64, target: &str) -> Result<FactorRecord> {
        let mut conn = self
            .open_ro_if_exists()?
            .ok_or_else(|| NotFound(target.into()))?;
        let tx = conn.transaction()?;
        Self::get_factor_in_range_in(&tx, range_id, target)
    }

    pub fn get_factor_in_range_in(
        tx: &Transaction<'_>,
        range_id: i64,
        target: &str,
    ) -> Result<FactorRecord> {
        let range = load_mining_range(tx, range_id)?;
        let id = resolve_in_market(tx, &range.market, target)?;
        range_record(tx, range_id, id)
    }

    pub fn update_mining_range_factor_status_in(
        tx: &Transaction<'_>,
        range_id: i64,
        factor_id: i64,
        status: MiningRangeFactorStatus,
        status_note: Option<&str>,
        name: Option<&str>,
    ) -> Result<FactorRecord> {
        let range = load_mining_range(tx, range_id)?;
        if let Some(name) = name {
            validate_factor_name(name)?;
            check_name(tx, &range.market, Some(name), factor_id)?;
        }
        let stamp = now();
        let updated = tx.execute(
            "UPDATE mining_range_factors
             SET status=?3, status_note=COALESCE(?4, status_note), updated_at=?5
             WHERE range_id=?1 AND factor_id=?2",
            params![range_id, factor_id, status.to_string(), status_note, stamp],
        )?;
        if updated == 0 {
            return Err(NotFound(format!(
                "factor #{factor_id} is not registered in mining range #{range_id}"
            )));
        }
        if let Some(name) = name {
            tx.execute(
                "UPDATE factors SET name=?2, updated_at=?3 WHERE id=?1",
                params![factor_id, name, stamp],
            )?;
        }
        if status == MiningRangeFactorStatus::Accepted {
            tighten_discovery_watermark_in(tx, factor_id, &range.end_date, false)?;
        }
        range_record(tx, range_id, factor_id)
    }

    pub fn update_mining_range_factor_status(
        &self,
        range_target: &str,
        factor_target: &str,
        status: MiningRangeFactorStatus,
        status_note: Option<&str>,
    ) -> Result<()> {
        self.write_tx(|tx| {
            let range_id = resolve_mining_range_id(tx, range_target)?;
            let range = load_mining_range(tx, range_id)?;
            let factor_id = resolve_in_market(tx, &range.market, factor_target)?;
            let updated = tx.execute(
                "UPDATE mining_range_factors
                 SET status=?3, status_note=COALESCE(?4, status_note), updated_at=?5
                 WHERE range_id=?1 AND factor_id=?2",
                params![range_id, factor_id, status.to_string(), status_note, now()],
            )?;
            if updated == 0 {
                return Err(NotFound(format!(
                    "factor #{factor_id} is not registered in mining range #{range_id}"
                )));
            }
            if status == MiningRangeFactorStatus::Accepted {
                tighten_discovery_watermark_in(tx, factor_id, &range.end_date, false)?;
            }
            Ok(())
        })
    }

    #[allow(clippy::float_arithmetic, clippy::float_cmp)]
    pub fn list_mining_range_model_stats(
        &self,
        target: &str,
    ) -> Result<Vec<MiningRangeModelStatsItem>> {
        let Some(mut conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let tx = conn.transaction()?;
        let range_id = resolve_mining_range_id(&tx, target)?;
        struct Acc {
            model_id: Option<i64>,
            pricing_model: String,
            display_name: Option<String>,
            provider_name: Option<String>,
            currency: String,
            job_count: usize,
            total_rounds: u64,
            total_generated: u64,
            total_accepted: u64,
            total_cost: Decimal,
            total_fitness: f64,
            has_all_fitness: bool,
        }
        let mut groups = BTreeMap::<(Option<i64>, String, String), Acc>::new();
        if has_table(&tx, "jobs")? {
            let has_models = has_table(&tx, "llm_models")? && has_table(&tx, "llm_providers")?;
            let sql = if has_models {
                "SELECT j.model_id, j.pricing_model, m.display_name, p.name, j.currency,
                        j.total_rounds, j.total_generated, j.total_accepted, j.total_cost, j.total_fitness
                 FROM jobs j
                 LEFT JOIN llm_models m ON m.id = j.model_id
                 LEFT JOIN llm_providers p ON p.id = m.provider_id
                 WHERE j.mining_range_id = ?1
                 ORDER BY j.task_id ASC"
            } else {
                "SELECT j.model_id, j.pricing_model, NULL, NULL, j.currency,
                        j.total_rounds, j.total_generated, j.total_accepted, j.total_cost, j.total_fitness
                 FROM jobs j
                 WHERE j.mining_range_id = ?1
                 ORDER BY j.task_id ASC"
            };
            let mut stmt = tx.prepare(sql)?;
            let mut rows = stmt.query([range_id])?;
            while let Some(r) = rows.next()? {
                let model_id: Option<i64> = r.get(0)?;
                let pricing_model: String = r.get(1)?;
                let display_name: Option<String> = r.get(2)?;
                let provider_name: Option<String> = r.get(3)?;
                let currency: String = r.get(4)?;
                let rounds: u64 = r.get::<_, i64>(5)?.max(0) as u64;
                let generated: u64 = r.get::<_, i64>(6)?.max(0) as u64;
                let accepted: u64 = r.get::<_, i64>(7)?.max(0) as u64;
                let cost_raw: String = r.get(8)?;
                let cost = Decimal::from_str_exact(cost_raw.trim()).unwrap_or(Decimal::ZERO);
                let fitness: Option<f64> = r.get(9)?;
                let entry = groups
                    .entry((model_id, pricing_model.clone(), currency.clone()))
                    .or_insert_with(|| Acc {
                        model_id,
                        pricing_model,
                        display_name,
                        provider_name,
                        currency,
                        job_count: 0,
                        total_rounds: 0,
                        total_generated: 0,
                        total_accepted: 0,
                        total_cost: Decimal::ZERO,
                        total_fitness: 0.0,
                        has_all_fitness: true,
                    });
                entry.job_count += 1;
                entry.total_rounds += rounds;
                entry.total_generated += generated;
                entry.total_accepted += accepted;
                entry.total_cost += cost;
                match fitness {
                    Some(v) if v.is_finite() => entry.total_fitness += v,
                    _ if accepted > 0 => entry.has_all_fitness = false,
                    _ => {}
                }
            }
        }
        let mut out: Vec<MiningRangeModelStatsItem> = groups
            .into_values()
            .map(|a| {
                let pass_rate = (a.total_generated > 0)
                    .then(|| a.total_accepted as f64 / a.total_generated as f64);
                let cost_per_factor = (a.total_accepted > 0).then(|| {
                    (a.total_cost / Decimal::from(a.total_accepted))
                        .round_dp(6)
                        .to_string()
                });
                let total_fitness =
                    (a.has_all_fitness && a.total_accepted > 0).then_some(a.total_fitness);
                let fitness_cost = total_fitness
                    .filter(|&f| f > 0.0)
                    .and_then(|f| Decimal::try_from(f).ok())
                    .filter(|d| !d.is_zero())
                    .map(|d| (a.total_cost / d).round_dp(6).to_string());
                MiningRangeModelStatsItem {
                    model_id: a.model_id,
                    pricing_model: a.pricing_model,
                    model_display_name: a.display_name,
                    provider_name: a.provider_name,
                    currency: a.currency,
                    job_count: a.job_count,
                    total_rounds: a.total_rounds,
                    total_generated: a.total_generated,
                    total_accepted: a.total_accepted,
                    pass_rate,
                    total_cost: a.total_cost.round_dp(6).to_string(),
                    cost_per_factor,
                    total_fitness,
                    fitness_cost,
                }
            })
            .collect();
        out.sort_by(|a, b| {
            b.total_accepted
                .cmp(&a.total_accepted)
                .then_with(|| a.pricing_model.cmp(&b.pricing_model))
        });
        // Append GP mining engine summary row when gp_mining_runs exist for this range.
        if has_table(&tx, "gp_mining_runs")? {
            let (gp_runs, gp_evaluated, gp_accepted): (usize, i64, i64) = tx.query_row(
                "SELECT COUNT(*), COALESCE(SUM(total_evaluated), 0), COALESCE(SUM(total_accepted), 0)
                 FROM gp_mining_runs WHERE mining_range_id = ?1",
                [range_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?;
            if gp_runs > 0 {
                let core_secs: f64 = if has_table(&tx, "task_stats")? {
                    tx.query_row(
                        "SELECT COALESCE(SUM(ts.total_core_secs), 0.0)
                         FROM gp_mining_runs r
                         LEFT JOIN task_stats ts ON ts.task_id = r.task_id
                         WHERE r.mining_range_id = ?1",
                        [range_id],
                        |r| r.get(0),
                    )?
                } else {
                    0.0
                };
                let core_hours = core_secs / 3600.0;
                let total_generated = gp_evaluated.max(0) as u64;
                let total_accepted = gp_accepted.max(0) as u64;
                let pass_rate =
                    (total_generated > 0).then(|| total_accepted as f64 / total_generated as f64);
                let cost_per_factor = (total_accepted > 0)
                    .then(|| format!("{:.4}", core_hours / total_accepted as f64));
                out.push(MiningRangeModelStatsItem {
                    model_id: None,
                    pricing_model: "gp".into(),
                    model_display_name: Some("STGP 遗传编程 (CPU)".into()),
                    provider_name: Some("gp".into()),
                    currency: "CORE_H".into(),
                    job_count: gp_runs,
                    total_rounds: 0,
                    total_generated,
                    total_accepted,
                    pass_rate,
                    total_cost: format!("{core_hours:.4}"),
                    cost_per_factor,
                    total_fitness: None,
                    fitness_cost: None,
                });
            }
        }
        Ok(out)
    }
}
