use super::*;
use FactorServiceError::{Conflict, InvalidInput, NotFound};
use qsuite_core::{CryptoInstrumentId, SecurityId, TradeDate};
use qsuite_factor_types::eval::{ExecPriceMode, NeutralizeMode, UniverseSpec};
use qsuite_factor_types::gate::{ArenaAdmissionGate, StyleGateConfig};
use std::collections::BTreeMap;

pub(crate) fn has_table(db: &Connection, name: &str) -> Result<bool> {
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

fn validate_arena_name(db: &Connection, name: &str, skip_id: i64) -> Result<String> {
    let name = name.trim();
    if name.is_empty() || name.chars().count() > 80 || name.chars().any(char::is_control) {
        return Err(InvalidInput(
            "mining range name must contain 1–80 printable characters".into(),
        ));
    }
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM mining_arenas WHERE name=?1 AND id<>?2)",
        params![name, skip_id],
        |r| r.get::<_, bool>(0),
    )? {
        return Err(Conflict(format!("duplicate mining range name {name:?}")));
    }
    Ok(name.to_owned())
}

fn validate_arena_style(style: &StyleGateConfig, market: &str, universe: &str) -> Result<()> {
    let domain = market
        .parse()
        .map_err(|_| InvalidInput(format!("invalid market {market:?}")))?;
    style
        .validate_for_market(domain, universe)
        .map_err(InvalidInput)
}

fn validate_crypto_no_cross_sectional_gates(
    ic_horizon: Option<u32>,
    max_two_sided_turnover: Option<f64>,
    min_margin_bps: Option<f64>,
    min_rank_autocorr_1d: Option<f64>,
    min_rank_ic: Option<f64>,
    min_rank_ic_ann_ir: Option<f64>,
) -> Result<()> {
    let mut unsupported = Vec::new();
    if ic_horizon.is_some_and(|h| h != 1) {
        unsupported.push("ic_horizon");
    }
    if max_two_sided_turnover.is_some() {
        unsupported.push("max_two_sided_turnover");
    }
    if min_margin_bps.is_some() {
        unsupported.push("min_margin_bps");
    }
    if min_rank_autocorr_1d.is_some() {
        unsupported.push("min_rank_autocorr_1d");
    }
    if min_rank_ic.is_some() {
        unsupported.push("min_rank_ic");
    }
    if min_rank_ic_ann_ir.is_some() {
        unsupported.push("min_rank_ic_ann_ir");
    }
    if !unsupported.is_empty() {
        return Err(InvalidInput(format!(
            "crypto mining arenas do not support cross-sectional admission gate fields: {}",
            unsupported.join(", ")
        )));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn validate_arena_contract(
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
    ic_horizon: u32,
    max_two_sided_turnover: Option<f64>,
    min_margin_bps: Option<f64>,
    min_rank_autocorr_1d: Option<f64>,
    min_rank_ic: Option<f64>,
    min_rank_ic_ann_ir: Option<f64>,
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
            if !matches!(ic_horizon, 1 | 5) {
                return Err(InvalidInput(format!(
                    "cn_a mining arenas only support ic_horizon 1 or 5 (got {ic_horizon})"
                )));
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
            if let Some(v) = max_two_sided_turnover
                && (!v.is_finite() || v <= 0.0 || v > 2.0)
            {
                return Err(InvalidInput(
                    "max_two_sided_turnover must be finite and within (0.0, 2.0]".into(),
                ));
            }
            if let Some(v) = min_margin_bps
                && (!v.is_finite() || v < 0.0)
            {
                return Err(InvalidInput(
                    "min_margin_bps must be finite and >= 0.0".into(),
                ));
            }
            if let Some(v) = min_rank_autocorr_1d
                && (!v.is_finite() || !(-1.0..=1.0).contains(&v))
            {
                return Err(InvalidInput(
                    "min_rank_autocorr_1d must be finite and within [-1.0, 1.0]".into(),
                ));
            }
            if let Some(v) = min_rank_ic
                && (!v.is_finite() || v <= 0.0 || v > 1.0)
            {
                return Err(InvalidInput(
                    "min_rank_ic must be finite and within (0.0, 1.0]".into(),
                ));
            }
            if let Some(v) = min_rank_ic_ann_ir
                && (!v.is_finite() || v <= 0.0)
            {
                return Err(InvalidInput(
                    "min_rank_ic_ann_ir must be finite and > 0.0".into(),
                ));
            }
        }
        "crypto" => {
            validate_crypto_no_cross_sectional_gates(
                Some(ic_horizon),
                max_two_sided_turnover,
                min_margin_bps,
                min_rank_autocorr_1d,
                min_rank_ic,
                min_rank_ic_ann_ir,
            )?;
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

fn validate_period_gates(
    market: &str,
    gates: &ArenaAdmissionGate,
    patch: Option<&UpdateMiningArenaInput<'_>>,
) -> Result<()> {
    if market == "crypto" {
        // A reset to "inherit" also counts as a supplied cross-market field.
        let mut unsupported = Vec::new();
        macro_rules! check_field {
            ($field:ident) => {
                if gates.$field.is_some()
                    || patch.is_some_and(|p| matches!(p.$field, ArenaGatePatch::Inherit))
                {
                    unsupported.push(stringify!($field));
                }
            };
        }
        check_field!(min_ic_periods);
        check_field!(min_positive_year_ratio);
        check_field!(max_single_year_pnl_share);
        check_field!(min_positive_month_ratio);
        check_field!(max_single_month_pnl_share);
        if !unsupported.is_empty() {
            return Err(InvalidInput(format!(
                "crypto mining arenas do not support cross-sectional admission gate fields: {}",
                unsupported.join(", ")
            )));
        }
    }
    gates
        .validate()
        .map_err(|key| InvalidInput(format!("invalid {key}")))
}

fn read_range(r: &rusqlite::Row<'_>) -> Result<MiningArenaRecord> {
    let periods: ArenaAdmissionGate =
        serde_json::from_str(&r.get::<_, String>("period_gates_json")?)?;
    Ok(MiningArenaRecord {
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
        ic_horizon: r.get("ic_horizon")?,
        max_two_sided_turnover: r.get("max_two_sided_turnover")?,
        min_margin_bps: r.get("min_margin_bps")?,
        min_rank_autocorr_1d: r.get("min_rank_autocorr_1d")?,
        min_rank_ic: r.get("min_rank_ic")?,
        min_rank_ic_ann_ir: r.get("min_rank_ic_ann_ir")?,
        min_ic_periods: periods.min_ic_periods,
        min_positive_year_ratio: periods.min_positive_year_ratio,
        max_single_year_pnl_share: periods.max_single_year_pnl_share,
        min_positive_month_ratio: periods.min_positive_month_ratio,
        max_single_month_pnl_share: periods.max_single_month_pnl_share,
        min_corr_vol: r.get("min_corr_vol")?,
        min_corr_size: r.get("min_corr_size")?,
        max_corr_vol: r.get("max_corr_vol")?,
        max_abs_corr_vol: r.get("max_abs_corr_vol")?,
        max_corr_size: r.get("max_corr_size")?,
        max_abs_corr_size: r.get("max_abs_corr_size")?,
        status: parse_stored(r.get("status")?)?,
        created_at: r.get("created_at")?,
        updated_at: r.get("updated_at")?,
    })
}

pub(crate) fn load_mining_arena(db: &Connection, id: i64) -> Result<MiningArenaRecord> {
    let mut stmt = db.prepare_cached("SELECT * FROM mining_arenas WHERE id=?1")?;
    stmt.query([id])?
        .next()?
        .map(read_range)
        .transpose()?
        .ok_or_else(|| NotFound(format!("mining range #{id}")))
}

pub(crate) fn resolve_mining_arena_id(db: &Connection, raw: &str) -> Result<i64> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Err(InvalidInput("mining range target is required".into()));
    }
    let numeric = raw
        .parse::<i64>()
        .ok()
        .filter(|id| *id > 0 && raw.bytes().all(|b| b.is_ascii_digit()));
    db.query_row(
        "SELECT id FROM mining_arenas WHERE id=?1 OR name=?2 ORDER BY (id=?1) DESC LIMIT 1",
        params![numeric, raw],
        |r| r.get(0),
    )
    .optional()?
    .ok_or_else(|| NotFound(format!("mining range {raw:?}")))
}

pub(crate) fn require_active_arena(range: &MiningArenaRecord) -> Result<()> {
    if range.status != MiningArenaStatus::Active {
        return Err(Conflict(format!(
            "mining range {:?} is archived and read-only",
            range.name
        )));
    }
    Ok(())
}

pub(crate) fn is_arena_locked_in(db: &Connection, id: i64) -> Result<bool> {
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM mining_runs WHERE mining_arena_id=?1)
             OR EXISTS(SELECT 1 FROM gru_mining_runs WHERE mining_arena_id=?1)
             OR EXISTS(SELECT 1 FROM gp_mining_runs WHERE mining_arena_id=?1)
             OR EXISTS(SELECT 1 FROM mining_arena_factors WHERE arena_id=?1)",
        [id],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(true);
    }
    if has_table(db, "jobs")?
        && db.query_row(
            "SELECT EXISTS(SELECT 1 FROM jobs WHERE mining_arena_id=?1)",
            [id],
            |r| r.get::<_, bool>(0),
        )?
    {
        return Ok(true);
    }
    if has_table(db, "factor_eval_tasks")?
        && db.query_row(
            "SELECT EXISTS(SELECT 1 FROM factor_eval_tasks WHERE mining_arena_id=?1)",
            [id],
            |r| r.get::<_, bool>(0),
        )?
    {
        return Ok(true);
    }
    if has_table(db, "mining_arena_import_runs")?
        && db.query_row(
            "SELECT EXISTS(SELECT 1 FROM mining_arena_import_runs WHERE mining_arena_id=?1)",
            [id],
            |r| r.get::<_, bool>(0),
        )?
    {
        return Ok(true);
    }
    Ok(false)
}

fn arena_counts(db: &Connection, id: i64) -> Result<(usize, usize, usize, usize, usize, usize)> {
    let (accepted, rejected): (usize, usize) = db.query_row(
        "SELECT COALESCE(SUM(status='accepted'), 0), COALESCE(SUM(status='rejected'), 0)
         FROM mining_arena_factors WHERE arena_id=?1",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let gru_runs: usize = db.query_row(
        "SELECT COUNT(*) FROM gru_mining_runs WHERE mining_arena_id=?1",
        [id],
        |r| r.get(0),
    )?;
    let gp_runs: usize = if has_table(db, "gp_mining_runs")? {
        db.query_row(
            "SELECT COUNT(*) FROM gp_mining_runs WHERE mining_arena_id=?1",
            [id],
            |r| r.get(0),
        )?
    } else {
        0
    };
    let mut active_tasks: usize = if has_table(db, "tasks")? {
        db.query_row(
            "SELECT COUNT(*) FROM gru_mining_runs g JOIN tasks t USING(task_id)
             WHERE g.mining_arena_id=?1 AND t.status IN ('queued','running','pausing','paused')",
            [id],
            |r| r.get(0),
        )?
    } else {
        0
    };
    if has_table(db, "gp_mining_runs")? && has_table(db, "tasks")? {
        active_tasks += db.query_row(
            "SELECT COUNT(*) FROM gp_mining_runs g JOIN tasks t USING(task_id)
             WHERE g.mining_arena_id=?1 AND t.status IN ('queued','running','pausing','paused')",
            [id],
            |r| r.get::<_, usize>(0),
        )?;
    }
    let jobs_count: usize = if has_table(db, "jobs")? && has_table(db, "tasks")? {
        let (total, active): (usize, usize) = db.query_row(
            "SELECT COUNT(*), COALESCE(SUM(t.status IN ('queued','running','pausing','paused')), 0)
             FROM jobs j JOIN tasks t USING(task_id) WHERE j.mining_arena_id=?1",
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
             WHERE fe.mining_arena_id=?1 AND t.status IN ('queued','running','pausing','paused')",
            [id],
            |r| r.get::<_, usize>(0),
        )?;
    }
    if has_table(db, "mining_arena_import_runs")? && has_table(db, "tasks")? {
        active_tasks += db.query_row(
            "SELECT COUNT(*) FROM mining_arena_import_runs mai JOIN tasks t USING(task_id)
             WHERE mai.mining_arena_id=?1 AND t.status IN ('queued','running','pausing','paused')",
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

#[derive(Debug, Clone, Copy)]
pub(crate) struct LineageTables {
    pub has_proposals: bool,
    pub has_jobs: bool,
}

impl LineageTables {
    pub(crate) fn detect(db: &Connection) -> Result<Self> {
        Ok(Self {
            has_proposals: has_table(db, "llm_mining_proposals")?,
            has_jobs: has_table(db, "jobs")?,
        })
    }
}

pub(crate) struct LineageSql {
    pub join_sql: String,
    pub visible_job_expr: String,
    pub visible_proposal_expr: String,
}

pub(crate) fn build_lineage_sql(
    tables: LineageTables,
    table_alias: &str,
    principal_placeholder: &str,
) -> LineageSql {
    let mut auth_llm_checks = vec![format!(
        "EXISTS (SELECT 1 FROM tasks t WHERE t.task_id = {table_alias}.job_id AND t.kind = 'mining')"
    )];
    if tables.has_proposals {
        auth_llm_checks.push("lp.id IS NOT NULL".to_owned());
    }
    if tables.has_jobs {
        auth_llm_checks.push(format!(
            "EXISTS (SELECT 1 FROM jobs j WHERE j.task_id = {table_alias}.job_id)"
        ));
    }
    let auth_llm = auth_llm_checks.join(" OR ");
    let auth_non_llm = format!(
        "EXISTS (SELECT 1 FROM gp_mining_runs gpr WHERE gpr.task_id = {table_alias}.job_id) \
         OR EXISTS (SELECT 1 FROM gru_mining_runs grur WHERE grur.task_id = {table_alias}.job_id) \
         OR EXISTS (SELECT 1 FROM tasks t WHERE t.task_id = {table_alias}.job_id AND t.kind IN ('gp', 'gru'))"
    );

    // Precedence for Research principal:
    // 1. Authoritative LLM evidence (tasks.kind='mining' / proposals / jobs) wins fail-closed:
    //    visible only when owned by `principal` in `llm_mining_proposals`.
    // 2. Authoritative GP/GRU evidence (gp_mining_runs / gru_mining_runs / tasks.kind IN ('gp','gru'))
    //    wins over stale row `origin='llm'` when no LLM evidence matches.
    // 3. Conservative fallback when no authoritative task row exists: allow `origin IN ('gp','gru')`,
    //    hide `origin='llm'`.
    if tables.has_proposals {
        LineageSql {
            join_sql: format!(
                "LEFT JOIN llm_mining_proposals lp ON lp.id = (
                     SELECT p2.id FROM llm_mining_proposals p2
                      WHERE p2.job_id = {table_alias}.job_id
                      ORDER BY p2.id DESC LIMIT 1
                 )"
            ),
            visible_job_expr: format!(
                "CASE \
                 WHEN {principal_placeholder} IS NULL THEN {table_alias}.job_id \
                 WHEN ({auth_llm}) THEN \
                   CASE WHEN lp.id IS NOT NULL AND lp.submitted_by = {principal_placeholder} THEN {table_alias}.job_id ELSE NULL END \
                 WHEN ({auth_non_llm}) THEN {table_alias}.job_id \
                 WHEN {table_alias}.origin IN ('gp', 'gru') THEN {table_alias}.job_id \
                 ELSE NULL END"
            ),
            visible_proposal_expr: format!(
                "CASE \
                 WHEN lp.id IS NOT NULL AND ({principal_placeholder} IS NULL OR lp.submitted_by = {principal_placeholder}) THEN lp.id \
                 ELSE NULL END"
            ),
        }
    } else {
        LineageSql {
            join_sql: String::new(),
            visible_job_expr: format!(
                "CASE \
                 WHEN {principal_placeholder} IS NULL THEN {table_alias}.job_id \
                 WHEN ({auth_llm}) THEN NULL \
                 WHEN ({auth_non_llm}) THEN {table_alias}.job_id \
                 WHEN {table_alias}.origin IN ('gp', 'gru') THEN {table_alias}.job_id \
                 ELSE NULL END"
            ),
            visible_proposal_expr: "NULL".to_owned(),
        }
    }
}

/// Final check against the exact evaluation being admitted, including manual
/// promotion. A rejected evaluation can still be archived or demoted.
fn check_accepted_style(
    tx: &Transaction<'_>,
    arena: &MiningArenaRecord,
    factor_id: i64,
    eval_id: Option<i64>,
) -> Result<()> {
    let style = arena.style_gate();
    if style.is_empty() {
        return Ok(());
    }
    let (vol, size) = tx
        .query_row(
            "SELECT json_extract(detail_json, '$.research.corr_vol'),
                json_extract(detail_json, '$.research.corr_size')
         FROM factor_evals WHERE factor_id=?1 AND id=COALESCE(?2, (
            SELECT eval_id FROM mining_arena_factors WHERE arena_id=?3 AND factor_id=?1
         ))",
            params![factor_id, eval_id, arena.id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?
        .ok_or_else(|| {
            NotFound(format!(
                "missing evaluation of factor #{factor_id} in arena #{}",
                arena.id
            ))
        })?;
    let failures = style.failures(vol, size);
    if !failures.is_empty() {
        return Err(InvalidInput(format!(
            "factor #{factor_id} failed arena style_gate: {}",
            serde_json::to_string(&failures)?
        )));
    }
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal helper mirrors mining_arena_factors row columns"
)]
pub(crate) fn upsert_mining_arena_factor_in(
    tx: &Transaction<'_>,
    arena_id: i64,
    factor_id: i64,
    eval_id: i64,
    status: MiningArenaFactorStatus,
    status_note: Option<&str>,
    origin: MiningArenaFactorOrigin,
    job_id: Option<i64>,
) -> Result<bool> {
    let range = load_mining_arena(tx, arena_id)?;
    if status == MiningArenaFactorStatus::Accepted {
        check_accepted_style(tx, &range, factor_id, Some(eval_id))?;
    }
    let stamp = now();
    let changed = tx.execute(
        "INSERT INTO mining_arena_factors(
            arena_id, factor_id, eval_id, status, status_note, origin, job_id, added_at, updated_at
        ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?8)
        ON CONFLICT(arena_id, factor_id) DO UPDATE SET
            eval_id = excluded.eval_id,
            status = excluded.status,
            status_note = COALESCE(excluded.status_note, mining_arena_factors.status_note),
            origin = CASE
                WHEN excluded.origin = 'import' THEN 'import'
                ELSE mining_arena_factors.origin
            END,
            job_id = CASE
                WHEN excluded.origin = 'import' THEN NULL
                ELSE COALESCE(mining_arena_factors.job_id, excluded.job_id)
            END,
            updated_at = excluded.updated_at
        WHERE (SELECT e.ic_horizon FROM factor_evals e WHERE e.id = excluded.eval_id)
                = (SELECT ma.ic_horizon FROM mining_arenas ma WHERE ma.id = excluded.arena_id)
           OR (SELECT e.ic_horizon FROM factor_evals e WHERE e.id = mining_arena_factors.eval_id)
                != (SELECT ma.ic_horizon FROM mining_arenas ma WHERE ma.id = excluded.arena_id)",
        params![
            arena_id,
            factor_id,
            eval_id,
            status.to_string(),
            status_note,
            origin.to_string(),
            job_id,
            stamp,
        ],
    )?;
    Ok(changed > 0)
}

pub(crate) fn cancel_active_arena_tasks_in(
    tx: &Transaction<'_>,
    arena_id: i64,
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
            let tracks_runs = qsuite_storage::tasks::has_column_in(tx, "jobs", "current_run_id")?;
            let mut stmt = tx.prepare(
                "SELECT t.task_id, t.status, t.state_version
                 FROM jobs j JOIN tasks t USING(task_id)
                 WHERE j.mining_arena_id=?1 AND t.status IN ('queued','running','pausing','paused')",
            )?;
            let rows = stmt
                .query_map([arena_id], |r| {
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
                let task = TaskStore::transition_task_state_in(tx, tid, version, next, &stamp)?;
                if tracks_runs {
                    FactorService::stop_cancelled_mining_run_in(tx, tid, task.run_epoch)?;
                }
                tx.execute(
                    "UPDATE tasks SET stop_reason='arena_archived', error_message=?2, wait_reason=NULL, wait_started_at=NULL WHERE task_id=?1",
                    params![tid, reason],
                )?;
                cancelled_ids.push(tid);
            }
        } else {
            let mut stmt = tx.prepare(&format!(
                "SELECT {job_pk} FROM jobs WHERE mining_arena_id=?1 AND status IN ('queued','running')"
            ))?;
            let job_ids = stmt
                .query_map([arena_id], |r| r.get::<_, i64>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            tx.execute(
                "UPDATE jobs SET stop_reason='arena_archived', error_message=?2, updated_at=?3,
                    finished_at=CASE WHEN status='queued' THEN ?3 ELSE finished_at END,
                    status=CASE WHEN status='queued' THEN 'cancelled' ELSE status END
                 WHERE mining_arena_id=?1 AND status IN ('queued','running')",
                params![arena_id, reason, stamp],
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
             WHERE g.mining_arena_id=?1 AND t.status IN ('queued','running','pausing','paused')",
        )?;
        let rows = stmt
            .query_map([arena_id], |r| {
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
             WHERE fe.mining_arena_id=?1 AND t.status IN ('queued','running','pausing','paused')",
        )?;
        let rows = stmt
            .query_map([arena_id], |r| {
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
             WHERE g.mining_arena_id=?1 AND t.status IN ('queued','running','pausing','paused')",
        )?;
        let rows = stmt
            .query_map([arena_id], |r| {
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
                "UPDATE tasks SET stop_reason='arena_archived', error_message=?2, wait_reason=NULL, wait_started_at=NULL WHERE task_id=?1",
                params![tid, reason],
            )?;
            cancelled_ids.push(tid);
        }
    }
    if has_table(tx, "mining_arena_import_runs")? && has_tasks {
        let mut stmt = tx.prepare(
            "SELECT t.task_id, t.status, t.state_version
             FROM mining_arena_import_runs mai JOIN tasks t USING(task_id)
             WHERE mai.mining_arena_id=?1 AND t.status IN ('queued','running','pausing','paused')",
        )?;
        let rows = stmt
            .query_map([arena_id], |r| {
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
                "UPDATE tasks SET stage=CASE WHEN status='cancelled' THEN 'cancelled' ELSE stage END,
                    stop_reason='arena_archived', error_message=?2, wait_reason=NULL, wait_started_at=NULL
                 WHERE task_id=?1",
                params![tid, reason],
            )?;
            cancelled_ids.push(tid);
        }
    }
    cancelled_ids.sort_unstable();
    cancelled_ids.dedup();
    Ok(cancelled_ids)
}

impl FactorService {
    #[cfg(test)]
    pub(crate) fn upsert_mining_arena_factor_in(
        tx: &Transaction<'_>,
        arena_id: i64,
        factor_id: i64,
        eval_id: i64,
        status: MiningArenaFactorStatus,
        status_note: Option<&str>,
        origin: MiningArenaFactorOrigin,
    ) -> Result<()> {
        upsert_mining_arena_factor_in(
            tx,
            arena_id,
            factor_id,
            eval_id,
            status,
            status_note,
            origin,
            None,
        )?;
        Ok(())
    }

    pub fn resolve_mining_arena_in(tx: &Connection, target: &str) -> Result<MiningArenaRecord> {
        let id = resolve_mining_arena_id(tx, target)?;
        load_mining_arena(tx, id)
    }

    pub fn create_mining_arena(
        &self,
        input: CreateMiningArenaInput<'_>,
    ) -> Result<MiningArenaRecord> {
        self.write_tx(|tx| Self::create_mining_arena_in(tx, input))
    }

    pub fn create_mining_arena_in(
        tx: &Transaction<'_>,
        input: CreateMiningArenaInput<'_>,
    ) -> Result<MiningArenaRecord> {
        let style = StyleGateConfig {
            min_corr_vol: input.min_corr_vol,
            min_corr_size: input.min_corr_size,
            max_corr_vol: input.max_corr_vol,
            max_abs_corr_vol: input.max_abs_corr_vol,
            max_corr_size: input.max_corr_size,
            max_abs_corr_size: input.max_abs_corr_size,
        };
        let periods = ArenaAdmissionGate {
            min_ic_periods: input.min_ic_periods,
            min_positive_year_ratio: input.min_positive_year_ratio,
            max_single_year_pnl_share: input.max_single_year_pnl_share,
            min_positive_month_ratio: input.min_positive_month_ratio,
            max_single_month_pnl_share: input.max_single_month_pnl_share,
            ..Default::default()
        };
        validate_period_gates(input.market, &periods, None)?;
        validate_arena_style(&style, input.market, input.universe)?;
        let name = validate_arena_name(tx, input.name, 0)?;
        let ic_horizon = input.ic_horizon.unwrap_or(1);
        let (start, end) = validate_arena_contract(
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
            ic_horizon,
            input.max_two_sided_turnover,
            input.min_margin_bps,
            input.min_rank_autocorr_1d,
            input.min_rank_ic,
            input.min_rank_ic_ann_ir,
        )?;
        let stamp = now();
        let id = tx.query_row(
            "INSERT INTO mining_arenas(
                market, bar_interval, fee_bps, name, description,
                universe, benchmark, min_list_days, neutralize, exec_price,
                start_date, end_date, ic_horizon,
                max_two_sided_turnover, min_margin_bps, min_rank_autocorr_1d,
                min_rank_ic, min_rank_ic_ann_ir,
                min_corr_vol, min_corr_size, max_corr_vol, max_abs_corr_vol, max_corr_size, max_abs_corr_size,
                status, created_at, updated_at, period_gates_json
            ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24,'active',?25,?25,?26)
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
                ic_horizon,
                input.max_two_sided_turnover,
                input.min_margin_bps,
                input.min_rank_autocorr_1d,
                input.min_rank_ic,
                input.min_rank_ic_ann_ir,
                style.min_corr_vol,
                style.min_corr_size,
                style.max_corr_vol,
                style.max_abs_corr_vol,
                style.max_corr_size,
                style.max_abs_corr_size,
                stamp,
                serde_json::to_string(&periods)?,
            ],
            |r| r.get::<_, i64>(0),
        )?;
        load_mining_arena(tx, id)
    }

    pub fn get_mining_arena(&self, target: &str) -> Result<MiningArenaDetail> {
        let mut conn = self
            .open_ro_if_exists()?
            .ok_or_else(|| NotFound(format!("mining range {target:?}")))?;
        let tx = conn.transaction()?;
        let id = resolve_mining_arena_id(&tx, target)?;
        let range = load_mining_arena(&tx, id)?;
        let is_locked = is_arena_locked_in(&tx, id)?;
        let (
            accepted_factor_count,
            rejected_factor_count,
            job_count,
            gru_run_count,
            gp_run_count,
            active_task_count,
        ) = arena_counts(&tx, id)?;
        Ok(MiningArenaDetail {
            arena: range,
            is_locked,
            active_task_count,
            accepted_factor_count,
            rejected_factor_count,
            job_count,
            gru_run_count,
            gp_run_count,
        })
    }

    pub fn list_mining_arenas(&self, query: &ListMiningArenasQuery) -> Result<MiningArenaPage> {
        let Some(mut conn) = self.open_ro_if_exists()? else {
            return Ok(MiningArenaPage::default());
        };
        let tx = conn.transaction()?;
        let counts_row: (usize, usize, usize) = tx.query_row(
            "SELECT COUNT(*),
                    COALESCE(SUM(status='active'), 0),
                    COALESCE(SUM(status='archived'), 0)
             FROM mining_arenas
             WHERE (?1 IS NULL OR market=?1)",
            params![query.market.as_deref()],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        let universes = tx
            .prepare(
                "SELECT DISTINCT universe FROM mining_arenas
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
            "SELECT COUNT(*) FROM mining_arenas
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
            "SELECT * FROM mining_arenas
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
            ) = arena_counts(&tx, range.id)?;
            items.push(MiningArenaListItem {
                arena: range,
                accepted_factor_count,
                rejected_factor_count,
                job_count,
                gru_run_count,
                gp_run_count,
                active_task_count,
            });
        }
        Ok(MiningArenaPage {
            items,
            total,
            universes,
            status_counts: MiningArenaStatusCounts {
                total: counts_row.0,
                active: counts_row.1,
                archived: counts_row.2,
            },
        })
    }

    pub fn update_mining_arena(
        &self,
        target: &str,
        input: UpdateMiningArenaInput<'_>,
    ) -> Result<MiningArenaDetail> {
        let (id, _) = self.write_tx(|tx| Self::update_mining_arena_in(tx, target, input))?;
        self.get_mining_arena(&id.to_string())
    }

    pub fn update_mining_arena_in(
        tx: &Transaction<'_>,
        target: &str,
        input: UpdateMiningArenaInput<'_>,
    ) -> Result<(i64, Vec<i64>)> {
        let id = resolve_mining_arena_id(tx, target)?;
        let existing = load_mining_arena(tx, id)?;
        let universe = input.universe.unwrap_or(&existing.universe);
        let style = StyleGateConfig {
            min_corr_vol: input.min_corr_vol.unwrap_or(existing.min_corr_vol),
            min_corr_size: input.min_corr_size.unwrap_or(existing.min_corr_size),
            max_corr_vol: input.max_corr_vol.unwrap_or(existing.max_corr_vol),
            max_abs_corr_vol: input.max_abs_corr_vol.unwrap_or(existing.max_abs_corr_vol),
            max_corr_size: input.max_corr_size.unwrap_or(existing.max_corr_size),
            max_abs_corr_size: input
                .max_abs_corr_size
                .unwrap_or(existing.max_abs_corr_size),
        };
        let periods = ArenaAdmissionGate {
            min_ic_periods: input.min_ic_periods.apply(existing.min_ic_periods),
            min_positive_year_ratio: input
                .min_positive_year_ratio
                .apply(existing.min_positive_year_ratio),
            max_single_year_pnl_share: input
                .max_single_year_pnl_share
                .apply(existing.max_single_year_pnl_share),
            min_positive_month_ratio: input
                .min_positive_month_ratio
                .apply(existing.min_positive_month_ratio),
            max_single_month_pnl_share: input
                .max_single_month_pnl_share
                .apply(existing.max_single_month_pnl_share),
            ..Default::default()
        };
        validate_period_gates(&existing.market, &periods, Some(&input))?;
        validate_arena_style(&style, &existing.market, universe)?;
        if existing.market == "crypto" {
            validate_crypto_no_cross_sectional_gates(
                input.ic_horizon,
                input.max_two_sided_turnover.flatten(),
                input.min_margin_bps.flatten(),
                input.min_rank_autocorr_1d.flatten(),
                input.min_rank_ic.flatten(),
                input.min_rank_ic_ann_ir.flatten(),
            )?;
        }
        let locked = is_arena_locked_in(tx, id)?;
        let opt_f64_changed = |incoming: Option<Option<f64>>, existing: Option<f64>| {
            incoming.is_some_and(|v| v.map(f64::to_bits) != existing.map(f64::to_bits))
        };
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
                .is_some_and(|v| v.trim() != existing.end_date)
            || input.ic_horizon.is_some_and(|v| v != existing.ic_horizon)
            || opt_f64_changed(
                input.max_two_sided_turnover,
                existing.max_two_sided_turnover,
            )
            || opt_f64_changed(input.min_margin_bps, existing.min_margin_bps)
            || opt_f64_changed(input.min_rank_autocorr_1d, existing.min_rank_autocorr_1d)
            || opt_f64_changed(input.min_rank_ic, existing.min_rank_ic)
            || opt_f64_changed(input.min_rank_ic_ann_ir, existing.min_rank_ic_ann_ir)
            || periods.min_ic_periods != existing.min_ic_periods
            || periods.min_positive_year_ratio != existing.min_positive_year_ratio
            || periods.max_single_year_pnl_share != existing.max_single_year_pnl_share
            || periods.min_positive_month_ratio != existing.min_positive_month_ratio
            || periods.max_single_month_pnl_share != existing.max_single_month_pnl_share
            || style != existing.style_gate();
        if locked && contract_changed {
            return Err(Conflict(format!(
                "mining range {:?} is locked after first task or factor and its contract/window cannot be modified",
                existing.name
            )));
        }
        let name = match input.name {
            Some(n) => validate_arena_name(tx, n, id)?,
            None => existing.name.clone(),
        };
        let description = input
            .description
            .map(|d| d.trim().to_owned())
            .unwrap_or_else(|| existing.description.clone());
        let bar_interval = input.bar_interval.unwrap_or(&existing.bar_interval);
        let fee_bps = input.fee_bps.unwrap_or(existing.fee_bps);
        let benchmark = input.benchmark.unwrap_or(&existing.benchmark);
        let min_list_days = input.min_list_days.unwrap_or(existing.min_list_days);
        let neutralize = input.neutralize.unwrap_or(&existing.neutralize);
        let exec_price = input.exec_price.unwrap_or(&existing.exec_price);
        let ic_horizon = input.ic_horizon.unwrap_or(existing.ic_horizon);
        let max_two_sided_turnover = input
            .max_two_sided_turnover
            .unwrap_or(existing.max_two_sided_turnover);
        let min_margin_bps = input.min_margin_bps.unwrap_or(existing.min_margin_bps);
        let min_rank_autocorr_1d = input
            .min_rank_autocorr_1d
            .unwrap_or(existing.min_rank_autocorr_1d);
        let min_rank_ic = input.min_rank_ic.unwrap_or(existing.min_rank_ic);
        let min_rank_ic_ann_ir = input
            .min_rank_ic_ann_ir
            .unwrap_or(existing.min_rank_ic_ann_ir);
        let (start_date, end_date) = validate_arena_contract(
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
            ic_horizon,
            max_two_sided_turnover,
            min_margin_bps,
            min_rank_autocorr_1d,
            min_rank_ic,
            min_rank_ic_ann_ir,
        )?;
        let status = input.status.unwrap_or(existing.status);
        tx.execute(
            "UPDATE mining_arenas SET
                bar_interval=?2, fee_bps=?3, name=?4, description=?5,
                universe=?6, benchmark=?7, min_list_days=?8, neutralize=?9, exec_price=?10,
                start_date=?11, end_date=?12, ic_horizon=?13,
                max_two_sided_turnover=?14, min_margin_bps=?15, min_rank_autocorr_1d=?16,
                min_rank_ic=?17, min_rank_ic_ann_ir=?18,
                min_corr_vol=?19, min_corr_size=?20, max_corr_vol=?21, max_abs_corr_vol=?22,
                max_corr_size=?23, max_abs_corr_size=?24, status=?25, updated_at=?26, period_gates_json=?27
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
                ic_horizon,
                max_two_sided_turnover,
                min_margin_bps,
                min_rank_autocorr_1d,
                min_rank_ic,
                min_rank_ic_ann_ir,
                style.min_corr_vol,
                style.min_corr_size,
                style.max_corr_vol,
                style.max_abs_corr_vol,
                style.max_corr_size,
                style.max_abs_corr_size,
                status.to_string(),
                now(),
                serde_json::to_string(&periods)?,
            ],
        )?;
        let cancelled = if status == MiningArenaStatus::Archived
            && existing.status != MiningArenaStatus::Archived
        {
            cancel_active_arena_tasks_in(tx, id)?
        } else {
            Vec::new()
        };
        Ok((id, cancelled))
    }

    pub fn list_mining_arena_factors(
        &self,
        target: &str,
        query: &ListMiningArenaFactorsQuery,
    ) -> Result<MiningArenaFactorPage> {
        if query.sort.requires_cne5() {
            return Err(FactorServiceError::InvalidInput(
                "CNE5 sorting requires a stock study".into(),
            ));
        }
        let Some(mut conn) = self.open_ro_if_exists()? else {
            return Ok(MiningArenaFactorPage::default());
        };
        let tx = conn.transaction()?;
        let arena_id = resolve_mining_arena_id(&tx, target)?;
        let (accepted_count, rejected_count): (usize, usize) = tx.query_row(
            "SELECT COALESCE(SUM(status='accepted'), 0), COALESCE(SUM(status='rejected'), 0)
             FROM mining_arena_factors WHERE arena_id=?1",
            [arena_id],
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
        let lineage_tables = LineageTables::detect(&tx)?;
        let lineage = build_lineage_sql(lineage_tables, "rf", "?8");
        let principal = query.lineage_visibility.research_principal();
        let where_sql = format!(
            "WHERE rf.arena_id=?1
            AND (?2 IS NULL OR f.kind=?2)
            AND (?3 IS NULL OR rf.status=?3)
            AND (?4 IS NULL OR rf.origin=?4)
            AND (?5 IS NULL OR CAST(f.id AS TEXT) LIKE ?5 ESCAPE '\\'
                 OR coalesce(f.name,'') LIKE ?5 ESCAPE '\\'
                 OR coalesce(f.description,'') LIKE ?5 ESCAPE '\\'
                 OR f.expr_toml LIKE ?5 ESCAPE '\\')
            AND (?6 IS NULL OR ({}) = ?6)
            AND (?7 IS NULL OR ({}) = ?7)",
            lineage.visible_job_expr, lineage.visible_proposal_expr
        );
        let total: usize = tx.query_row(
            &format!(
                "SELECT COUNT(*) FROM mining_arena_factors rf
                 JOIN factors f ON f.id=rf.factor_id
                 {}
                 {where_sql}",
                lineage.join_sql
            ),
            params![
                arena_id,
                kind_str.as_deref(),
                status_str.as_deref(),
                origin_str.as_deref(),
                pattern.as_deref(),
                query.job_id,
                query.proposal_id,
                principal,
            ],
            |r| r.get(0),
        )?;
        let sort_expr = match query.sort {
            FactorSortField::Ir => "e.ir".to_owned(),
            FactorSortField::Fitness => "e.fitness".to_owned(),
            FactorSortField::RankIcIr => "e.rank_ic_ir".to_owned(),
            FactorSortField::AnnExcessReturn => "e.ann_excess_return".to_owned(),
            FactorSortField::MaxDrawdown => "e.max_drawdown".to_owned(),
            FactorSortField::TwoSidedTurnover => "e.two_sided_turnover".to_owned(),
            FactorSortField::NetTop5Excess5d => eval::net_top5_excess_sql_expr(5),
            FactorSortField::NetTop5Excess10d => eval::net_top5_excess_sql_expr(10),
            FactorSortField::CreatedAt => "rf.added_at".to_owned(),
            FactorSortField::UpdatedAt => "rf.updated_at".to_owned(),
            _ => "f.id".to_owned(),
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
                    rf.arena_id, rf.factor_id, rf.status AS rf_status, rf.status_note AS rf_status_note,
                    rf.origin AS rf_origin, rf.added_at AS rf_added_at, rf.updated_at AS rf_updated_at,
                    ({}) AS lineage_job_id, ({}) AS lineage_proposal_id,
                    f.kind AS f_kind, f.name AS f_name, f.description AS f_description,
                    f.expr_toml AS f_expr_toml, f.source AS f_source, f.source_model AS f_source_model,
                    f.discovery_end_date AS f_discovery_end_date
             FROM mining_arena_factors rf
             JOIN factors f ON f.id = rf.factor_id
             JOIN factor_evals e ON e.id = rf.eval_id
             {}
             {where_sql}
             ORDER BY {sort_expr} IS NULL, {sort_expr} {dir}, f.id DESC
             LIMIT ?9 OFFSET ?10",
            lineage.visible_job_expr, lineage.visible_proposal_expr, lineage.join_sql
        ))?;
        let mut rows = stmt.query(params![
            arena_id,
            kind_str.as_deref(),
            status_str.as_deref(),
            origin_str.as_deref(),
            pattern.as_deref(),
            query.job_id,
            query.proposal_id,
            principal,
            limit,
            offset,
        ])?;
        let mut items = Vec::new();
        while let Some(r) = rows.next()? {
            items.push(MiningArenaFactorItem {
                arena_id: r.get("arena_id")?,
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
                job_id: r.get("lineage_job_id")?,
                proposal_id: r.get("lineage_proposal_id")?,
                eval: FactorEvalSummary::from_row(r)?,
                added_at: r.get("rf_added_at")?,
                updated_at: r.get("rf_updated_at")?,
            });
        }
        Ok(MiningArenaFactorPage {
            items,
            total,
            accepted_count,
            rejected_count,
        })
    }

    pub fn get_factor_in_arena(&self, arena_id: i64, target: &str) -> Result<FactorRecord> {
        let mut conn = self
            .open_ro_if_exists()?
            .ok_or_else(|| NotFound(target.into()))?;
        let tx = conn.transaction()?;
        Self::get_factor_in_arena_in(&tx, arena_id, target)
    }

    pub fn get_factor_in_arena_in(
        tx: &Transaction<'_>,
        arena_id: i64,
        target: &str,
    ) -> Result<FactorRecord> {
        let range = load_mining_arena(tx, arena_id)?;
        let id = resolve_in_market(tx, &range.market, target)?;
        arena_record(tx, arena_id, id)
    }

    pub fn get_factor_in_arena_for_horizon_in(
        tx: &Transaction<'_>,
        arena_id: i64,
        factor_id: i64,
        ic_horizon: Option<u32>,
    ) -> Result<Option<FactorRecord>> {
        let matched: bool = tx.query_row(
            "SELECT EXISTS(
                SELECT 1
                  FROM mining_arena_factors af
                  JOIN mining_arenas ma ON ma.id = af.arena_id
                  JOIN factor_evals e ON e.id = af.eval_id
                 WHERE af.arena_id = ?1
                   AND af.factor_id = ?2
                   AND e.ic_horizon = COALESCE(?3, ma.ic_horizon)
             )",
            params![arena_id, factor_id, ic_horizon],
            |r| r.get::<_, i64>(0),
        )? != 0;
        if !matched {
            return Ok(None);
        }
        Ok(Some(arena_record(tx, arena_id, factor_id)?))
    }

    pub fn update_mining_arena_factor_status_in(
        tx: &Transaction<'_>,
        arena_id: i64,
        factor_id: i64,
        status: MiningArenaFactorStatus,
        status_note: Option<&str>,
        name: Option<&str>,
    ) -> Result<FactorRecord> {
        let range = load_mining_arena(tx, arena_id)?;
        if status == MiningArenaFactorStatus::Accepted {
            check_accepted_style(tx, &range, factor_id, None)?;
        }
        if let Some(name) = name {
            validate_factor_name(name)?;
            check_name(tx, &range.market, Some(name), factor_id)?;
        }
        let stamp = now();
        let updated = tx.execute(
            "UPDATE mining_arena_factors
             SET status=?3, status_note=COALESCE(?4, status_note), updated_at=?5
             WHERE arena_id=?1 AND factor_id=?2",
            params![arena_id, factor_id, status.to_string(), status_note, stamp],
        )?;
        if updated == 0 {
            return Err(NotFound(format!(
                "factor #{factor_id} is not registered in mining range #{arena_id}"
            )));
        }
        if let Some(name) = name {
            tx.execute(
                "UPDATE factors SET name=?2, updated_at=?3 WHERE id=?1",
                params![factor_id, name, stamp],
            )?;
        }
        arena_record(tx, arena_id, factor_id)
    }

    pub fn update_mining_arena_factor_status(
        &self,
        arena_target: &str,
        factor_target: &str,
        status: MiningArenaFactorStatus,
        status_note: Option<&str>,
    ) -> Result<()> {
        self.write_tx(|tx| {
            let arena_id = resolve_mining_arena_id(tx, arena_target)?;
            let range = load_mining_arena(tx, arena_id)?;
            let factor_id = resolve_in_market(tx, &range.market, factor_target)?;
            Self::update_mining_arena_factor_status_in(
                tx,
                arena_id,
                factor_id,
                status,
                status_note,
                None,
            )?;
            Ok(())
        })
    }

    pub fn save_mined_factor(&self, cmd: SaveMinedFactorCmd<'_>) -> Result<SaveMinedFactorOutcome> {
        self.write_tx(|tx| Self::save_mined_factor_in(tx, cmd))
    }

    pub fn save_mined_factor_in(
        tx: &Transaction<'_>,
        cmd: SaveMinedFactorCmd<'_>,
    ) -> Result<SaveMinedFactorOutcome> {
        Self::save_mined_factor_with_horizon_check_in(tx, cmd, true)
    }

    pub fn save_mined_factor_with_horizon_check_in(
        tx: &Transaction<'_>,
        cmd: SaveMinedFactorCmd<'_>,
        enforce_arena_ic_horizon: bool,
    ) -> Result<SaveMinedFactorOutcome> {
        let arena = load_mining_arena(tx, cmd.arena_id)?;
        require_active_arena(&arena)?;
        match cmd.factor.origin {
            FactorCreateOrigin::Mined { arena_id, .. } if arena_id == cmd.arena_id => {}
            FactorCreateOrigin::Mined { arena_id, .. } => {
                return Err(InvalidInput(format!(
                    "factor origin arena_id ({arena_id}) does not match target arena ({})",
                    cmd.arena_id
                )));
            }
            FactorCreateOrigin::Manual { .. } => {
                return Err(InvalidInput(
                    "save_mined_factor requires FactorCreateOrigin::Mined".into(),
                ));
            }
        }
        let origin = match cmd.factor.origin {
            FactorCreateOrigin::Mined { source, .. } => match source {
                MinedFactorSource::Llm => MiningArenaFactorOrigin::Llm,
                MinedFactorSource::Gp => MiningArenaFactorOrigin::Gp,
                MinedFactorSource::Gru => MiningArenaFactorOrigin::Gru,
            },
            FactorCreateOrigin::Manual { .. } => unreachable!(),
        };
        let mut factor_cmd = cmd.factor;
        let want_tighten_watermark = cmd.status == MiningArenaFactorStatus::Accepted
            && factor_cmd.on_duplicate == DuplicatePolicy::ReuseOriented;
        if factor_cmd.on_duplicate == DuplicatePolicy::ReuseOriented {
            factor_cmd.on_duplicate = DuplicatePolicy::ReuseOrientedKeepWatermark;
        }
        let (factor_id, reused_existing) = match register::create_factor_in(tx, factor_cmd)? {
            CreateFactorOutcome::Created { factor } => (factor.id, false),
            CreateFactorOutcome::ReusedExisting { factor, .. } => (factor.id, true),
        };
        let global = global_record(tx, factor_id)?;
        let eval_id = match cmd.eval {
            EvalReportPayload::CrossSectional(report) => {
                eval::archive_arena_eval_with_horizon_check(
                    tx,
                    &arena,
                    &global,
                    report,
                    enforce_arena_ic_horizon,
                )?
            }
            EvalReportPayload::TimeSeries(report) => {
                let (_, eid) = Self::save_time_series_eval_in_arena_in(
                    tx,
                    cmd.arena_id,
                    &factor_id.to_string(),
                    report,
                )?;
                eid
            }
        };
        let member_updated = upsert_mining_arena_factor_in(
            tx,
            cmd.arena_id,
            factor_id,
            eval_id,
            cmd.status,
            cmd.status_note,
            origin,
            cmd.job_id,
        )?;
        if member_updated && let Some(fp) = cmd.fingerprint {
            let owned = fingerprint::PreparedRawFingerprint {
                factor_id,
                fp_config_hash: fp.fp_config_hash,
                data_latest_date: fp.data_latest_date,
                start_date: fp.start_date,
                end_date: fp.end_date,
                universe: fp.universe,
                neutralize: fp.neutralize,
                sample_days: fp.sample_days,
                security_count: fp.security_count,
                coverage_ratio: fp.coverage_ratio,
                blob_sha256: fp.blob_sha256,
            };
            Self::write_raw_fingerprints_in(tx, &[owned])?;
        }
        if reused_existing && want_tighten_watermark && member_updated {
            let arena_end = arena
                .end_date
                .parse::<TradeDate>()
                .map_err(|e| InvalidInput(format!("invalid arena end_date: {e}")))?;
            register::tighten_non_null_watermark_in(tx, factor_id, arena_end)?;
        }
        let factor = arena_record(tx, cmd.arena_id, factor_id)?;
        Ok(SaveMinedFactorOutcome {
            factor,
            eval_id,
            reused_existing,
        })
    }

    pub fn save_rejected_candidate(&self, cmd: SaveArenaRejectionCmd<'_>) -> Result<i64> {
        self.write_tx(|tx| Self::save_rejected_candidate_in(tx, cmd))
    }

    /// Sole production `INSERT INTO mining_arena_rejections` statement in the entire workspace.
    pub fn save_rejected_candidate_in(
        tx: &Transaction<'_>,
        cmd: SaveArenaRejectionCmd<'_>,
    ) -> Result<i64> {
        Self::save_rejected_candidate_for_horizon_in(tx, cmd, None)
    }

    pub fn save_rejected_candidate_for_horizon_in(
        tx: &Transaction<'_>,
        cmd: SaveArenaRejectionCmd<'_>,
        ic_horizon: Option<u32>,
    ) -> Result<i64> {
        let arena = load_mining_arena(tx, cmd.arena_id)?;
        require_active_arena(&arena)?;
        let market = arena
            .market
            .parse::<qsuite_core::MarketDomain>()
            .map_err(|e| InvalidInput(e.to_string()))?;
        if cmd.checked.market != market {
            return Err(InvalidInput(format!(
                "candidate market ({}) does not match arena market ({})",
                cmd.checked.market.as_str(),
                market.as_str()
            )));
        }
        let effective_horizon = ic_horizon.unwrap_or(arena.ic_horizon);
        if !matches!(effective_horizon, 1 | 5) {
            return Err(InvalidInput(format!(
                "invalid rejection ic_horizon {effective_horizon}: must be 1 or 5"
            )));
        }
        let generated_end = arena
            .end_date
            .parse::<TradeDate>()
            .map_err(|e| InvalidInput(e.to_string()))?;
        let candidate_source = match cmd.origin {
            ArenaRejectionOrigin::Import => "manual",
            other => other.as_str(),
        };
        let candidate_id = register::save_expr_candidate_in(
            tx,
            SaveExprCandidateCmd {
                market,
                checked: cmd.checked,
                source: candidate_source,
                source_model: cmd.source_model,
                hypothesis: cmd.hypothesis,
                generated_end_date: Some(generated_end),
            },
        )?;
        tx.execute(
            "INSERT INTO mining_arena_rejections (
                arena_id, candidate_id, origin, reason, summary_json, job_id, created_at, ic_horizon
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(arena_id, candidate_id) DO UPDATE SET
                origin = CASE
                    WHEN mining_arena_rejections.ic_horizon IS NOT excluded.ic_horizon
                    THEN excluded.origin ELSE mining_arena_rejections.origin END,
                reason = CASE
                    WHEN mining_arena_rejections.ic_horizon IS NOT excluded.ic_horizon
                    THEN excluded.reason ELSE mining_arena_rejections.reason END,
                summary_json = CASE
                    WHEN mining_arena_rejections.ic_horizon IS NOT excluded.ic_horizon
                    THEN excluded.summary_json ELSE mining_arena_rejections.summary_json END,
                job_id = CASE
                    WHEN excluded.origin = 'import' AND mining_arena_rejections.ic_horizon IS NOT excluded.ic_horizon
                    THEN NULL
                    ELSE COALESCE(mining_arena_rejections.job_id, excluded.job_id)
                END,
                created_at = CASE
                    WHEN mining_arena_rejections.ic_horizon IS NOT excluded.ic_horizon
                    THEN excluded.created_at ELSE mining_arena_rejections.created_at END,
                ic_horizon = excluded.ic_horizon
             WHERE mining_arena_rejections.ic_horizon IS NULL
                OR mining_arena_rejections.ic_horizon = excluded.ic_horizon
                OR excluded.ic_horizon = (SELECT ic_horizon FROM mining_arenas WHERE id = excluded.arena_id)",
            params![
                cmd.arena_id,
                candidate_id,
                cmd.origin.as_str(),
                cmd.reason.as_str(),
                cmd.summary_json,
                cmd.job_id,
                now(),
                i64::from(effective_horizon)
            ],
        )?;
        Ok(candidate_id)
    }

    pub fn check_candidates(
        &self,
        arena_id: i64,
        candidates: &[&qsuite_factor::CheckedFactor],
        ignore_sign: bool,
    ) -> Result<Vec<Option<ArenaCandidateMatch>>> {
        self.check_candidates_for_horizon(arena_id, candidates, ignore_sign, None)
    }

    pub fn check_candidates_for_horizon(
        &self,
        arena_id: i64,
        candidates: &[&qsuite_factor::CheckedFactor],
        ignore_sign: bool,
        ic_horizon: Option<u32>,
    ) -> Result<Vec<Option<ArenaCandidateMatch>>> {
        if candidates.is_empty() {
            return Ok(Vec::new());
        }
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(vec![None; candidates.len()]);
        };
        Self::check_candidates_for_horizon_in(&conn, arena_id, candidates, ignore_sign, ic_horizon)
    }

    pub fn check_candidates_in(
        db: &Connection,
        arena_id: i64,
        candidates: &[&qsuite_factor::CheckedFactor],
        ignore_sign: bool,
    ) -> Result<Vec<Option<ArenaCandidateMatch>>> {
        Self::check_candidates_for_horizon_in(db, arena_id, candidates, ignore_sign, None)
    }

    pub fn check_candidates_for_horizon_in(
        db: &Connection,
        arena_id: i64,
        candidates: &[&qsuite_factor::CheckedFactor],
        ignore_sign: bool,
        ic_horizon: Option<u32>,
    ) -> Result<Vec<Option<ArenaCandidateMatch>>> {
        if candidates.is_empty() {
            return Ok(Vec::new());
        }
        let hash_col = if ignore_sign {
            "canonical_hash"
        } else {
            "oriented_canonical_hash"
        };
        let keys: Vec<&str> = candidates
            .iter()
            .map(|c| {
                if ignore_sign {
                    c.canonical_hash.as_str()
                } else {
                    c.oriented_canonical_hash.as_str()
                }
            })
            .collect();
        let mut unique = keys.clone();
        unique.sort_unstable();
        unique.dedup();
        let mut in_arena: BTreeMap<String, (i64, MiningArenaFactorStatus)> = BTreeMap::new();
        let mut rejected: BTreeMap<String, (i64, ArenaRejectReason)> = BTreeMap::new();
        for chunk in unique.chunks(500) {
            let placeholders = vec!["?"; chunk.len()].join(", ");
            let p_iter_with_horizon = || {
                rusqlite::params_from_iter(
                    std::iter::once(&arena_id as &dyn rusqlite::ToSql)
                        .chain(std::iter::once(&ic_horizon as &dyn rusqlite::ToSql))
                        .chain(chunk.iter().map(|h| h as &dyn rusqlite::ToSql)),
                )
            };
            let sql_f = format!(
                "SELECT f.{hash_col}, f.id, af.status
                   FROM mining_arena_factors af
                   JOIN mining_arenas ma ON ma.id = af.arena_id
                   JOIN factor_evals e ON e.id = af.eval_id
                   JOIN factors f ON f.id = af.factor_id
                  WHERE af.arena_id = ?
                    AND e.ic_horizon = COALESCE(?, ma.ic_horizon)
                    AND f.kind = 'expr'
                    AND f.{hash_col} IN ({placeholders})
                  ORDER BY (af.status = 'accepted') DESC, f.id ASC"
            );
            let mut stmt_f = db.prepare(&sql_f)?;
            let mut rows_f = stmt_f.query(p_iter_with_horizon())?;
            while let Some(r) = rows_f.next()? {
                let hash: String = r.get(0)?;
                let factor_id: i64 = r.get(1)?;
                let status: MiningArenaFactorStatus = parse_stored(r.get(2)?)?;
                in_arena.entry(hash).or_insert((factor_id, status));
            }
            let sql_r = format!(
                "SELECT ec.{hash_col}, mar.candidate_id, mar.reason
                   FROM mining_arena_rejections mar
                   JOIN mining_arenas ma ON ma.id = mar.arena_id
                   JOIN expr_candidates ec ON ec.id = mar.candidate_id
                  WHERE mar.arena_id = ?
                    AND mar.ic_horizon = COALESCE(?, ma.ic_horizon)
                    AND ec.{hash_col} IN ({placeholders})
                  ORDER BY mar.candidate_id ASC"
            );
            let mut stmt_r = db.prepare(&sql_r)?;
            let mut rows_r = stmt_r.query(p_iter_with_horizon())?;
            while let Some(r) = rows_r.next()? {
                let hash: String = r.get(0)?;
                let candidate_id: i64 = r.get(1)?;
                let reason_raw: String = r.get(2)?;
                let reason = reason_raw.parse::<ArenaRejectReason>().map_err(|_| {
                    FactorServiceError::Storage(format!(
                        "invalid mining_arena_rejections.reason {reason_raw:?}"
                    ))
                })?;
                rejected.entry(hash).or_insert((candidate_id, reason));
            }
        }
        Ok(keys
            .into_iter()
            .map(|k| {
                if let Some(&(factor_id, status)) = in_arena.get(k) {
                    Some(ArenaCandidateMatch::InArena { factor_id, status })
                } else {
                    rejected
                        .get(k)
                        .map(|&(candidate_id, reason)| ArenaCandidateMatch::Rejected {
                            candidate_id,
                            reason,
                        })
                }
            })
            .collect())
    }

    pub fn list_arena_rejections(
        &self,
        arena_target: &str,
        query: &ArenaRejectionQuery,
    ) -> Result<ArenaRejectionPage> {
        let Some(mut conn) = self.open_ro_if_exists()? else {
            return Ok(ArenaRejectionPage::default());
        };
        let tx = conn.transaction()?;
        let arena_id = resolve_mining_arena_id(&tx, arena_target)?;
        let limit = query.limit.clamp(1, 200) as i64;
        let offset = query.offset as i64;
        let origin_s = query.origin.map(ArenaRejectionOrigin::as_str);
        let reason_s = query.reason.map(ArenaRejectReason::as_str);
        let lineage_tables = LineageTables::detect(&tx)?;
        let lineage = build_lineage_sql(lineage_tables, "mar", "?6");
        let principal = query.lineage_visibility.research_principal();
        let where_sql = format!(
            "WHERE mar.arena_id = ?1
                AND (?2 IS NULL OR mar.origin = ?2)
                AND (?3 IS NULL OR mar.reason = ?3)
                AND (?4 IS NULL OR ({}) = ?4)
                AND (?5 IS NULL OR ({}) = ?5)",
            lineage.visible_job_expr, lineage.visible_proposal_expr
        );
        let total: usize = tx.query_row(
            &format!(
                "SELECT COUNT(*)
                   FROM mining_arena_rejections mar
                   {}
                  {where_sql}",
                lineage.join_sql
            ),
            params![
                arena_id,
                origin_s,
                reason_s,
                query.job_id,
                query.proposal_id,
                principal,
            ],
            |r| r.get::<_, i64>(0).map(|n| n.max(0) as usize),
        )?;
        let mut stmt = tx.prepare(&format!(
            "SELECT mar.arena_id, mar.candidate_id, ec.expr_toml, ec.expr_hash,
                    ec.canonical_hash, ec.oriented_canonical_hash, mar.origin,
                    mar.reason, ec.source_model, ec.hypothesis, ec.promoted_factor_id,
                    mar.summary_json, mar.created_at,
                    ({}) AS lineage_job_id, ({}) AS lineage_proposal_id
               FROM mining_arena_rejections mar
               JOIN expr_candidates ec ON ec.id = mar.candidate_id
               {}
              {where_sql}
              ORDER BY mar.created_at DESC, mar.candidate_id DESC
              LIMIT ?7 OFFSET ?8",
            lineage.visible_job_expr, lineage.visible_proposal_expr, lineage.join_sql
        ))?;
        let mut rows = stmt.query(params![
            arena_id,
            origin_s,
            reason_s,
            query.job_id,
            query.proposal_id,
            principal,
            limit,
            offset,
        ])?;
        let mut items = Vec::new();
        while let Some(r) = rows.next()? {
            let reason_raw: String = r.get(7)?;
            let reason = reason_raw.parse::<ArenaRejectReason>().map_err(|_| {
                FactorServiceError::Storage(format!(
                    "invalid mining_arena_rejections.reason {reason_raw:?}"
                ))
            })?;
            items.push(ArenaRejectionItem {
                arena_id: r.get(0)?,
                candidate_id: r.get(1)?,
                expr_toml: r.get(2)?,
                expr_hash: r.get(3)?,
                canonical_hash: r.get(4)?,
                oriented_canonical_hash: r.get(5)?,
                origin: parse_stored(r.get(6)?)?,
                reason,
                job_id: r.get(13)?,
                proposal_id: r.get(14)?,
                source_model: r.get(8)?,
                hypothesis: r.get(9)?,
                promoted_factor_id: r.get(10)?,
                summary_json: r.get(11)?,
                created_at: r.get(12)?,
            });
        }
        Ok(ArenaRejectionPage { items, total })
    }

    pub fn list_arena_factor_hashes(
        &self,
        arena_id: i64,
        cursor: Option<i64>,
        limit: usize,
    ) -> Result<Vec<ArenaFactorHash>> {
        self.list_arena_factor_hashes_for_horizon(arena_id, cursor, limit, None)
    }

    pub fn list_arena_factor_hashes_for_horizon(
        &self,
        arena_id: i64,
        cursor: Option<i64>,
        limit: usize,
        ic_horizon: Option<u32>,
    ) -> Result<Vec<ArenaFactorHash>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let lim = limit.clamp(1, 2000) as i64;
        let cur = cursor.unwrap_or(0);
        let mut stmt = conn.prepare(
            "SELECT f.id, f.expr_hash, COALESCE(f.canonical_hash, f.expr_hash),
                    COALESCE(f.oriented_canonical_hash, f.expr_hash), af.status
               FROM mining_arena_factors af
               JOIN mining_arenas ma ON ma.id = af.arena_id
               JOIN factor_evals e ON e.id = af.eval_id
               JOIN factors f ON f.id = af.factor_id
              WHERE af.arena_id = ?1
                AND e.ic_horizon = COALESCE(?2, ma.ic_horizon)
                AND f.kind = 'expr'
                AND f.id > ?3
              ORDER BY f.id ASC
              LIMIT ?4",
        )?;
        let mut rows = stmt.query(params![arena_id, ic_horizon, cur, lim])?;
        let mut out = Vec::new();
        while let Some(r) = rows.next()? {
            out.push(ArenaFactorHash {
                factor_id: r.get(0)?,
                expr_hash: r.get(1)?,
                canonical_hash: r.get(2)?,
                oriented_canonical_hash: r.get(3)?,
                status: parse_stored(r.get(4)?)?,
            });
        }
        Ok(out)
    }

    pub fn list_arena_rejection_hashes(
        &self,
        arena_id: i64,
        cursor: Option<i64>,
        limit: usize,
    ) -> Result<Vec<ArenaRejectionHash>> {
        self.list_arena_rejection_hashes_for_horizon(arena_id, cursor, limit, None)
    }

    pub fn list_arena_rejection_hashes_for_horizon(
        &self,
        arena_id: i64,
        cursor: Option<i64>,
        limit: usize,
        ic_horizon: Option<u32>,
    ) -> Result<Vec<ArenaRejectionHash>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let lim = limit.clamp(1, 2000) as i64;
        let cur = cursor.unwrap_or(0);
        let mut stmt = conn.prepare(
            "SELECT ec.id, ec.expr_hash, ec.canonical_hash,
                    ec.oriented_canonical_hash, mar.reason
               FROM mining_arena_rejections mar
               JOIN mining_arenas ma ON ma.id = mar.arena_id
               JOIN expr_candidates ec ON ec.id = mar.candidate_id
              WHERE mar.arena_id = ?1
                AND mar.ic_horizon = COALESCE(?2, ma.ic_horizon)
                AND ec.id > ?3
              ORDER BY ec.id ASC
              LIMIT ?4",
        )?;
        let mut rows = stmt.query(params![arena_id, ic_horizon, cur, lim])?;
        let mut out = Vec::new();
        while let Some(r) = rows.next()? {
            let reason_raw: String = r.get(4)?;
            let reason = reason_raw.parse::<ArenaRejectReason>().map_err(|_| {
                FactorServiceError::Storage(format!(
                    "invalid mining_arena_rejections.reason {reason_raw:?}"
                ))
            })?;
            out.push(ArenaRejectionHash {
                candidate_id: r.get(0)?,
                expr_hash: r.get(1)?,
                canonical_hash: r.get(2)?,
                oriented_canonical_hash: r.get(3)?,
                reason,
            });
        }
        Ok(out)
    }

    /// Updates a mined factor's arena status while optionally assigning a unique
    /// `proposed_name` (retrying with `_2`, `_3`, ... suffixes on `DuplicateName`).
    pub fn finalize_mining_arena_factor_status_in(
        tx: &Transaction<'_>,
        mining_arena_id: i64,
        id: i64,
        new_status: MiningArenaFactorStatus,
        status_note: Option<&str>,
        proposed_name: Option<&str>,
    ) -> Result<FactorRecord> {
        if let Some(name) = proposed_name.filter(|name| validate_factor_name(name).is_ok()) {
            let names =
                std::iter::once(name.to_owned()).chain((2_usize..).map(|n| format!("{name}_{n}")));
            for name in names {
                match Self::update_mining_arena_factor_status_in(
                    tx,
                    mining_arena_id,
                    id,
                    new_status,
                    status_note,
                    Some(&name),
                ) {
                    Err(FactorServiceError::DuplicateName { .. }) => continue,
                    result => return result,
                }
            }
        }
        Self::update_mining_arena_factor_status_in(
            tx,
            mining_arena_id,
            id,
            new_status,
            status_note,
            None,
        )
    }

    /// Sole transactional admission write口 for batch arena imports (`origin='import'`, `job_id=NULL`).
    /// Re-verifies arena active state, watermark firewall, and optional `accepted_expr_generation`
    /// atomically inside the caller's `write_tx`. Any CAS blob for `cmd.fingerprint` MUST already be
    /// persisted on disk before entering `write_tx`.
    pub fn admit_imported_factor(
        &self,
        cmd: AdmitImportedFactorCmd<'_>,
    ) -> Result<AdmitImportedFactorResult> {
        self.write_tx(|tx| Self::admit_imported_factor_in(tx, cmd))
    }

    pub fn admit_imported_factor_in(
        tx: &Transaction<'_>,
        cmd: AdmitImportedFactorCmd<'_>,
    ) -> Result<AdmitImportedFactorResult> {
        let arena = load_mining_arena(tx, cmd.arena_id)?;
        require_active_arena(&arena)?;
        if let Some(expected_gen) = cmd.expected_generation {
            let current_generation = Self::arena_accepted_generation_in(tx, cmd.arena_id)?;
            if current_generation != expected_gen {
                return Ok(AdmitImportedFactorResult::GenerationDrift { current_generation });
            }
        }
        let row: Option<(String, Option<String>)> = tx
            .query_row(
                "SELECT market, discovery_end_date FROM factors WHERE id = ?1",
                [cmd.factor_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((factor_market, discovery_end)) = row else {
            let reason = format!("factor #{} no longer exists", cmd.factor_id);
            arena_imports::update_item_and_counter_in(
                tx,
                cmd.run_id,
                cmd.factor_id,
                ArenaImportOutcome::FirewallBlocked,
                Some(cmd.eval_id),
                cmd.eval_cache_hit,
                cmd.rank_ic_mean,
                cmd.rank_ic_ann_ir,
                None,
                None,
                Some(&serde_json::json!({"reason": reason}).to_string()),
                "firewall_blocked_count",
            )?;
            return Ok(AdmitImportedFactorResult::FirewallBlocked(reason));
        };
        let blocked_reason = if factor_market != arena.market {
            Some(format!(
                "cross-market factor ({factor_market}) cannot enter {} arena",
                arena.market
            ))
        } else {
            match discovery_end.as_deref() {
                None => Some("missing discovery_end_date watermark".to_owned()),
                Some(d) if d > cmd.watermark_cutoff => Some(format!(
                    "discovery_end_date ({d}) exceeds watermark cutoff ({})",
                    cmd.watermark_cutoff
                )),
                Some(_) => None,
            }
        };
        if let Some(reason) = blocked_reason {
            arena_imports::update_item_and_counter_in(
                tx,
                cmd.run_id,
                cmd.factor_id,
                ArenaImportOutcome::FirewallBlocked,
                Some(cmd.eval_id),
                cmd.eval_cache_hit,
                cmd.rank_ic_mean,
                cmd.rank_ic_ann_ir,
                None,
                None,
                Some(&serde_json::json!({"reason": reason}).to_string()),
                "firewall_blocked_count",
            )?;
            return Ok(AdmitImportedFactorResult::FirewallBlocked(reason));
        }
        let updated = upsert_mining_arena_factor_in(
            tx,
            cmd.arena_id,
            cmd.factor_id,
            cmd.eval_id,
            MiningArenaFactorStatus::Accepted,
            None,
            MiningArenaFactorOrigin::Import,
            None,
        )?;
        if !updated {
            return Err(Conflict(format!(
                "factor #{} could not be admitted into arena #{} due to ic_horizon mismatch",
                cmd.factor_id, cmd.arena_id
            )));
        }
        if let Some(fp) = cmd.fingerprint {
            let owned = fingerprint::PreparedRawFingerprint {
                factor_id: cmd.factor_id,
                fp_config_hash: fp.fp_config_hash,
                data_latest_date: fp.data_latest_date,
                start_date: fp.start_date,
                end_date: fp.end_date,
                universe: fp.universe,
                neutralize: fp.neutralize,
                sample_days: fp.sample_days,
                security_count: fp.security_count,
                coverage_ratio: fp.coverage_ratio,
                blob_sha256: fp.blob_sha256,
            };
            Self::write_raw_fingerprints_in(tx, &[owned])?;
        }
        let arena_end = arena
            .end_date
            .parse::<TradeDate>()
            .map_err(|e| InvalidInput(format!("invalid arena end_date: {e}")))?;
        register::tighten_non_null_watermark_in(tx, cmd.factor_id, arena_end)?;
        arena_imports::update_item_and_counter_in(
            tx,
            cmd.run_id,
            cmd.factor_id,
            ArenaImportOutcome::Accepted,
            Some(cmd.eval_id),
            cmd.eval_cache_hit,
            cmd.rank_ic_mean,
            cmd.rank_ic_ann_ir,
            None,
            None,
            cmd.detail_json,
            "accepted_count",
        )?;
        Ok(AdmitImportedFactorResult::Admitted)
    }
}
