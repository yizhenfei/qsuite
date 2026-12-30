use super::*;
use FactorServiceError::{Conflict, InvalidInput, NotFound};
use qsuite_core::{MarketDomain, TradeDate};
use qsuite_factor::FieldGroup;
use qsuite_factor_types::eval::{
    ConstraintStats, EvalSummaryConfig, FactorEvalReport, IcSummary, PortfolioMetrics,
    TimeSeriesEvalReport,
};
use qsuite_storage::tasks::{TaskKind, TaskPriority, TaskStatus, TaskStore};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

const RUN_SELECT: &str = "SELECT
    r.task_id, r.mining_arena_id, r.ic_horizon, r.options_json,
    r.total_candidates, r.firewall_blocked_count, r.skipped_existing_count,
    r.eval_cache_hit_count, r.evaluated_count, r.eval_failed_count,
    r.quality_failed_count, r.corr_rejected_count, r.accepted_count,
    r.report_json, r.created_at, r.updated_at,
    CASE t.status
        WHEN 'pausing' THEN 'running'
        WHEN 'paused' THEN 'running'
        WHEN 'cancelling' THEN 'running'
        ELSE t.status
    END AS status,
    t.stage,
    t.error_message,
    t.started_at,
    t.finished_at
    FROM mining_arena_import_runs r
    INNER JOIN tasks t ON t.task_id = r.task_id";

#[derive(Debug, Clone)]
pub(crate) struct ValidatedImportRequest {
    pub arena: MiningArenaRecord,
    pub source_arena_ids: Option<Vec<i64>>,
    pub source_study_id: Option<i64>,
    pub exclude_field_groups: BTreeSet<FieldGroup>,
    pub watermark_cutoff: String,
    pub normalized_options: ArenaImportOptions,
}

fn parse_phase(raw: Option<String>, status: ArenaImportRunStatus) -> ArenaImportRunPhase {
    raw.as_deref()
        .and_then(|s| s.parse::<ArenaImportRunPhase>().ok())
        .unwrap_or(match status {
            ArenaImportRunStatus::Queued => ArenaImportRunPhase::Queued,
            ArenaImportRunStatus::Running => ArenaImportRunPhase::Selecting,
            ArenaImportRunStatus::Completed => ArenaImportRunPhase::Completed,
            ArenaImportRunStatus::Cancelled => ArenaImportRunPhase::Cancelled,
            ArenaImportRunStatus::Failed => ArenaImportRunPhase::Failed,
        })
}

fn read_run(r: &rusqlite::Row<'_>) -> Result<ArenaImportRunRecord> {
    let task_id: i64 = r.get("task_id")?;
    let status: ArenaImportRunStatus = parse_stored(r.get("status")?)?;
    let phase = parse_phase(r.get("stage")?, status);
    let options: ArenaImportOptions = serde_json::from_str(&r.get::<_, String>("options_json")?)?;
    Ok(ArenaImportRunRecord {
        run_id: task_id,
        task_id,
        arena_id: r.get("mining_arena_id")?,
        ic_horizon: r.get("ic_horizon")?,
        status,
        phase,
        options,
        total_candidates: r.get::<_, i64>("total_candidates")?.max(0) as usize,
        firewall_blocked_count: r.get::<_, i64>("firewall_blocked_count")?.max(0) as usize,
        skipped_existing_count: r.get::<_, i64>("skipped_existing_count")?.max(0) as usize,
        eval_cache_hit_count: r.get::<_, i64>("eval_cache_hit_count")?.max(0) as usize,
        evaluated_count: r.get::<_, i64>("evaluated_count")?.max(0) as usize,
        eval_failed_count: r.get::<_, i64>("eval_failed_count")?.max(0) as usize,
        quality_failed_count: r.get::<_, i64>("quality_failed_count")?.max(0) as usize,
        corr_rejected_count: r.get::<_, i64>("corr_rejected_count")?.max(0) as usize,
        accepted_count: r.get::<_, i64>("accepted_count")?.max(0) as usize,
        report_json: r.get("report_json")?,
        error_message: r.get("error_message")?,
        created_at: r.get("created_at")?,
        started_at: r.get("started_at")?,
        updated_at: r.get("updated_at")?,
        finished_at: r.get("finished_at")?,
    })
}

fn read_item(r: &rusqlite::Row<'_>) -> Result<ArenaImportItemRecord> {
    Ok(ArenaImportItemRecord {
        run_id: r.get("run_id")?,
        factor_id: r.get("factor_id")?,
        ordinal: r.get::<_, i64>("ordinal")?.max(0) as usize,
        outcome: parse_stored(r.get("outcome")?)?,
        eval_id: r.get("eval_id")?,
        eval_cache_hit: r.get::<_, i64>("eval_cache_hit")? != 0,
        rank_ic_mean: r.get("rank_ic_mean")?,
        rank_ic_ann_ir: r.get("rank_ic_ann_ir")?,
        conflict_factor_id: r.get("conflict_factor_id")?,
        max_abs_corr: r.get("max_abs_corr")?,
        detail_json: r.get("detail_json")?,
        updated_at: r.get("updated_at")?,
    })
}

fn run_by_id(db: &Connection, id: i64) -> Result<ArenaImportRunRecord> {
    let mut stmt = db.prepare(&format!("{RUN_SELECT} WHERE r.task_id = ?1"))?;
    let mut rows = stmt.query([id])?;
    read_run(
        rows.next()?
            .ok_or_else(|| NotFound(format!("arena import run #{id}")))?,
    )
}

fn parse_iso_date(raw: &str, label: &str) -> Result<String> {
    let trimmed = raw.trim();
    trimmed
        .parse::<TradeDate>()
        .ok()
        .filter(|d| d.to_string() == trimmed && trimmed.len() == 10)
        .map(|d| d.to_string())
        .ok_or_else(|| InvalidInput(format!("invalid {label} {raw:?} (expected YYYY-MM-DD)")))
}

pub(crate) fn validate_arena_import_options_in(
    db: &Connection,
    arena_target: &str,
    opts: &ArenaImportOptions,
) -> Result<ValidatedImportRequest> {
    let arena_id = mining_arenas::resolve_mining_arena_id(db, arena_target)?;
    let arena = mining_arenas::load_mining_arena(db, arena_id)?;

    // Multi-market parameter validation MUST happen before archived/conflict checks.
    if arena.market == "crypto" && opts.max_abs_rank_corr.is_some() {
        return Err(InvalidInput(
            "crypto mining arenas do not support max_abs_rank_corr".into(),
        ));
    }
    if let Some(corr) = opts.max_abs_rank_corr
        && (!corr.is_finite() || corr <= 0.0 || corr > 1.0)
    {
        return Err(InvalidInput(
            "max_abs_rank_corr must be finite and within (0.0, 1.0]".into(),
        ));
    }
    if opts.kinds.is_empty() {
        return Err(InvalidInput("kinds must not be empty".into()));
    }
    for &kind in &opts.kinds {
        if kind != FactorKind::Expr {
            return Err(InvalidInput(format!(
                "arena import phase 1 only supports kind 'expr' (got '{kind}')"
            )));
        }
    }
    let mut exclude_field_groups = BTreeSet::new();
    let mut normalized_fg = Vec::with_capacity(opts.exclude_field_groups.len());
    for raw in &opts.exclude_field_groups {
        let fg = raw
            .trim()
            .parse::<FieldGroup>()
            .map_err(|_| InvalidInput(format!("invalid exclude_field_groups entry {raw:?}")))?;
        if exclude_field_groups.insert(fg) {
            normalized_fg.push(fg.as_str().to_owned());
        }
    }
    let max_discovery_end_date = match opts.max_discovery_end_date.as_deref() {
        Some(raw) => {
            let parsed = parse_iso_date(raw, "max_discovery_end_date")?;
            if parsed > arena.end_date {
                return Err(InvalidInput(format!(
                    "max_discovery_end_date ({parsed}) must be <= target arena end_date ({})",
                    arena.end_date
                )));
            }
            Some(parsed)
        }
        None => None,
    };
    let watermark_cutoff = max_discovery_end_date
        .clone()
        .unwrap_or_else(|| arena.end_date.clone());

    let source_arena_ids = match opts.source_arena_ids.as_ref() {
        Some(targets) => {
            let mut ids = Vec::with_capacity(targets.len());
            let mut seen = BTreeSet::new();
            for t in targets {
                let id = mining_arenas::resolve_mining_arena_id(db, t)?;
                if seen.insert(id) {
                    ids.push(id);
                }
            }
            Some(ids)
        }
        None => None,
    };
    let source_study_id = match opts.source_study_id.as_deref() {
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err(InvalidInput("source_study_id must not be blank".into()));
            }
            Some(study::resolve_id(db, Some(trimmed))?)
        }
        None => None,
    };
    let factor_ids = opts.factor_ids.as_ref().map(|ids| {
        let mut seen = BTreeSet::new();
        ids.iter()
            .copied()
            .filter(|id| *id > 0 && seen.insert(*id))
            .collect::<Vec<_>>()
    });

    mining_arenas::require_active_arena(&arena)?;

    let mut normalized_sources = Vec::new();
    let mut seen_src = BTreeSet::new();
    for &src in &opts.exclude_sources {
        let key = src.to_string();
        if seen_src.insert(key) {
            normalized_sources.push(src);
        }
    }

    let normalized_options = ArenaImportOptions {
        source_arena_ids: source_arena_ids
            .as_ref()
            .map(|ids| ids.iter().map(i64::to_string).collect()),
        source_study_id: source_study_id.map(|id| id.to_string()),
        factor_ids,
        kinds: vec![FactorKind::Expr],
        exclude_sources: normalized_sources,
        exclude_field_groups: normalized_fg,
        max_discovery_end_date,
        recheck_rejected: opts.recheck_rejected,
        record_rejections: opts.record_rejections,
        max_abs_rank_corr: opts.max_abs_rank_corr,
    };

    Ok(ValidatedImportRequest {
        arena,
        source_arena_ids,
        source_study_id,
        exclude_field_groups,
        watermark_cutoff,
        normalized_options,
    })
}

fn load_factor_field_groups(
    market: &str,
    expr_toml: &str,
    field_groups_json: Option<String>,
) -> Vec<FieldGroup> {
    if let Some(json) = field_groups_json
        && let Ok(groups) = serde_json::from_str::<Vec<FieldGroup>>(&json)
    {
        return groups;
    }
    let Ok(domain) = market.parse::<MarketDomain>() else {
        return Vec::new();
    };
    qsuite_factor::compile_expr(domain, expr_toml)
        .map(|checked| checked.field_groups)
        .unwrap_or_default()
}

pub(crate) fn select_arena_import_candidates_in(
    db: &Connection,
    req: &ValidatedImportRequest,
) -> Result<ArenaImportSelection> {
    let arena = &req.arena;
    let opts = &req.normalized_options;

    // Intersect scope filters if any are provided.
    let mut scope_ids: Option<BTreeSet<i64>> = None;
    let intersect = |cur: &mut Option<BTreeSet<i64>>, next: BTreeSet<i64>| match cur {
        Some(existing) => existing.retain(|id| next.contains(id)),
        None => *cur = Some(next),
    };

    if let Some(src_arenas) = &req.source_arena_ids {
        let mut union = BTreeSet::new();
        for &aid in src_arenas {
            let mut stmt = db.prepare_cached(
                "SELECT factor_id FROM mining_arena_factors
                 WHERE arena_id = ?1 AND status = 'accepted'",
            )?;
            let ids = stmt
                .query_map([aid], |r| r.get::<_, i64>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            union.extend(ids);
        }
        intersect(&mut scope_ids, union);
    }
    if let Some(study_id) = req.source_study_id {
        let mut stmt = db.prepare_cached(
            "SELECT factor_id FROM study_factors
             WHERE study_id = ?1 AND status != 'rejected'",
        )?;
        let ids: BTreeSet<i64> = stmt
            .query_map([study_id], |r| r.get::<_, i64>(0))?
            .collect::<rusqlite::Result<BTreeSet<_>>>()?;
        intersect(&mut scope_ids, ids);
    }
    if let Some(explicit_ids) = &opts.factor_ids {
        let set: BTreeSet<i64> = explicit_ids.iter().copied().collect();
        intersect(&mut scope_ids, set);
    }

    struct RawRow {
        id: i64,
        market: String,
        kind: FactorKind,
        source: FactorSource,
        expr_hash: String,
        canonical_hash: String,
        oriented_canonical_hash: String,
        expr_toml: String,
        field_groups_json: Option<String>,
        discovery_end_date: Option<String>,
    }

    let mut raw_rows = Vec::new();
    match scope_ids {
        Some(ids) => {
            let sorted: Vec<i64> = ids.into_iter().collect();
            for chunk in sorted.chunks(500) {
                let placeholders = vec!["?"; chunk.len()].join(", ");
                let sql = format!(
                    "SELECT id, market, kind, source, expr_hash,
                            COALESCE(canonical_hash, expr_hash),
                            COALESCE(oriented_canonical_hash, expr_hash),
                            COALESCE(expr_toml, ''),
                            field_groups_json, discovery_end_date
                     FROM factors
                     WHERE id IN ({placeholders}) AND kind = 'expr'
                     ORDER BY id ASC"
                );
                let mut stmt = db.prepare(&sql)?;
                let mut rows = stmt.query(rusqlite::params_from_iter(chunk.iter()))?;
                while let Some(r) = rows.next()? {
                    raw_rows.push(RawRow {
                        id: r.get(0)?,
                        market: r.get(1)?,
                        kind: parse_stored(r.get(2)?)?,
                        source: parse_stored(r.get(3)?)?,
                        expr_hash: r.get(4)?,
                        canonical_hash: r.get(5)?,
                        oriented_canonical_hash: r.get(6)?,
                        expr_toml: r.get(7)?,
                        field_groups_json: r.get(8)?,
                        discovery_end_date: r.get(9)?,
                    });
                }
            }
        }
        None => {
            let mut stmt = db.prepare(
                "SELECT id, market, kind, source, expr_hash,
                        COALESCE(canonical_hash, expr_hash),
                        COALESCE(oriented_canonical_hash, expr_hash),
                        COALESCE(expr_toml, ''),
                        field_groups_json, discovery_end_date
                 FROM factors
                 WHERE market = ?1 AND kind = 'expr'
                 ORDER BY id ASC",
            )?;
            let mut rows = stmt.query([&arena.market])?;
            while let Some(r) = rows.next()? {
                raw_rows.push(RawRow {
                    id: r.get(0)?,
                    market: r.get(1)?,
                    kind: parse_stored(r.get(2)?)?,
                    source: parse_stored(r.get(3)?)?,
                    expr_hash: r.get(4)?,
                    canonical_hash: r.get(5)?,
                    oriented_canonical_hash: r.get(6)?,
                    expr_toml: r.get(7)?,
                    field_groups_json: r.get(8)?,
                    discovery_end_date: r.get(9)?,
                });
            }
        }
    }

    // Apply attribute filters (exclude_sources, exclude_field_groups).
    let filtered: Vec<RawRow> = raw_rows
        .into_iter()
        .filter(|row| {
            if opts.exclude_sources.contains(&row.source) {
                return false;
            }
            if !req.exclude_field_groups.is_empty() {
                let groups = load_factor_field_groups(
                    &row.market,
                    &row.expr_toml,
                    row.field_groups_json.clone(),
                );
                if groups.iter().any(|g| req.exclude_field_groups.contains(g)) {
                    return false;
                }
            }
            true
        })
        .collect();

    // Load existing target arena membership matching arena.ic_horizon.
    let mut existing_status: HashMap<i64, MiningArenaFactorStatus> = HashMap::new();
    {
        let mut stmt = db.prepare_cached(
            "SELECT af.factor_id, af.status
             FROM mining_arena_factors af
             JOIN factor_evals e ON e.id = af.eval_id
             WHERE af.arena_id = ?1 AND e.ic_horizon = ?2",
        )?;
        let mut rows = stmt.query(params![arena.id, i64::from(arena.ic_horizon)])?;
        while let Some(r) = rows.next()? {
            existing_status.insert(r.get(0)?, parse_stored(r.get(1)?)?);
        }
    }

    let mut rejected_oriented: HashSet<String> = HashSet::new();
    let mut rejected_canonical: HashSet<String> = HashSet::new();
    if !opts.recheck_rejected && arena.market == "cn_a" {
        let mut stmt = db.prepare_cached(
            "SELECT ec.oriented_canonical_hash, ec.canonical_hash
             FROM mining_arena_rejections mar
             JOIN expr_candidates ec ON ec.id = mar.candidate_id
             WHERE mar.arena_id = ?1 AND mar.ic_horizon = ?2",
        )?;
        let mut rows = stmt.query(params![arena.id, i64::from(arena.ic_horizon)])?;
        while let Some(r) = rows.next()? {
            rejected_oriented.insert(r.get(0)?);
            rejected_canonical.insert(r.get(1)?);
        }
    }

    let mut firewall_blocked = Vec::new();
    let mut skipped_existing = Vec::new();
    let mut eligible = Vec::new();
    let total_candidates = filtered.len();

    for (ordinal, row) in filtered.into_iter().enumerate() {
        // 1. Hard watermark & market firewall.
        let blocked = if row.market != arena.market {
            Some(format!(
                "cross-market factor ({}) blocked for {} arena",
                row.market, arena.market
            ))
        } else {
            match row.discovery_end_date.as_deref() {
                None => Some("missing discovery_end_date watermark".to_owned()),
                Some(d) if d > req.watermark_cutoff.as_str() => Some(format!(
                    "discovery_end_date ({d}) exceeds watermark cutoff ({})",
                    req.watermark_cutoff
                )),
                Some(_) => None,
            }
        };
        if let Some(reason) = blocked {
            firewall_blocked.push((row.id, ordinal, reason));
            continue;
        }

        // 2. Existing membership / rejection skip.
        if let Some(status) = existing_status.get(&row.id) {
            if *status == MiningArenaFactorStatus::Accepted || !opts.recheck_rejected {
                skipped_existing.push((row.id, ordinal, format!("arena_factor_{status}")));
                continue;
            }
        } else if !opts.recheck_rejected
            && (rejected_oriented.contains(&row.oriented_canonical_hash)
                || rejected_canonical.contains(&row.canonical_hash))
        {
            skipped_existing.push((row.id, ordinal, "arena_rejection".to_owned()));
            continue;
        }

        // 3. Eligible candidate.
        eligible.push(ArenaImportCandidate {
            factor_id: row.id,
            ordinal,
            market: row.market,
            kind: row.kind,
            source: row.source,
            expr_hash: row.expr_hash,
            canonical_hash: row.canonical_hash,
            oriented_canonical_hash: row.oriented_canonical_hash,
            expr_toml: row.expr_toml,
            discovery_end_date: row.discovery_end_date,
        });
    }

    Ok(ArenaImportSelection {
        total_candidates,
        watermark_cutoff: req.watermark_cutoff.clone(),
        firewall_blocked,
        skipped_existing,
        eligible,
    })
}

/// Old cache entries omit the monthly series. Re-evaluate these only when the
/// target arena needs it, using the same predicate for preview and execution.
fn monthly_cache_filter(arena: &MiningArenaRecord) -> &'static str {
    if arena.min_positive_month_ratio.flatten().is_some()
        || arena.max_single_month_pnl_share.flatten().is_some()
    {
        "AND json_array_length(detail_json, '$.monthly_breakdown') > 0"
    } else {
        ""
    }
}

fn count_cached_evals_in(
    db: &Connection,
    arena: &MiningArenaRecord,
    ids: &[i64],
    eval_config_hash: Option<&str>,
) -> Result<usize> {
    if ids.is_empty() {
        return Ok(0);
    }
    let monthly = monthly_cache_filter(arena);
    let mut hits = 0usize;
    for chunk in ids.chunks(500) {
        let placeholders = vec!["?"; chunk.len()].join(", ");
        if let Some(hash) = eval_config_hash {
            let sql = format!(
                "SELECT COUNT(DISTINCT factor_id) FROM factor_evals
                 WHERE eval_config_hash = ?1 AND factor_id IN ({placeholders}) {monthly}"
            );
            let count: i64 = db.query_row(
                &sql,
                rusqlite::params_from_iter(
                    std::iter::once(&hash as &dyn rusqlite::ToSql)
                        .chain(chunk.iter().map(|id| id as &dyn rusqlite::ToSql)),
                ),
                |r| r.get(0),
            )?;
            hits += count.max(0) as usize;
        } else {
            let sql = format!(
                "SELECT COUNT(DISTINCT factor_id) FROM factor_evals
                 WHERE market = ?1 AND bar_interval = ?2 AND universe = ?3 AND benchmark = ?4
                   AND neutralize = ?5 AND exec_price = ?6 AND ABS(fee_bps - ?7) <= 1e-12
                   AND min_list_days = ?8 AND ic_horizon = ?9
                   AND start_date = ?10 AND end_date = ?11
                   AND param_overrides_json = '{{}}'
                   AND factor_id IN ({placeholders}) {monthly}"
            );
            let ic_h = i64::from(arena.ic_horizon);
            let min_list = i64::from(arena.min_list_days);
            let fee = qsuite_factor_types::eval::normalize_fee_bps(arena.fee_bps);
            let count: i64 = db.query_row(
                &sql,
                rusqlite::params_from_iter(
                    [
                        &arena.market as &dyn rusqlite::ToSql,
                        &arena.bar_interval,
                        &arena.universe,
                        &arena.benchmark,
                        &arena.neutralize,
                        &arena.exec_price,
                        &fee,
                        &min_list,
                        &ic_h,
                        &arena.start_date,
                        &arena.end_date,
                    ]
                    .into_iter()
                    .chain(chunk.iter().map(|id| id as &dyn rusqlite::ToSql)),
                ),
                |r| r.get(0),
            )?;
            hits += count.max(0) as usize;
        }
    }
    Ok(hits)
}

#[expect(
    clippy::too_many_arguments,
    reason = "updates import item metrics/outcome and increments run counter atomically in one tx"
)]
pub(super) fn update_item_and_counter_in(
    tx: &Transaction<'_>,
    run_id: i64,
    factor_id: i64,
    outcome: ArenaImportOutcome,
    eval_id: Option<i64>,
    eval_cache_hit: bool,
    rank_ic_mean: Option<f64>,
    rank_ic_ann_ir: Option<f64>,
    conflict_factor_id: Option<i64>,
    max_abs_corr: Option<f64>,
    detail_json: Option<&str>,
    counter_col: &str,
) -> Result<()> {
    let stamp = now();
    let changed = tx.execute(
        "UPDATE mining_arena_import_items
            SET outcome = ?3,
                eval_id = COALESCE(?4, eval_id),
                eval_cache_hit = CASE WHEN ?5 THEN 1 ELSE eval_cache_hit END,
                rank_ic_mean = COALESCE(?6, rank_ic_mean),
                rank_ic_ann_ir = COALESCE(?7, rank_ic_ann_ir),
                conflict_factor_id = ?8,
                max_abs_corr = ?9,
                detail_json = COALESCE(?10, detail_json),
                updated_at = ?11
          WHERE run_id = ?1 AND factor_id = ?2 AND outcome = 'pending'",
        params![
            run_id,
            factor_id,
            outcome.to_string(),
            eval_id,
            eval_cache_hit,
            rank_ic_mean,
            rank_ic_ann_ir,
            conflict_factor_id,
            max_abs_corr,
            detail_json,
            stamp,
        ],
    )?;
    if changed == 1 {
        let sql = format!(
            "UPDATE mining_arena_import_runs
                SET {counter_col} = {counter_col} + 1,
                    updated_at = ?2
              WHERE task_id = ?1"
        );
        tx.execute(&sql, params![run_id, stamp])?;
        tx.execute(
            "UPDATE tasks
                SET progress_done = progress_done + 1,
                    updated_at = ?2
              WHERE task_id = ?1",
            params![run_id, stamp],
        )?;
    }
    Ok(())
}

fn reconstruct_cn_a_report(r: &rusqlite::Row<'_>) -> Result<(i64, i64, FactorEvalReport)> {
    let factor_id: i64 = r.get("factor_id")?;
    let eval_id: i64 = r.get("id")?;
    let detail_raw: String = r.get("detail_json")?;
    let detail: StoredEvalDetail = serde_json::from_str(&detail_raw)?;
    let start_date: TradeDate = parse_stored(r.get::<_, String>("start_date")?)?;
    let end_date: TradeDate = parse_stored(r.get::<_, String>("end_date")?)?;
    let data_latest_date: TradeDate = parse_stored(r.get::<_, String>("data_latest_date")?)?;
    let neutralize = parse_stored(r.get::<_, String>("neutralize")?)?;
    let exec_price = parse_stored(r.get::<_, String>("exec_price")?)?;
    let expr_hash: String = r.get("expr_hash")?;
    let top_bottom_spread_ann: Option<f64> = r.get("top_bottom_spread_ann")?;
    let report = FactorEvalReport {
        scope_coverage: detail.scope_coverage,
        research: detail.research,
        expr_hash,
        eval_config_hash: r.get("eval_config_hash")?,
        param_overrides_json: r.get("param_overrides_json")?,
        config: EvalSummaryConfig {
            start_date,
            end_date,
            data_latest_date,
            trading_days: r.get::<_, i64>("trading_days")?.max(0) as usize,
            warmup_days: 0,
            universe: r.get("universe")?,
            benchmark: r.get("benchmark")?,
            min_list_days: r.get::<_, i32>("min_list_days")?,
            neutralize,
            exec_price,
            fee_bps: r.get("fee_bps")?,
            truncation: r.get("truncation")?,
            decay: r.get::<_, i64>("decay")?.max(0) as usize,
            booksize: r.get("booksize")?,
            ic_horizon: r.get::<_, i64>("ic_horizon")?.max(1) as usize,
            quantiles: detail.quantiles.is_some() || top_bottom_spread_ann.is_some(),
        },
        ic: IcSummary {
            periods: r.get::<_, i64>("ic_periods")?.max(0) as usize,
            mean: r.get("ic_mean")?,
            std: r.get("ic_std")?,
            ir: r.get("ic_ir")?,
            annualized_ir: r.get("ic_ann_ir")?,
            t_stat: r.get("ic_t_stat")?,
            win_rate: r.get("ic_win_rate")?,
        },
        rank_ic: IcSummary {
            periods: r.get::<_, i64>("ic_periods")?.max(0) as usize,
            mean: r.get("rank_ic_mean")?,
            std: r.get("rank_ic_std")?,
            ir: r.get("rank_ic_ir")?,
            annualized_ir: r.get("rank_ic_ann_ir")?,
            t_stat: r.get("rank_ic_t_stat")?,
            win_rate: r.get("rank_ic_win_rate")?,
        },
        portfolio: PortfolioMetrics {
            excess_pnl: r.get("excess_pnl")?,
            total_excess_return: r.get("total_excess_return")?,
            ann_excess_return: r.get("ann_excess_return")?,
            ann_raw_return: r.get("ann_raw_return")?,
            ann_excess_vol: r.get("ann_excess_vol")?,
            ir: r.get("ir")?,
            max_drawdown: r.get("max_drawdown")?,
            max_dd_days: r.get::<_, i64>("max_dd_days")?.max(0) as usize,
            calmar: r.get("calmar")?,
            win_days_ratio: r.get("win_days_ratio")?,
            fitness: r.get("fitness")?,
            avg_long_count: r.get("avg_long_count")?,
            avg_pool_count: r.get("avg_pool_count")?,
            one_sided_turnover: r.get("one_sided_turnover")?,
            two_sided_turnover: r.get("two_sided_turnover")?,
            margin_bps: r.get("margin_bps")?,
        },
        constraints: ConstraintStats {
            limit_up_blocked_count: r.get::<_, i64>("limit_up_blocked_count")?.max(0) as usize,
            limit_up_blocked_ratio: r.get("limit_up_blocked_ratio")?,
            limit_down_blocked_count: r.get::<_, i64>("limit_down_blocked_count")?.max(0) as usize,
            suspended_blocked_count: r.get::<_, i64>("suspended_blocked_count")?.max(0) as usize,
            blocked_buy_amt: 0.0,
            intended_buy_amt: 0.0,
        },
        yearly_breakdown: detail.yearly_breakdown,
        monthly_breakdown: detail.monthly_breakdown,
        quantiles: detail.quantiles,
        daily: Vec::new(),
        ic_series: Vec::new(),
    };
    Ok((factor_id, eval_id, report))
}

fn clear_task_resource_waits_if_present_in(tx: &Transaction<'_>, task_id: i64) -> Result<()> {
    if tx
        .prepare_cached(
            "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='task_resource_waits'",
        )?
        .exists([])?
    {
        tx.execute(
            "DELETE FROM task_resource_waits WHERE task_id = ?1",
            [task_id],
        )?;
    }
    Ok(())
}

impl FactorService {
    pub fn preview_arena_import(
        &self,
        arena_target: &str,
        opts: &ArenaImportOptions,
        resolved_eval_config_hash: Option<&str>,
    ) -> Result<ArenaImportDryRunPreview> {
        let conn = self
            .open_ro_if_exists()?
            .ok_or_else(|| NotFound(format!("mining range {arena_target:?}")))?;
        let req = validate_arena_import_options_in(&conn, arena_target, opts)?;
        let selection = select_arena_import_candidates_in(&conn, &req)?;
        let eligible_ids: Vec<i64> = selection.eligible.iter().map(|c| c.factor_id).collect();
        let eval_cache_hit_count =
            count_cached_evals_in(&conn, &req.arena, &eligible_ids, resolved_eval_config_hash)?;
        let to_evaluate_count = eligible_ids.len().saturating_sub(eval_cache_hit_count);
        Ok(ArenaImportDryRunPreview {
            dry_run: true,
            arena_id: req.arena.id,
            arena_name: req.arena.name,
            market: req.arena.market,
            ic_horizon: req.arena.ic_horizon,
            watermark_cutoff: selection.watermark_cutoff,
            total_candidates: selection.total_candidates,
            firewall_blocked_count: selection.firewall_blocked.len(),
            skipped_existing_count: selection.skipped_existing.len(),
            eval_cache_hit_count,
            to_evaluate_count,
        })
    }

    pub fn create_arena_import_run(
        &self,
        arena_target: &str,
        opts: &ArenaImportOptions,
    ) -> Result<ArenaImportRunRecord> {
        self.create_arena_import_run_with_submitter(arena_target, opts, None)
    }

    pub fn create_arena_import_run_with_submitter(
        &self,
        arena_target: &str,
        opts: &ArenaImportOptions,
        submitted_by: Option<&str>,
    ) -> Result<ArenaImportRunRecord> {
        self.write_tx(|tx| {
            let req = validate_arena_import_options_in(tx, arena_target, opts)?;
            let stamp = now();
            let title = format!("靶场批量导入: {}", req.arena.name);
            let task_id = TaskStore::create_task_with_submitter_in(
                tx,
                TaskKind::ArenaImport,
                &title,
                None,
                TaskPriority::Normal,
                None,
                submitted_by,
                &stamp,
            )?;
            tx.execute(
                "UPDATE tasks SET stage = 'queued', progress_unit = '因子', updated_at = ?2
                  WHERE task_id = ?1",
                params![task_id, stamp],
            )?;
            let options_json = serde_json::to_string(&req.normalized_options)?;
            match tx.execute(
                "INSERT INTO mining_arena_import_runs (
                    task_id, mining_arena_id, ic_horizon, is_active, options_json,
                    created_at, updated_at
                 ) VALUES (?1, ?2, ?3, 1, ?4, ?5, ?5)",
                params![
                    task_id,
                    req.arena.id,
                    i64::from(req.arena.ic_horizon),
                    options_json,
                    stamp,
                ],
            ) {
                Ok(_) => {}
                Err(rusqlite::Error::SqliteFailure(err, _))
                    if err.code == rusqlite::ErrorCode::ConstraintViolation =>
                {
                    return Err(Conflict(format!(
                        "mining arena {:?} already has an active import run",
                        req.arena.name
                    )));
                }
                Err(err) => return Err(err.into()),
            }
            run_by_id(tx, task_id)
        })
    }

    pub fn get_arena_import_run(&self, run_id: i64) -> Result<ArenaImportRunRecord> {
        let conn = self
            .open_ro_if_exists()?
            .ok_or_else(|| NotFound(format!("arena import run #{run_id}")))?;
        run_by_id(&conn, run_id)
    }

    pub fn list_arena_import_runs(
        &self,
        arena_target: &str,
        limit: usize,
        offset: usize,
    ) -> Result<ArenaImportRunPage> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(ArenaImportRunPage::default());
        };
        let arena_id = mining_arenas::resolve_mining_arena_id(&conn, arena_target)?;
        let total: usize = conn.query_row(
            "SELECT COUNT(*) FROM mining_arena_import_runs WHERE mining_arena_id = ?1",
            [arena_id],
            |r| r.get::<_, i64>(0).map(|n| n.max(0) as usize),
        )?;
        let lim = limit.clamp(1, 200) as i64;
        let off = offset as i64;
        let mut stmt = conn.prepare(&format!(
            "{RUN_SELECT} WHERE r.mining_arena_id = ?1 ORDER BY r.task_id DESC LIMIT ?2 OFFSET ?3"
        ))?;
        let mut rows = stmt.query(params![arena_id, lim, off])?;
        let mut items = Vec::new();
        while let Some(r) = rows.next()? {
            items.push(read_run(r)?);
        }
        Ok(ArenaImportRunPage { items, total })
    }

    pub fn get_arena_import_detail(
        &self,
        arena_target: &str,
        run_id: i64,
        outcome: Option<ArenaImportOutcome>,
        items_limit: usize,
        items_offset: usize,
    ) -> Result<ArenaImportDetail> {
        let conn = self
            .open_ro_if_exists()?
            .ok_or_else(|| NotFound(format!("arena import run #{run_id}")))?;
        let arena_id = mining_arenas::resolve_mining_arena_id(&conn, arena_target)?;
        let run = run_by_id(&conn, run_id)?;
        if run.arena_id != arena_id {
            return Err(NotFound(format!("arena import run #{run_id}")));
        }
        let outcome_s = outcome.map(|o| o.to_string());
        let items_total: usize = conn.query_row(
            "SELECT COUNT(*) FROM mining_arena_import_items
             WHERE run_id = ?1 AND (?2 IS NULL OR outcome = ?2)",
            params![run_id, outcome_s.as_deref()],
            |r| r.get::<_, i64>(0).map(|n| n.max(0) as usize),
        )?;
        let lim = items_limit.clamp(1, 200);
        let mut stmt = conn.prepare(
            "SELECT run_id, factor_id, ordinal, outcome, eval_id, eval_cache_hit,
                    rank_ic_mean, rank_ic_ann_ir, conflict_factor_id, max_abs_corr,
                    detail_json, updated_at
             FROM mining_arena_import_items
             WHERE run_id = ?1 AND (?2 IS NULL OR outcome = ?2)
             ORDER BY ordinal ASC, factor_id ASC
             LIMIT ?3 OFFSET ?4",
        )?;
        let mut rows = stmt.query(params![
            run_id,
            outcome_s.as_deref(),
            lim as i64,
            items_offset as i64
        ])?;
        let mut items = Vec::new();
        while let Some(r) = rows.next()? {
            items.push(read_item(r)?);
        }
        Ok(ArenaImportDetail {
            run,
            items,
            items_total,
            items_limit: lim,
            items_offset,
        })
    }

    pub fn select_arena_import_candidates(
        &self,
        arena_id: i64,
        opts: &ArenaImportOptions,
    ) -> Result<ArenaImportSelection> {
        let conn = self
            .open_ro_if_exists()?
            .ok_or_else(|| NotFound(format!("mining range #{arena_id}")))?;
        let req = validate_arena_import_options_in(&conn, &arena_id.to_string(), opts)?;
        select_arena_import_candidates_in(&conn, &req)
    }

    pub fn mark_arena_import_run_running(&self, run_id: i64) -> Result<ArenaImportRunRecord> {
        self.write_tx(|tx| {
            let task = TaskStore::get_task_in(tx, run_id)?
                .ok_or_else(|| NotFound(format!("arena import run #{run_id}")))?;
            if task.status == TaskStatus::Queued {
                let stamp = now();
                tx.execute(
                    "UPDATE tasks
                        SET status = 'running', state_version = state_version + 1,
                            run_epoch = run_epoch + 1, started_at = COALESCE(started_at, ?1),
                            error_message = NULL, updated_at = ?1
                      WHERE task_id = ?2 AND status = 'queued'",
                    params![stamp, run_id],
                )?;
            }
            run_by_id(tx, run_id)
        })
    }

    pub fn is_arena_import_active_running(&self, run_id: i64) -> Result<bool> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(false);
        };
        Ok(conn
            .query_row(
                "SELECT status = 'running' FROM tasks WHERE task_id = ?1",
                [run_id],
                |r| r.get::<_, bool>(0),
            )
            .optional()?
            .unwrap_or(false))
    }

    pub fn set_arena_import_stage(&self, run_id: i64, phase: ArenaImportRunPhase) -> Result<bool> {
        self.write_tx(|tx| {
            let stamp = now();
            let changed = tx.execute(
                "UPDATE tasks SET stage = ?2, updated_at = ?3
                  WHERE task_id = ?1 AND status = 'running'",
                params![run_id, phase.to_string(), stamp],
            )?;
            if changed == 1 {
                tx.execute(
                    "UPDATE mining_arena_import_runs SET updated_at = ?2 WHERE task_id = ?1",
                    params![run_id, stamp],
                )?;
            }
            Ok(changed == 1)
        })
    }

    pub fn init_arena_import_items(
        &self,
        run_id: i64,
        selection: &ArenaImportSelection,
    ) -> Result<bool> {
        self.write_tx(|tx| {
            let Some(status) = tx
                .query_row(
                    "SELECT status FROM tasks WHERE task_id = ?1",
                    [run_id],
                    |r| r.get::<_, TaskStatus>(0),
                )
                .optional()?
            else {
                return Err(NotFound(format!("arena import run #{run_id}")));
            };
            if status != TaskStatus::Running {
                return Ok(false);
            }
            let stamp = now();
            tx.execute(
                "DELETE FROM mining_arena_import_items WHERE run_id = ?1",
                [run_id],
            )?;
            let mut stmt = tx.prepare_cached(
                "INSERT INTO mining_arena_import_items(
                    run_id, factor_id, ordinal, outcome, eval_cache_hit, detail_json, updated_at
                 ) VALUES(?1, ?2, ?3, ?4, 0, ?5, ?6)",
            )?;
            for (fid, ord, reason) in &selection.firewall_blocked {
                let detail = serde_json::json!({"reason": reason}).to_string();
                stmt.execute(params![
                    run_id,
                    fid,
                    *ord as i64,
                    ArenaImportOutcome::FirewallBlocked.to_string(),
                    detail,
                    stamp,
                ])?;
            }
            for (fid, ord, reason) in &selection.skipped_existing {
                let detail = serde_json::json!({"reason": reason}).to_string();
                stmt.execute(params![
                    run_id,
                    fid,
                    *ord as i64,
                    ArenaImportOutcome::SkippedExisting.to_string(),
                    detail,
                    stamp,
                ])?;
            }
            for cand in &selection.eligible {
                stmt.execute(params![
                    run_id,
                    cand.factor_id,
                    cand.ordinal as i64,
                    ArenaImportOutcome::Pending.to_string(),
                    Option::<String>::None,
                    stamp,
                ])?;
            }
            drop(stmt);
            let done = (selection.firewall_blocked.len() + selection.skipped_existing.len()) as i64;
            tx.execute(
                "UPDATE mining_arena_import_runs
                    SET total_candidates = ?2,
                        firewall_blocked_count = ?3,
                        skipped_existing_count = ?4,
                        updated_at = ?5
                  WHERE task_id = ?1",
                params![
                    run_id,
                    selection.total_candidates as i64,
                    selection.firewall_blocked.len() as i64,
                    selection.skipped_existing.len() as i64,
                    stamp,
                ],
            )?;
            tx.execute(
                "UPDATE tasks
                    SET progress_done = ?2,
                        progress_total = ?3,
                        progress_unit = '因子',
                        updated_at = ?4
                  WHERE task_id = ?1",
                params![run_id, done, selection.total_candidates as i64, stamp],
            )?;
            Ok(true)
        })
    }

    pub fn load_cn_a_import_cache(
        &self,
        arena: &MiningArenaRecord,
        ids: &[i64],
        eval_config_hash: &str,
        fp_config_hash: &str,
        (security_count, sample_days): (usize, usize),
    ) -> Result<HashMap<i64, ArenaImportCachedCnAEval>> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(HashMap::new());
        };
        let monthly = monthly_cache_filter(arena);
        let mut fp_set = HashSet::new();
        let mut out = HashMap::new();
        for chunk in ids.chunks(500) {
            let placeholders = vec!["?"; chunk.len()].join(", ");
            let fp_sql = format!(
                "SELECT factor_id FROM factor_fingerprints
                 WHERE fp_config_hash = ?1 AND security_count = ?2 AND sample_days = ?3
                   AND blob_sha256 != '' AND factor_id IN ({placeholders})"
            );
            let mut fp_stmt = conn.prepare(&fp_sql)?;
            let mut fp_rows = fp_stmt.query(rusqlite::params_from_iter(
                [
                    &fp_config_hash as &dyn rusqlite::ToSql,
                    &(security_count as i64),
                    &(sample_days as i64),
                ]
                .into_iter()
                .chain(chunk.iter().map(|id| id as &dyn rusqlite::ToSql)),
            ))?;
            while let Some(r) = fp_rows.next()? {
                fp_set.insert(r.get::<_, i64>(0)?);
            }
        }
        for chunk in ids.chunks(500) {
            let placeholders = vec!["?"; chunk.len()].join(", ");
            let sql = format!(
                "SELECT e.*, f.expr_hash
                 FROM factor_evals e
                 JOIN factors f ON f.id = e.factor_id
                 WHERE e.eval_config_hash = ?1 AND e.factor_id IN ({placeholders}) {monthly}"
            );
            let mut stmt = conn.prepare(&sql)?;
            let mut rows = stmt.query(rusqlite::params_from_iter(
                std::iter::once(&eval_config_hash as &dyn rusqlite::ToSql)
                    .chain(chunk.iter().map(|id| id as &dyn rusqlite::ToSql)),
            ))?;
            while let Some(r) = rows.next()? {
                let (factor_id, eval_id, report) = reconstruct_cn_a_report(r)?;
                out.insert(
                    factor_id,
                    ArenaImportCachedCnAEval {
                        eval_id,
                        report,
                        has_fingerprint: fp_set.contains(&factor_id),
                    },
                );
            }
        }
        Ok(out)
    }

    pub fn load_crypto_import_cache(
        &self,
        arena: &MiningArenaRecord,
        ids: &[i64],
    ) -> Result<HashMap<i64, ArenaImportCachedCryptoEval>> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(HashMap::new());
        };
        let mut out = HashMap::new();
        let ic_h = i64::from(arena.ic_horizon);
        let min_list = i64::from(arena.min_list_days);
        let fee = qsuite_factor_types::eval::normalize_fee_bps(arena.fee_bps);
        for chunk in ids.chunks(500) {
            let placeholders = vec!["?"; chunk.len()].join(", ");
            let sql = format!(
                "SELECT factor_id, id, ts_metrics_json
                 FROM factor_evals
                 WHERE market = 'crypto' AND bar_interval = ?1 AND universe = ?2 AND benchmark = ?3
                   AND neutralize = ?4 AND exec_price = ?5 AND ABS(fee_bps - ?6) <= 1e-12
                   AND min_list_days = ?7 AND ic_horizon = ?8
                   AND start_date = ?9 AND end_date = ?10
                   AND param_overrides_json = '{{}}'
                   AND ts_metrics_json IS NOT NULL
                   AND factor_id IN ({placeholders})
                 ORDER BY evaluated_at DESC, id DESC"
            );
            let mut stmt = conn.prepare(&sql)?;
            let mut rows = stmt.query(rusqlite::params_from_iter(
                [
                    &arena.bar_interval as &dyn rusqlite::ToSql,
                    &arena.universe,
                    &arena.benchmark,
                    &arena.neutralize,
                    &arena.exec_price,
                    &fee,
                    &min_list,
                    &ic_h,
                    &arena.start_date,
                    &arena.end_date,
                ]
                .into_iter()
                .chain(chunk.iter().map(|id| id as &dyn rusqlite::ToSql)),
            ))?;
            while let Some(r) = rows.next()? {
                let factor_id: i64 = r.get(0)?;
                if out.contains_key(&factor_id) {
                    continue;
                }
                let eval_id: i64 = r.get(1)?;
                let raw: String = r.get(2)?;
                if let Ok(report) = serde_json::from_str::<TimeSeriesEvalReport>(&raw) {
                    out.insert(factor_id, ArenaImportCachedCryptoEval { eval_id, report });
                }
            }
        }
        Ok(out)
    }

    pub fn archive_arena_import_cn_a_eval_and_fp(
        &self,
        run_id: i64,
        arena_id: i64,
        factor_id: i64,
        report: Option<&FactorEvalReport>,
        fingerprint: Option<&PreparedRawFingerprint<'_>>,
        is_cache_hit: bool,
    ) -> Result<Option<i64>> {
        self.write_tx(|tx| {
            let arena = mining_arenas::load_mining_arena(tx, arena_id)?;
            mining_arenas::require_active_arena(&arena)?;
            let eval_id = match report {
                Some(rep) => {
                    let factor = global_record(tx, factor_id)?;
                    Some(eval::archive_arena_eval_with_horizon_check(
                        tx, &arena, &factor, rep, true,
                    )?)
                }
                None => None,
            };
            if let Some(fp) = fingerprint {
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
            let stamp = now();
            if is_cache_hit {
                tx.execute(
                    "UPDATE mining_arena_import_runs
                        SET eval_cache_hit_count = eval_cache_hit_count + 1, updated_at = ?2
                      WHERE task_id = ?1",
                    params![run_id, stamp],
                )?;
                tx.execute(
                    "UPDATE mining_arena_import_items
                        SET eval_cache_hit = 1, eval_id = COALESCE(?3, eval_id), updated_at = ?4
                      WHERE run_id = ?1 AND factor_id = ?2",
                    params![run_id, factor_id, eval_id, stamp],
                )?;
            } else {
                tx.execute(
                    "UPDATE mining_arena_import_runs
                        SET evaluated_count = evaluated_count + 1, updated_at = ?2
                      WHERE task_id = ?1",
                    params![run_id, stamp],
                )?;
                tx.execute(
                    "UPDATE mining_arena_import_items
                        SET eval_id = COALESCE(?3, eval_id), updated_at = ?4
                      WHERE run_id = ?1 AND factor_id = ?2",
                    params![run_id, factor_id, eval_id, stamp],
                )?;
            }
            Ok(eval_id)
        })
    }

    pub fn record_arena_import_eval_cache_hit(
        &self,
        run_id: i64,
        factor_id: i64,
        eval_id: i64,
    ) -> Result<()> {
        self.write_tx(|tx| {
            let stamp = now();
            tx.execute(
                "UPDATE mining_arena_import_runs
                    SET eval_cache_hit_count = eval_cache_hit_count + 1, updated_at = ?2
                  WHERE task_id = ?1",
                params![run_id, stamp],
            )?;
            tx.execute(
                "UPDATE mining_arena_import_items
                    SET eval_cache_hit = 1, eval_id = ?3, updated_at = ?4
                  WHERE run_id = ?1 AND factor_id = ?2",
                params![run_id, factor_id, eval_id, stamp],
            )?;
            Ok(())
        })
    }

    pub fn archive_arena_import_crypto_eval(
        &self,
        run_id: i64,
        arena_id: i64,
        factor_id: i64,
        report: &TimeSeriesEvalReport,
    ) -> Result<i64> {
        self.write_tx(|tx| {
            let (_, eval_id) = Self::save_time_series_eval_in_arena_in(
                tx,
                arena_id,
                &factor_id.to_string(),
                report,
            )?;
            let stamp = now();
            tx.execute(
                "UPDATE mining_arena_import_runs
                    SET evaluated_count = evaluated_count + 1, updated_at = ?2
                  WHERE task_id = ?1",
                params![run_id, stamp],
            )?;
            tx.execute(
                "UPDATE mining_arena_import_items
                    SET eval_id = ?3, updated_at = ?4
                  WHERE run_id = ?1 AND factor_id = ?2",
                params![run_id, factor_id, eval_id, stamp],
            )?;
            Ok(eval_id)
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "records a non-accepted import outcome, metrics, counter, and optional arena rejection atomically"
    )]
    pub fn record_arena_import_non_accepted_item(
        &self,
        run_id: i64,
        arena_id: i64,
        factor_id: i64,
        outcome: ArenaImportOutcome,
        eval_id: Option<i64>,
        eval_cache_hit: bool,
        rank_ic_mean: Option<f64>,
        rank_ic_ann_ir: Option<f64>,
        conflict_factor_id: Option<i64>,
        max_abs_corr: Option<f64>,
        detail_json: Option<&str>,
        record_rejection: Option<(&qsuite_factor::CheckedFactor, ArenaRejectReason, u32)>,
    ) -> Result<()> {
        let counter_col = match outcome {
            ArenaImportOutcome::EvalFailed => "eval_failed_count",
            ArenaImportOutcome::QualityFailed => "quality_failed_count",
            ArenaImportOutcome::TooCorrelated => "corr_rejected_count",
            ArenaImportOutcome::FirewallBlocked => "firewall_blocked_count",
            ArenaImportOutcome::SkippedExisting => "skipped_existing_count",
            ArenaImportOutcome::Accepted | ArenaImportOutcome::Pending => {
                return Err(InvalidInput(format!(
                    "invalid non-accepted outcome {outcome}"
                )));
            }
        };
        self.write_tx(|tx| {
            update_item_and_counter_in(
                tx,
                run_id,
                factor_id,
                outcome,
                eval_id,
                eval_cache_hit,
                rank_ic_mean,
                rank_ic_ann_ir,
                conflict_factor_id,
                max_abs_corr,
                detail_json,
                counter_col,
            )?;
            if let Some((checked, reason, ic_horizon)) = record_rejection {
                let summary = detail_json.unwrap_or("{}");
                let _ = Self::save_rejected_candidate_for_horizon_in(
                    tx,
                    SaveArenaRejectionCmd {
                        arena_id,
                        job_id: None,
                        checked,
                        origin: ArenaRejectionOrigin::Import,
                        source_model: None,
                        hypothesis: None,
                        reason,
                        summary_json: summary,
                    },
                    Some(ic_horizon),
                )?;
            }
            Ok(())
        })
    }

    pub fn list_accepted_expr_ids_in_arena_for_horizon(
        &self,
        arena_id: i64,
        ic_horizon: u32,
    ) -> Result<BTreeSet<i64>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(BTreeSet::new());
        };
        let mut stmt = conn.prepare_cached(
            "SELECT af.factor_id
             FROM mining_arena_factors af
             JOIN factor_evals e ON e.id = af.eval_id
             JOIN factors f ON f.id = af.factor_id
             WHERE af.arena_id = ?1
               AND af.status = 'accepted'
               AND f.kind = 'expr'
               AND e.ic_horizon = ?2",
        )?;
        Ok(stmt
            .query_map(params![arena_id, i64::from(ic_horizon)], |r| r.get(0))?
            .collect::<rusqlite::Result<BTreeSet<_>>>()?)
    }

    pub fn load_arena_import_expr_tomls(&self, ids: &[i64]) -> Result<BTreeMap<i64, String>> {
        if ids.is_empty() {
            return Ok(BTreeMap::new());
        }
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(BTreeMap::new());
        };
        let mut out = BTreeMap::new();
        for chunk in ids.chunks(500) {
            let placeholders = vec!["?"; chunk.len()].join(", ");
            let sql = format!(
                "SELECT id, expr_toml FROM factors
                 WHERE id IN ({placeholders}) AND kind = 'expr' AND expr_toml IS NOT NULL"
            );
            let mut stmt = conn.prepare(&sql)?;
            let mut rows = stmt.query(rusqlite::params_from_iter(chunk.iter()))?;
            while let Some(r) = rows.next()? {
                out.insert(r.get(0)?, r.get(1)?);
            }
        }
        Ok(out)
    }

    pub fn complete_arena_import_run(&self, run_id: i64) -> Result<ArenaImportRunRecord> {
        self.write_tx(|tx| {
            let task = TaskStore::get_task_in(tx, run_id)?
                .ok_or_else(|| NotFound(format!("arena import run #{run_id}")))?;
            let stamp = now();
            if task.status == TaskStatus::Cancelling {
                TaskStore::transition_task_state_in(
                    tx,
                    run_id,
                    task.state_version,
                    TaskStatus::Cancelled,
                    &stamp,
                )?;
                tx.execute(
                    "UPDATE tasks SET stage = 'cancelled', updated_at = ?2 WHERE task_id = ?1",
                    params![run_id, stamp],
                )?;
                return run_by_id(tx, run_id);
            }
            if task.status == TaskStatus::Running {
                TaskStore::transition_task_state_in(
                    tx,
                    run_id,
                    task.state_version,
                    TaskStatus::Completed,
                    &stamp,
                )?;
                tx.execute(
                    "UPDATE tasks SET stage = 'completed', updated_at = ?2 WHERE task_id = ?1",
                    params![run_id, stamp],
                )?;
            }
            let run = run_by_id(tx, run_id)?;
            let report = serde_json::json!({
                "arena_id": run.arena_id,
                "ic_horizon": run.ic_horizon,
                "total_candidates": run.total_candidates,
                "firewall_blocked_count": run.firewall_blocked_count,
                "skipped_existing_count": run.skipped_existing_count,
                "eval_cache_hit_count": run.eval_cache_hit_count,
                "evaluated_count": run.evaluated_count,
                "eval_failed_count": run.eval_failed_count,
                "quality_failed_count": run.quality_failed_count,
                "corr_rejected_count": run.corr_rejected_count,
                "accepted_count": run.accepted_count,
            })
            .to_string();
            tx.execute(
                "UPDATE mining_arena_import_runs
                    SET report_json = ?2, is_active = 0, updated_at = ?3
                  WHERE task_id = ?1",
                params![run_id, report, stamp],
            )?;
            clear_task_resource_waits_if_present_in(tx, run_id)?;
            run_by_id(tx, run_id)
        })
    }

    pub fn finalize_cancelling_arena_import_run(
        &self,
        run_id: i64,
    ) -> Result<ArenaImportRunRecord> {
        self.write_tx(|tx| {
            let task = TaskStore::get_task_in(tx, run_id)?
                .ok_or_else(|| NotFound(format!("arena import run #{run_id}")))?;
            let stamp = now();
            if task.status == TaskStatus::Cancelling {
                TaskStore::transition_task_state_in(
                    tx,
                    run_id,
                    task.state_version,
                    TaskStatus::Cancelled,
                    &stamp,
                )?;
                tx.execute(
                    "UPDATE tasks SET stage = 'cancelled', updated_at = ?2 WHERE task_id = ?1",
                    params![run_id, stamp],
                )?;
                tx.execute(
                    "UPDATE mining_arena_import_runs SET is_active = 0, updated_at = ?2 WHERE task_id = ?1",
                    params![run_id, stamp],
                )?;
                clear_task_resource_waits_if_present_in(tx, run_id)?;
            }
            run_by_id(tx, run_id)
        })
    }

    pub fn record_arena_import_run_failure(
        &self,
        run_id: i64,
        message: &str,
    ) -> Result<ArenaImportRunRecord> {
        self.write_tx(|tx| {
            let task = TaskStore::get_task_in(tx, run_id)?
                .ok_or_else(|| NotFound(format!("arena import run #{run_id}")))?;
            let stamp = now();
            if task.status == TaskStatus::Cancelling {
                TaskStore::transition_task_state_in(
                    tx,
                    run_id,
                    task.state_version,
                    TaskStatus::Cancelled,
                    &stamp,
                )?;
                tx.execute(
                    "UPDATE tasks SET stage = 'cancelled', updated_at = ?2 WHERE task_id = ?1",
                    params![run_id, stamp],
                )?;
            } else if matches!(task.status, TaskStatus::Queued | TaskStatus::Running) {
                TaskStore::transition_task_state_in(
                    tx,
                    run_id,
                    task.state_version,
                    TaskStatus::Failed,
                    &stamp,
                )?;
                tx.execute(
                    "UPDATE tasks SET stage = 'failed', error_message = ?2, updated_at = ?3
                      WHERE task_id = ?1",
                    params![run_id, message, stamp],
                )?;
            }
            tx.execute(
                "UPDATE mining_arena_import_runs SET is_active = 0, updated_at = ?2 WHERE task_id = ?1",
                params![run_id, stamp],
            )?;
            clear_task_resource_waits_if_present_in(tx, run_id)?;
            run_by_id(tx, run_id)
        })
    }
}
