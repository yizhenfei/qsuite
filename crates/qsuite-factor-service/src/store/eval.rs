use super::*;
use qsuite_factor_types::eval::FactorEvalReport;

// Keep each archive column beside its report value. The same column list drives
// both the insert and the update, so refreshing a report replaces every field.
macro_rules! archive {
    ($tx:expr, $id:expr, $hash:expr, $($column:ident => $value:expr),+ $(,)?) => {{
        let columns = [$(stringify!($column)),+];
        let placeholders = vec!["?"; columns.len()];
        let excluded = [$(concat!("excluded.", stringify!($column))),+];
        let sql = format!("INSERT INTO factor_evals (factor_id,eval_config_hash,{cols}) VALUES (?,?,{})
                           ON CONFLICT(factor_id,eval_config_hash) DO UPDATE SET ({cols})=({}) RETURNING id",
                           placeholders.join(","), excluded.join(","), cols=columns.join(","));
        $tx.query_row(&sql, params![$id,$hash,$($value),+], |r| r.get::<_,i64>(0))
    }};
}

/// SQL expression for default net Top-5% annualized excess return matching
/// `effective_round_trip_cost_bps(e.fee_bps, None)`:
/// - `e.fee_bps > 0`: head excess is already net of fees, so extra cost is `0.0`.
/// - `e.fee_bps == 0` (or `NULL`): head excess is gross, so apply `DEFAULT_ROUND_TRIP_COST_BPS` (35 bps).
pub(super) fn net_top5_excess_sql_expr(horizon_days: usize) -> String {
    debug_assert!(matches!(horizon_days, 5 | 10));
    format!(
        "(json_extract(e.detail_json, '$.research.top5_ann_excess_{horizon_days}d') \
         - json_extract(e.detail_json, '$.research.top5_one_sided_turnover_{horizon_days}d') \
         * (242.0 / {horizon_days}.0) \
         * ((CASE WHEN COALESCE(e.fee_bps, 0.0) > 0.0 THEN 0.0 ELSE {DEFAULT_ROUND_TRIP_COST_BPS} END) / 10000.0))"
    )
}

const FACTOR_LIST_FILTERS: &str = r"
    FROM study_factors sf JOIN factors f ON f.id=sf.factor_id
    LEFT JOIN factor_evals e ON e.id=(
        SELECT a.eval_id FROM study_segment_evals a JOIN factor_evals v ON v.id=a.eval_id
        WHERE a.study_id=sf.study_id AND a.factor_id=f.id AND a.segment_seq<=?8
          AND (?9 IS NULL OR a.segment_seq=?9) AND (?10 IS NULL OR v.end_date<=?10)
          AND (?1 IS NULL OR v.universe=?1)
        ORDER BY a.segment_seq DESC LIMIT 1)
    WHERE sf.study_id=?7 AND (?1 IS NULL OR e.id IS NOT NULL) AND (?2 IS NULL OR sf.status=?2)
        AND (?3 IS NULL OR f.source=?3) AND (?4 IS NULL OR f.created_at>=?4)
        AND (?5 IS NULL OR f.kind=?5)
        AND (?6 IS NULL OR CAST(f.id AS TEXT) LIKE ?6 ESCAPE '\'
            OR coalesce(f.name, '') LIKE ?6 ESCAPE '\'
            OR coalesce(f.description, '') LIKE ?6 ESCAPE '\'
            OR lower(coalesce(f.source_model, '')) LIKE ?6 ESCAPE '\'
            OR f.expr_toml LIKE ?6 ESCAPE '\')
";

struct FactorDetailParts<E> {
    curation: Option<FactorCurationRecord>,
    factor: FactorRecord,
    parents: Vec<RelatedFactorSummary>,
    children: Vec<RelatedFactorSummary>,
    evals: Vec<E>,
    segment_history: Vec<FactorSegmentEval>,
    gru_spec: Option<FactorGruSpec>,
    input_issue: Option<CombineInputIssue>,
    lgbm_spec: Option<LgbmFactorSpec>,
    arena_memberships: Vec<FactorArenaMembership>,
}

struct NormalizedFactorFilters {
    exclude_sources: Vec<FactorSource>,
    field_groups: Vec<FieldGroup>,
}

fn normalize_factor_filters(query: &ListFactorsQuery) -> Result<NormalizedFactorFilters> {
    let mut exclude_sources = Vec::with_capacity(query.exclude_sources.len());
    for &src in &query.exclude_sources {
        if !exclude_sources.contains(&src) {
            exclude_sources.push(src);
        }
    }
    if let Some(src) = query.source
        && exclude_sources.contains(&src)
    {
        return Err(FactorServiceError::InvalidInput(
            "source and exclude_sources cannot overlap".into(),
        ));
    }
    let mut field_groups = Vec::with_capacity(query.field_groups.len());
    for &fg in &query.field_groups {
        if !field_groups.contains(&fg) {
            field_groups.push(fg);
        }
    }
    Ok(NormalizedFactorFilters {
        exclude_sources,
        field_groups,
    })
}

fn push_factor_metadata_filters(
    conditions: &mut String,
    values: &mut Vec<rusqlite::types::Value>,
    max_discovery_end_date: Option<qsuite_core::TradeDate>,
    filters: &NormalizedFactorFilters,
) {
    if let Some(cutoff) = max_discovery_end_date {
        conditions.push_str(" AND f.discovery_end_date IS NOT NULL AND f.discovery_end_date <= ?");
        values.push(rusqlite::types::Value::Text(cutoff.to_string()));
    }
    if !filters.exclude_sources.is_empty() {
        let placeholders = vec!["?"; filters.exclude_sources.len()].join(",");
        conditions.push_str(&format!(" AND f.source NOT IN ({placeholders})"));
        for src in &filters.exclude_sources {
            values.push(rusqlite::types::Value::Text(src.to_string()));
        }
    }
    if !filters.field_groups.is_empty() {
        let placeholders = vec!["?"; filters.field_groups.len()].join(",");
        conditions.push_str(&format!(
            " AND f.field_groups_json IS NOT NULL AND EXISTS (SELECT 1 FROM json_each(f.field_groups_json) WHERE value IN ({placeholders}))"
        ));
        for fg in &filters.field_groups {
            values.push(rusqlite::types::Value::Text(fg.as_str().to_owned()));
        }
    }
}

fn arena_ids_for_factor(conn: &Connection, factor_id: i64) -> Result<Vec<i64>> {
    let mut stmt = conn.prepare_cached(
        "SELECT arena_id FROM mining_arena_factors WHERE factor_id=?1 ORDER BY arena_id",
    )?;
    Ok(stmt
        .query_map([factor_id], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

fn arena_memberships_for_factor(
    conn: &Connection,
    factor_id: i64,
) -> Result<Vec<FactorArenaMembership>> {
    let mut stmt = conn.prepare_cached(
        "SELECT rf.arena_id, mr.name, mr.market, mr.start_date, mr.end_date,
                rf.status, rf.origin, rf.eval_id
         FROM mining_arena_factors rf
         JOIN mining_arenas mr ON mr.id = rf.arena_id
         WHERE rf.factor_id = ?1
         ORDER BY rf.arena_id DESC",
    )?;
    let mut rows = stmt.query([factor_id])?;
    let mut out = Vec::new();
    while let Some(r) = rows.next()? {
        out.push(FactorArenaMembership {
            arena_id: r.get(0)?,
            arena_name: r.get(1)?,
            market: r.get(2)?,
            start_date: r.get(3)?,
            end_date: r.get(4)?,
            status: parse_stored(r.get(5)?)?,
            origin: parse_stored(r.get(6)?)?,
            eval_id: r.get(7)?,
        });
    }
    Ok(out)
}

fn check_mining_arena_window(range: &MiningArenaRecord, start: &str, end: &str) -> Result<()> {
    if start < range.start_date.as_str() {
        return Err(FactorServiceError::InvalidInput(format!(
            "evaluation start {start} precedes mining range {:?} start {}",
            range.name, range.start_date
        )));
    }
    if end < start {
        return Err(FactorServiceError::InvalidInput(format!(
            "evaluation end {end} precedes start {start}"
        )));
    }
    if end > range.end_date.as_str() {
        return Err(FactorServiceError::InvalidInput(format!(
            "evaluation end {end} exceeds mining range {:?} end {}",
            range.name, range.end_date
        )));
    }
    Ok(())
}

fn backfill_matches_source(source: &FactorEvalSummary, report: &FactorEvalReport) -> bool {
    let c = &report.config;
    c.data_latest_date.to_string() == source.data_latest_date
        && c.start_date.to_string() == source.start_date
        && c.end_date.to_string() == source.end_date
        && c.universe == source.universe
        && c.benchmark == source.benchmark
        && i64::from(c.min_list_days) == source.min_list_days
        && c.neutralize.to_string() == source.neutralize
        && c.exec_price.to_string() == source.exec_price
        && f64_bits(c.truncation.abs()) == f64_bits(source.truncation.abs())
        && i64::try_from(c.decay).ok() == Some(source.decay)
        && f64_bits(c.booksize) == f64_bits(source.booksize)
        && i64::try_from(c.ic_horizon).ok() == Some(source.ic_horizon)
        && c.quantiles == source.top_bottom_spread_ann.is_some()
        && report.param_overrides_json == source.param_overrides_json
}

const MISSING_RESEARCH_SQL_PREDICATE: &str = "(
    json_extract(e.detail_json, '$.research') IS NULL
    OR json_type(e.detail_json, '$.research.top5_ir_10d') IS NULL
    OR json_type(e.detail_json, '$.research.rank_ic_20d') IS NULL
)";

impl FactorService {
    pub fn holdout_locked_eval_settings(
        &self,
        study_id: i64,
        factor_id: i64,
        segment_seq: i32,
    ) -> Result<Option<HoldoutLockedEvalSettings>> {
        let Some(mut conn) = self.open_ro_if_exists()? else {
            return Ok(None);
        };
        let tx = conn.transaction()?;
        let study = load_study(&tx, Some(study_id))?;
        if study.phase_segment_seq(PhaseKind::HoldoutAudit) != Some(segment_seq) {
            return Ok(None);
        }
        load_holdout_locked_settings(&tx, study.id, factor_id, segment_seq).map(Some)
    }

    pub fn backfill_source(
        &self,
        study_id: i64,
        seq: i32,
        factor_id: i64,
        target: &BackfillTarget,
    ) -> Result<FactorEvalSummary> {
        let mut db = self
            .open_ro_if_exists()?
            .ok_or_else(|| FactorServiceError::NotFound("study".into()))?;
        let tx = db.transaction()?;
        let study = load_study(&tx, Some(study_id))?;
        if study.status != StudyStatus::Active || study.current_segment_seq != seq {
            return Err(FactorServiceError::StudyBoundaryViolation(
                "backfill requires the current writable segment".into(),
            ));
        }
        let study_fee_bps = qsuite_factor_types::eval::normalize_fee_bps(study.fee_bps);
        let sql = format!(
            "SELECT e.* FROM study_segment_evals a JOIN factor_evals e ON e.id=a.eval_id AND e.factor_id=a.factor_id
             WHERE a.study_id=?1 AND a.segment_seq=?2 AND a.factor_id=?3 AND e.id=?4
             AND e.eval_config_hash=?5 AND e.evaluated_at=?6
             AND (COALESCE(e.fee_bps, 0.0) != ?7 OR {MISSING_RESEARCH_SQL_PREDICATE})"
        );
        let eval = tx
            .query_row(
                &sql,
                params![
                    study_id,
                    seq,
                    factor_id,
                    target.eval_id,
                    target.eval_config_hash,
                    target.evaluated_at,
                    study_fee_bps,
                ],
                FactorEvalSummary::from_row,
            )
            .optional()?
            .ok_or_else(|| {
                FactorServiceError::InvalidInput("evaluation changed or already backfilled".into())
            })?;
        check_range(&study, seq, &eval.start_date, &eval.end_date)?;
        Ok(eval)
    }

    pub fn backfill_research_in(
        tx: &Transaction<'_>,
        study_id: i64,
        seq: i32,
        factor_id: i64,
        target: &BackfillTarget,
        report: &FactorEvalReport,
    ) -> Result<()> {
        let study = load_study(tx, Some(study_id))?;
        if study.status != StudyStatus::Active || study.current_segment_seq != seq {
            return Err(FactorServiceError::StudyBoundaryViolation(
                "backfill requires the current writable segment".into(),
            ));
        }
        check_range(
            &study,
            seq,
            &report.config.start_date.to_string(),
            &report.config.end_date.to_string(),
        )?;
        check_holdout_eval_contract(tx, &study, seq, factor_id, report)?;
        let factor = record(tx, study_id, factor_id)?;
        if factor.expr_hash != report.expr_hash {
            return Err(FactorServiceError::InvalidInput(
                "backfill source, configuration or market watermark changed".into(),
            ));
        }
        let metrics = report.research.as_ref().ok_or_else(|| {
            FactorServiceError::InvalidInput("worker did not return research metrics".into())
        })?;
        let source = tx
            .query_row(
                "SELECT e.* FROM study_segment_evals a JOIN factor_evals e ON e.id=a.eval_id AND e.factor_id=a.factor_id
                 WHERE a.study_id=?1 AND a.segment_seq=?2 AND a.factor_id=?3 AND e.id=?4
                   AND e.eval_config_hash=?5 AND e.evaluated_at=?6",
                params![
                    study_id,
                    seq,
                    factor_id,
                    target.eval_id,
                    target.eval_config_hash,
                    target.evaluated_at,
                ],
                FactorEvalSummary::from_row,
            )
            .optional()?
            .ok_or_else(|| {
                FactorServiceError::InvalidInput("evaluation changed or already backfilled".into())
            })?;
        let study_fee_bps = qsuite_factor_types::eval::normalize_fee_bps(study.fee_bps);
        let source_fee_bps = qsuite_factor_types::eval::normalize_fee_bps(source.fee_bps);
        if f64_bits(source_fee_bps) != f64_bits(study_fee_bps) {
            let report_fee_bps =
                qsuite_factor_types::eval::normalize_fee_bps(report.config.fee_bps);
            if f64_bits(report_fee_bps) != f64_bits(study_fee_bps) {
                return Err(FactorServiceError::InvalidInput(
                    "backfill report fee_bps does not match study".into(),
                ));
            }
            if !backfill_matches_source(&source, report) {
                return Err(FactorServiceError::InvalidInput(
                    "backfill source, configuration or market watermark changed".into(),
                ));
            }
            archive_eval(tx, &study, seq, &factor, report)?;
            return Ok(());
        }
        if target.eval_config_hash != report.eval_config_hash {
            return Err(FactorServiceError::InvalidInput(
                "backfill source, configuration or market watermark changed".into(),
            ));
        }
        let changed = tx.execute(
            "UPDATE factor_evals SET detail_json=json_set(detail_json, '$.research', json(?1))
             WHERE id=?2 AND factor_id=?3 AND eval_config_hash=?4 AND evaluated_at=?5
             AND data_latest_date=?6
             AND (
                 json_extract(detail_json, '$.research') IS NULL
                 OR json_type(detail_json, '$.research.top5_ir_10d') IS NULL
                 OR json_type(detail_json, '$.research.rank_ic_20d') IS NULL
             )
             AND EXISTS(SELECT 1 FROM study_segment_evals a WHERE a.study_id=?7 AND a.segment_seq=?8
                        AND a.factor_id=factor_evals.factor_id AND a.eval_id=factor_evals.id)",
            params![
                serde_json::to_string(metrics)?,
                target.eval_id,
                factor_id,
                target.eval_config_hash,
                target.evaluated_at,
                report.config.data_latest_date.to_string(),
                study_id,
                seq
            ],
        )?;
        if changed != 1 {
            return Err(FactorServiceError::InvalidInput(
                "evaluation changed or already backfilled".into(),
            ));
        }
        Ok(())
    }

    pub fn save_factor_eval(
        &self,
        target: &str,
        report: &FactorEvalReport,
    ) -> Result<(FactorRecord, i64)> {
        self.save_factor_eval_in_study(self.resolve_study(None)?.id, None, target, report)
    }
    pub fn save_factor_eval_in_study(
        &self,
        study_id: i64,
        segment_seq: Option<i32>,
        target: &str,
        report: &FactorEvalReport,
    ) -> Result<(FactorRecord, i64)> {
        self.require_database(target)?;
        self.write_tx(|tx| {
            Self::save_factor_eval_in_study_in(tx, study_id, segment_seq, target, report)
        })
    }

    pub fn save_factor_eval_in_study_in(
        tx: &Transaction<'_>,
        study_id: i64,
        segment_seq: Option<i32>,
        target: &str,
        report: &FactorEvalReport,
    ) -> Result<(FactorRecord, i64)> {
        let study = load_study(tx, Some(study_id))?;
        if study.status != StudyStatus::Active {
            return Err(FactorServiceError::StudyBoundaryViolation(format!(
                "study {} is {} and read-only",
                study.name, study.status
            )));
        }
        let start = report.config.start_date.to_string();
        let end = report.config.end_date.to_string();
        let seq = segment_seq.unwrap_or(study.current_segment_seq);
        if seq != study.current_segment_seq {
            return Err(FactorServiceError::StudyBoundaryViolation(format!(
                "segment {seq} is frozen or locked; current segment is {}",
                study.current_segment_seq
            )));
        }
        check_range(&study, seq, &start, &end)?;
        let id = resolve_in_market(tx, &study.market, target)?;
        let factor = match record(tx, study_id, id) {
            Ok(f) => f,
            Err(FactorServiceError::NotFound(_)) => {
                let (kind, source): (String, String) =
                    tx.query_row("SELECT kind,source FROM factors WHERE id=?", [id], |r| {
                        Ok((r.get(0)?, r.get(1)?))
                    })?;
                let kind = parse_stored(kind)?;
                require_phase(&study, production_phase_for_factor(tx, kind, id)?)?;
                let origin = match kind {
                    FactorKind::Lgbm | FactorKind::Linear => {
                        check_end(
                            &study,
                            study.current_segment_seq,
                            &lgbm::load_spec(tx, study.id, id)?.train_end_date,
                        )?;
                        StudyFactorOrigin::Combined
                    }
                    FactorKind::Gru => {
                        check_end(
                            &study,
                            study.current_segment_seq,
                            &gru::load_spec(tx, id)?.train_end_date,
                        )?;
                        if source == "gru" {
                            StudyFactorOrigin::Mined
                        } else {
                            StudyFactorOrigin::Manual
                        }
                    }
                    FactorKind::Expr if source == "llm" => StudyFactorOrigin::Mined,
                    FactorKind::Expr => StudyFactorOrigin::Manual,
                };
                attach(tx, study_id, id, origin)?;
                record(tx, study_id, id)?
            }
            Err(e) => return Err(e),
        };
        let eval_id = archive_eval(tx, &study, seq, &factor, report)?;
        let factor = record(tx, study_id, id)?;

        Ok((factor, eval_id))
    }

    pub fn save_time_series_eval_in_study(
        &self,
        study_id: i64,
        segment_seq: Option<i32>,
        target: &str,
        report: &qsuite_factor_types::eval::TimeSeriesEvalReport,
    ) -> Result<(FactorRecord, i64)> {
        self.require_database(target)?;
        self.write_tx(|tx| {
            Self::save_time_series_eval_in_study_in(tx, study_id, segment_seq, target, report)
        })
    }

    pub fn save_time_series_eval_in_study_in(
        tx: &Transaction<'_>,
        study_id: i64,
        segment_seq: Option<i32>,
        target: &str,
        report: &qsuite_factor_types::eval::TimeSeriesEvalReport,
    ) -> Result<(FactorRecord, i64)> {
        let study = load_study(tx, Some(study_id))?;
        if study.market != "crypto" {
            return Err(FactorServiceError::InvalidInput(format!(
                "study {} is market {:?}, not crypto",
                study.name, study.market
            )));
        }
        if study.status != StudyStatus::Active {
            return Err(FactorServiceError::StudyBoundaryViolation(format!(
                "study {} is {} and read-only",
                study.name, study.status
            )));
        }
        if report.start_time_ms > report.end_time_ms {
            return Err(FactorServiceError::InvalidInput(format!(
                "evaluation end_time_ms {} precedes start_time_ms {}",
                report.end_time_ms, report.start_time_ms
            )));
        }
        let fmt_ms = |ms: i64| -> Result<String> {
            chrono::DateTime::from_timestamp_millis(ms)
                .map(|dt| dt.format("%Y-%m-%d").to_string())
                .ok_or_else(|| FactorServiceError::InvalidInput(format!("invalid epoch ms {ms}")))
        };
        let start = fmt_ms(report.start_time_ms)?;
        let end = fmt_ms(report.end_time_ms)?;
        let cutoff = fmt_ms(report.data_cutoff_time_ms)?;
        let seq = segment_seq.unwrap_or(study.current_segment_seq);
        if seq != study.current_segment_seq {
            return Err(FactorServiceError::StudyBoundaryViolation(format!(
                "segment {seq} is frozen or locked; current segment is {}",
                study.current_segment_seq
            )));
        }
        check_range(&study, seq, &start, &end)?;
        let id = resolve_in_market(tx, &study.market, target)?;
        let factor = match record(tx, study_id, id) {
            Ok(f) => f,
            Err(FactorServiceError::NotFound(_)) => {
                let (kind, source): (String, String) =
                    tx.query_row("SELECT kind,source FROM factors WHERE id=?", [id], |r| {
                        Ok((r.get(0)?, r.get(1)?))
                    })?;
                let kind = parse_stored(kind)?;
                require_phase(&study, production_phase_for_factor(tx, kind, id)?)?;
                let origin = match kind {
                    FactorKind::Lgbm | FactorKind::Linear => StudyFactorOrigin::Combined,
                    FactorKind::Gru if source == "gru" => StudyFactorOrigin::Mined,
                    FactorKind::Expr if source == "llm" => StudyFactorOrigin::Mined,
                    _ => StudyFactorOrigin::Manual,
                };
                attach(tx, study_id, id, origin)?;
                record(tx, study_id, id)?
            }
            Err(e) => return Err(e),
        };
        if factor.expr_hash != report.expr_hash {
            return Err(FactorServiceError::Storage(format!(
                "evaluation expression hash differs from factor #{id}"
            )));
        }
        let ts_json = serde_json::to_string(report)?;
        let m = &report.metrics;
        let detail = serde_json::to_string(&StoredEvalDetail {
            scope_coverage: None,
            research: Default::default(),
            yearly_breakdown: Vec::new(),
            monthly_breakdown: Vec::new(),
            quantiles: None,
        })?;
        let timestamp = now();
        let eval_id = archive!(tx, id, report.eval_config_hash,
            market => "crypto",
            bar_interval => report.interval.as_str(),
            fee_bps => report.fee_bps,
            ts_metrics_json => Some(ts_json),
            data_latest_date => cutoff,
            start_date => start,
            end_date => end,
            trading_days => m.days.round().max(0.0) as i64,
            universe => study.universe.as_str(),
            benchmark => study.benchmark.as_str(),
            min_list_days => 0i64,
            neutralize => "none",
            exec_price => study.exec_price.as_str(),
            truncation => 0.0f64,
            decay => 0i64,
            booksize => 1.0f64,
            ic_horizon => 1i64,
            param_overrides_json => "{}",
            ic_periods => 0i64,
            ic_mean => Option::<f64>::None,
            ic_std => Option::<f64>::None,
            ic_ir => Option::<f64>::None,
            ic_ann_ir => Option::<f64>::None,
            ic_t_stat => Option::<f64>::None,
            ic_win_rate => Option::<f64>::None,
            rank_ic_mean => Option::<f64>::None,
            rank_ic_std => Option::<f64>::None,
            rank_ic_ir => Option::<f64>::None,
            rank_ic_ann_ir => Option::<f64>::None,
            rank_ic_t_stat => Option::<f64>::None,
            rank_ic_win_rate => Option::<f64>::None,
            excess_pnl => m.excess_vs_hodl,
            total_excess_return => m.total_net_return,
            ann_excess_return => m.ann_net_return,
            ann_raw_return => m.ann_net_return,
            ann_excess_vol => Option::<f64>::None,
            ir => m.net_sharpe.unwrap_or(0.0),
            max_drawdown => m.max_drawdown,
            max_dd_days => m.max_dd_duration_days.round().max(0.0) as i64,
            calmar => m.net_calmar.unwrap_or(0.0),
            win_days_ratio => m.positive_subperiod_ratio,
            fitness => m.net_sharpe,
            avg_long_count => m.active_exposure_ratio,
            avg_pool_count => report.instruments.len() as f64,
            one_sided_turnover => Some(m.daily_turnover),
            two_sided_turnover => Some(m.daily_turnover),
            margin_bps => m.net_bps_per_turnover,
            limit_up_blocked_count => 0i64,
            limit_up_blocked_ratio => 0.0f64,
            limit_down_blocked_count => 0i64,
            suspended_blocked_count => 0i64,
            monotonicity_corr => Option::<f64>::None,
            top_bottom_spread_ann => Option::<f64>::None,
            detail_json => detail,
            evaluated_at => timestamp,
        )?;
        tx.execute(
            "INSERT INTO study_segment_evals(study_id,factor_id,segment_seq,eval_id)
                 VALUES(?,?,?,?)
                 ON CONFLICT(study_id,factor_id,segment_seq) DO UPDATE
                 SET eval_id=excluded.eval_id",
            params![study.id, id, seq, eval_id],
        )?;
        if factor.status == FactorStatus::Draft
            && study.is_phase_active(production_phase_for_factor(tx, factor.kind, id)?)
        {
            tx.execute(
                "UPDATE study_factors SET status='evaluated',updated_at=?
                 WHERE study_id=? AND factor_id=?",
                params![now(), study.id, id],
            )?;
        }
        let factor = record(tx, study_id, id)?;
        Ok((factor, eval_id))
    }
    pub fn list_factors(&self, query: &ListFactorsQuery) -> Result<Vec<FactorListItem>> {
        Ok(self.read_factor_page(query, false)?.items)
    }

    pub fn list_factors_page(&self, query: &ListFactorsQuery) -> Result<FactorPage> {
        self.read_factor_page(query, true)
    }

    fn read_factor_page(
        &self,
        query: &ListFactorsQuery,
        include_metadata: bool,
    ) -> Result<FactorPage> {
        query
            .cne5
            .validate(query.sort.requires_cne5())
            .map_err(|e| FactorServiceError::InvalidInput(e.into()))?;
        if query.uses_cne5() && query.study_id.is_none() {
            return Err(FactorServiceError::InvalidInput(
                "CNE5 screening requires a stock study".into(),
            ));
        }
        query.research.validate()?;
        let meta_filters = normalize_factor_filters(query)?;
        let (effective_kinds, single_kind) = resolve_effective_kinds(query)?;
        if query.signal_role.is_some() && query.study_id.is_none() {
            return Err(FactorServiceError::InvalidInput(
                "signal_role filter requires study_id".into(),
            ));
        }
        if query.job_id.is_some() || query.proposal_id.is_some() {
            return Err(FactorServiceError::InvalidInput(
                "proposal_id and job_id filters cannot be used with study_id".into(),
            ));
        }
        let since = query.since.as_deref().map(normalize_since).transpose()?;
        let Some(mut conn) = self.open_ro_if_exists()? else {
            return Ok(FactorPage::default());
        };
        let tx = conn.transaction()?;
        if query.study_id.is_none()
            && !tx.query_row("SELECT EXISTS(SELECT 1 FROM studies)", [], |r| {
                r.get::<_, bool>(0)
            })?
        {
            return Ok(FactorPage::default());
        }
        let study = load_study(&tx, query.study_id)?;
        let segment = query
            .segment_seq
            .or_else(|| query.uses_cne5().then_some(study.current_segment_seq));
        if let Some(seq) = segment {
            check_seq(&study, seq)?;
        }
        let max_end = study.current_segment().and_then(|s| s.end_date.as_deref());
        let direction = match query.order.unwrap_or(match query.sort {
            FactorSortField::Id => FactorSortOrder::Asc,
            _ => FactorSortOrder::Desc,
        }) {
            FactorSortOrder::Asc => "ASC",
            FactorSortOrder::Desc => "DESC",
        };
        let mut conditions = FACTOR_LIST_FILTERS.to_owned();
        let mut values = Vec::new();
        if effective_kinds.len() > 1 {
            let placeholders = vec!["?"; effective_kinds.len()].join(",");
            conditions.push_str(&format!(" AND f.kind IN ({placeholders})"));
            for k in &effective_kinds {
                values.push(rusqlite::types::Value::Text(k.to_string()));
            }
        }
        if let Some(role) = query.signal_role {
            conditions.push_str(signal_role_sql_clause(role));
        }
        push_factor_metadata_filters(
            &mut conditions,
            &mut values,
            query.max_discovery_end_date,
            &meta_filters,
        );
        if let Some(after) = query.missing_research_after {
            if after < 0
                || query.segment_seq != Some(study.current_segment_seq)
                || study.status != StudyStatus::Active
            {
                return Err(FactorServiceError::InvalidInput(
                    "backfill requires a nonnegative cursor and current writable segment".into(),
                ));
            }
            let study_fee_bps = qsuite_factor_types::eval::normalize_fee_bps(study.fee_bps);
            conditions.push_str(&format!(
                " AND f.id > ? AND e.id IS NOT NULL AND (COALESCE(e.fee_bps, 0.0) != ? OR {MISSING_RESEARCH_SQL_PREDICATE})"
            ));
            values.push(rusqlite::types::Value::Integer(after));
            values.push(rusqlite::types::Value::Real(study_fee_bps));
        }
        for bound in query.research.bounds(&Default::default(), None) {
            let mut field = if bound.field == "margin_bps" {
                "e.margin_bps".to_owned()
            } else {
                format!("json_extract(e.detail_json, '$.research.{}')", bound.field)
            };
            if bound.absolute {
                field = format!("abs({field})");
            }
            let op = if bound.upper { "<=" } else { ">=" };
            conditions.push_str(&format!(" AND {field} {op} ?"));
            values.push(rusqlite::types::Value::Real(bound.limit));
        }
        let order = match query.sort {
            field if field.requires_cne5() => "f.id".to_owned(),
            FactorSortField::Id => format!("f.id {direction}"),
            FactorSortField::Ir => format!("e.ir {direction} NULLS LAST, f.id"),
            FactorSortField::Fitness => format!("e.fitness {direction} NULLS LAST, f.id"),
            FactorSortField::RankIcIr => format!("e.rank_ic_ir {direction} NULLS LAST, f.id"),
            FactorSortField::AnnExcessReturn => {
                format!("e.ann_excess_return {direction} NULLS LAST, f.id")
            }
            FactorSortField::MaxDrawdown => {
                format!("e.max_drawdown {direction} NULLS LAST, f.id")
            }
            FactorSortField::TwoSidedTurnover => {
                format!("e.two_sided_turnover {direction} NULLS LAST, f.id")
            }
            FactorSortField::NetTop5Excess5d => format!(
                "{} {direction} NULLS LAST, f.id",
                net_top5_excess_sql_expr(5)
            ),
            FactorSortField::NetTop5Excess10d => format!(
                "{} {direction} NULLS LAST, f.id",
                net_top5_excess_sql_expr(10)
            ),
            FactorSortField::CreatedAt => format!("f.created_at {direction}, f.id {direction}"),
            FactorSortField::UpdatedAt => format!("f.updated_at {direction}, f.id {direction}"),
            field => format!(
                "json_extract(e.detail_json, '$.research.{field}') {direction} NULLS LAST, f.id"
            ),
        };
        let filters: [&dyn rusqlite::ToSql; 10] = [
            &query.universe,
            &query.status.map(|status| status.to_string()),
            &query.source.map(|source| source.to_string()),
            &since,
            &single_kind.map(|kind| kind.to_string()),
            &query.query.as_deref().and_then(like_pattern),
            &study.id,
            &study.current_segment_seq,
            &segment,
            &max_end,
        ];
        let mut page = FactorPage::default();
        let mut offset = i64::try_from(query.offset).unwrap_or(i64::MAX);
        let limit = i64::try_from(query.limit).unwrap_or(i64::MAX);
        let mut projected = None;
        let mut page_order = order.clone();
        if query.uses_cne5() {
            cne5::screening::validate(&study, &query.cne5, query.sort.requires_cne5())?;
            let mut ids = tx
                .prepare(&format!("SELECT f.id {conditions} ORDER BY {order}"))?
                .query_map(
                    rusqlite::params_from_iter(
                        filters
                            .into_iter()
                            .chain(values.iter().map(|v| v as &dyn rusqlite::ToSql)),
                    ),
                    |r| r.get::<_, i64>(0),
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let kind = query.cne5.effective_ret_kind();
            let metrics = cne5::screening::load(
                &tx,
                &study,
                segment.unwrap_or(study.current_segment_seq),
                kind,
                self.cne5_window.as_ref(),
                &ids,
            )?;
            let candidate_count = ids.len();
            let mut invalid_count = 0;
            ids.retain(|id| {
                let m = metrics.get(id);
                if !query.cne5.available(m, false)
                    || (query.sort.requires_cne5()
                        && m.and_then(|m| query.sort.cne5_value(m)).is_none())
                {
                    invalid_count += 1;
                    return false;
                }
                query.cne5.matches(m, false)
            });
            if query.sort.requires_cne5() {
                let score = |id: &i64| metrics.get(id).and_then(|m| query.sort.cne5_value(m));
                ids.sort_unstable_by(|a, b| {
                    let cmp = score(a)
                        .partial_cmp(&score(b))
                        .unwrap_or(std::cmp::Ordering::Equal);
                    (if direction == "ASC" {
                        cmp
                    } else {
                        cmp.reverse()
                    })
                    .then(a.cmp(b))
                });
            }
            page.total = ids.len();
            page.cne5_coverage = Some(Cne5Coverage {
                ret_kind: kind,
                candidate_count,
                evaluated_count: candidate_count,
                missing_count: 0,
                invalid_count,
            });
            let visible = &ids[query.offset.min(ids.len())
                ..ids.len().min(query.offset.saturating_add(query.limit))];
            // Hydrate only the selected page, retaining the order computed above.
            let arg = filters.len() + values.len() + 1;
            conditions.push_str(&format!(
                " AND f.id IN (SELECT value FROM json_each(?{arg}))"
            ));
            page_order = format!("(SELECT key FROM json_each(?{arg}) WHERE value=f.id)");
            values.push(rusqlite::types::Value::Text(serde_json::to_string(
                visible,
            )?));
            offset = 0;
            projected = Some(metrics);
        }
        let sql = format!(
            "SELECT f.id AS listed_id,e.* {conditions} ORDER BY {page_order} LIMIT ? OFFSET ?"
        );
        let bindings = || {
            filters
                .into_iter()
                .chain(values.iter().map(|v| v as &dyn rusqlite::ToSql))
        };
        let mut stmt = tx.prepare(&sql)?;
        let mut rows = stmt.query(rusqlite::params_from_iter(
            bindings().chain([&limit as &dyn rusqlite::ToSql, &offset]),
        ))?;
        while let Some(row) = rows.next()? {
            let listed_id: i64 = row.get("listed_id")?;
            let eval = row
                .get::<_, Option<i64>>("id")?
                .map(|_| FactorEvalSummary::from_row(row))
                .transpose()?;
            page.items.push(FactorListItem {
                cne5: projected.as_ref().and_then(|m| m.get(&listed_id).copied()),
                factor: record(&tx, study.id, listed_id)?,
                segment_history: segment_evals(&tx, &study, listed_id)?,
                curation: curation::lookup(&tx, listed_id)?,
                market: study.market.clone(),
                arena_ids: arena_ids_for_factor(&tx, listed_id)?,
                job_id: None,
                proposal_id: None,
                eval,
            });
        }
        if include_metadata {
            if !query.uses_cne5() {
                page.total = tx.query_row(
                    &format!("SELECT count(*) {conditions}"),
                    rusqlite::params_from_iter(bindings()),
                    |row| row.get(0),
                )?;
            }
            page.universes = tx
                .prepare(
                    "SELECT DISTINCT e.universe
             FROM study_segment_evals a
             JOIN factor_evals e ON e.id=a.eval_id
             WHERE a.study_id=?1 AND a.segment_seq<=?2
             AND (?3 IS NULL OR e.end_date<=?3)
             ORDER BY e.universe",
                )?
                .query_map(
                    params![study.id, study.current_segment_seq, max_end],
                    |row| row.get(0),
                )?
                .collect::<rusqlite::Result<_>>()?;
            page.status_counts = status_counts(&tx, study.id, &effective_kinds, query.signal_role)?;
        }
        Ok(page)
    }

    pub fn get_factor_detail(&self, target: &str) -> Result<FactorDetail> {
        self.get_factor_detail_in_study(None, target)
    }
    pub fn get_factor_detail_in_study(
        &self,
        study_id: Option<i64>,
        target: &str,
    ) -> Result<FactorDetail> {
        let parts = self.read_factor_detail(study_id, target, |row| {
            Ok(FactorEvalSummary::from_row(row)?)
        })?;
        let current_eval = parts.segment_history.last().map(|s| s.eval.clone());
        Ok(FactorDetail {
            curation: parts.curation,
            factor: parts.factor,
            eval: current_eval,
            parents: parts.parents,
            children: parts.children,
            evals: parts.evals,
            segment_history: parts.segment_history,
            input_issue: parts.input_issue,
            lgbm_spec: parts.lgbm_spec,
            gru_spec: parts.gru_spec,
            arena_memberships: parts.arena_memberships,
        })
    }

    pub fn get_factor_full_detail(&self, target: &str) -> Result<FactorFullDetail> {
        self.get_factor_full_detail_in_study(None, target)
    }
    pub fn get_factor_full_detail_in_study(
        &self,
        study_id: Option<i64>,
        target: &str,
    ) -> Result<FactorFullDetail> {
        let parts = self.read_factor_detail(study_id, target, |row| {
            let detail_json: String = row.get("detail_json")?;
            Ok(FactorEvalWithDetail {
                summary: FactorEvalSummary::from_row(row)?,
                detail: serde_json::from_str(&detail_json)?,
            })
        })?;
        let current_eval = parts.segment_history.last().map(|s| s.eval.clone());
        Ok(FactorFullDetail {
            curation: parts.curation,
            factor: parts.factor,
            eval: current_eval,
            parents: parts.parents,
            children: parts.children,
            evals: parts.evals,
            segment_history: parts.segment_history,
            input_issue: parts.input_issue,
            lgbm_spec: parts.lgbm_spec,
            gru_spec: parts.gru_spec,
            arena_memberships: parts.arena_memberships,
        })
    }

    fn read_factor_detail<E>(
        &self,
        study_id: Option<i64>,
        target: &str,
        read_eval: impl Fn(&rusqlite::Row<'_>) -> Result<E>,
    ) -> Result<FactorDetailParts<E>> {
        let mut conn = self
            .open_ro_if_exists()?
            .ok_or_else(|| FactorServiceError::NotFound(target.into()))?;
        let tx = conn.transaction()?;
        let study = load_study(&tx, study_id)?;
        let id = resolve_in_market(&tx, &study.market, target)?;
        let factor = record(&tx, study.id, id)?;
        let max_end = study.current_segment().and_then(|s| s.end_date.as_deref());
        let mut stmt = tx.prepare(
            "WITH anchors AS (
    SELECT eval_id, max(segment_seq) FILTER (WHERE study_id=?3 AND segment_seq<=?4) AS visible_seq
    FROM study_segment_evals WHERE factor_id=?1 GROUP BY eval_id
 )
 SELECT e.* FROM factor_evals e LEFT JOIN anchors a ON a.eval_id=e.id
 WHERE e.factor_id=?1 AND (?2 IS NULL OR e.end_date<=?2)
   AND (a.eval_id IS NULL OR a.visible_seq IS NOT NULL)
 ORDER BY a.visible_seq DESC,e.evaluated_at DESC,e.id DESC",
        )?;
        let mut rows = stmt.query(params![id, max_end, study.id, study.current_segment_seq])?;
        let mut evals = Vec::new();
        while let Some(row) = rows.next()? {
            evals.push(read_eval(row)?);
        }
        let segment_history = segment_evals(&tx, &study, id)?;
        let lgbm_spec = matches!(factor.kind, FactorKind::Lgbm | FactorKind::Linear)
            .then(|| lgbm::load_spec(&tx, study.id, id))
            .transpose()?;
        let gru_spec = (factor.kind == FactorKind::Gru)
            .then(|| gru::load_spec(&tx, id))
            .transpose()?;
        let arena_memberships = arena_memberships_for_factor(&tx, id)?;
        Ok(FactorDetailParts {
            gru_spec,
            curation: curation::lookup(&tx, id)?,
            factor,
            input_issue: lgbm_spec.as_ref().and_then(LgbmFactorSpec::input_issue),
            lgbm_spec,
            parents: related(&tx, &study, id, "child_id", "parent_id")?,
            children: related(&tx, &study, id, "parent_id", "child_id")?,
            evals,
            segment_history,
            arena_memberships,
        })
    }

    pub fn save_factor_eval_in_arena(
        &self,
        arena_id: i64,
        target: &str,
        report: &FactorEvalReport,
    ) -> Result<(FactorRecord, i64)> {
        self.require_database(target)?;
        self.write_tx(|tx| Self::save_factor_eval_in_arena_in(tx, arena_id, target, report))
    }

    pub fn save_factor_eval_in_arena_in(
        tx: &Transaction<'_>,
        arena_id: i64,
        target: &str,
        report: &FactorEvalReport,
    ) -> Result<(FactorRecord, i64)> {
        Self::save_factor_eval_in_arena_with_horizon_check_in(tx, arena_id, target, report, true)
    }

    /// Saves a pre-v38 in-flight arena factor evaluation whose persisted request used a
    /// non-default `ic_horizon` before `mining_arenas.ic_horizon` existed.
    /// Callers MUST first verify `report.config.ic_horizon == persisted_spec.ic_horizon`.
    pub fn save_legacy_factor_eval_in_arena_in(
        tx: &Transaction<'_>,
        arena_id: i64,
        target: &str,
        report: &FactorEvalReport,
    ) -> Result<(FactorRecord, i64)> {
        Self::save_factor_eval_in_arena_with_horizon_check_in(tx, arena_id, target, report, false)
    }

    fn save_factor_eval_in_arena_with_horizon_check_in(
        tx: &Transaction<'_>,
        arena_id: i64,
        target: &str,
        report: &FactorEvalReport,
        enforce_ic_horizon: bool,
    ) -> Result<(FactorRecord, i64)> {
        let range = mining_arenas::load_mining_arena(tx, arena_id)?;
        mining_arenas::require_active_arena(&range)?;
        let id = resolve_in_market(tx, &range.market, target)?;
        let factor = global_record(tx, id)?;
        let eval_id =
            archive_arena_eval_with_horizon_check(tx, &range, &factor, report, enforce_ic_horizon)?;
        Ok((arena_record(tx, arena_id, id)?, eval_id))
    }

    pub fn save_time_series_eval_in_arena(
        &self,
        arena_id: i64,
        target: &str,
        report: &qsuite_factor_types::eval::TimeSeriesEvalReport,
    ) -> Result<(FactorRecord, i64)> {
        self.require_database(target)?;
        self.write_tx(|tx| Self::save_time_series_eval_in_arena_in(tx, arena_id, target, report))
    }

    pub fn save_time_series_eval_in_arena_in(
        tx: &Transaction<'_>,
        arena_id: i64,
        target: &str,
        report: &qsuite_factor_types::eval::TimeSeriesEvalReport,
    ) -> Result<(FactorRecord, i64)> {
        let range = mining_arenas::load_mining_arena(tx, arena_id)?;
        mining_arenas::require_active_arena(&range)?;
        if range.market != "crypto" {
            return Err(FactorServiceError::InvalidInput(format!(
                "mining range {:?} is market {:?}, not crypto",
                range.name, range.market
            )));
        }
        if report.interval != range.bar_interval {
            return Err(FactorServiceError::InvalidInput(format!(
                "evaluation bar_interval {:?} does not match mining arena {:?} contract {:?}",
                report.interval, range.name, range.bar_interval
            )));
        }
        if !fee_bps_matches(report.fee_bps, range.fee_bps) {
            return Err(FactorServiceError::InvalidInput(format!(
                "evaluation fee_bps {} does not match mining arena {:?} contract {}",
                report.fee_bps, range.name, range.fee_bps
            )));
        }
        if report.instruments.len() != 1 || report.instruments[0] != range.universe {
            return Err(FactorServiceError::InvalidInput(format!(
                "evaluation instruments {:?} do not match mining arena {:?} universe {:?}",
                report.instruments, range.name, range.universe
            )));
        }
        if let Some(ep) = report.exec_price {
            let ep_str = ep.to_string();
            if ep_str != range.exec_price {
                return Err(FactorServiceError::InvalidInput(format!(
                    "evaluation exec_price {:?} does not match mining arena {:?} contract {:?}",
                    ep_str, range.name, range.exec_price
                )));
            }
        }
        if report.start_time_ms > report.end_time_ms {
            return Err(FactorServiceError::InvalidInput(format!(
                "evaluation end_time_ms {} precedes start_time_ms {}",
                report.end_time_ms, report.start_time_ms
            )));
        }
        let fmt_ms = |ms: i64| -> Result<String> {
            chrono::DateTime::from_timestamp_millis(ms)
                .map(|dt| dt.format("%Y-%m-%d").to_string())
                .ok_or_else(|| FactorServiceError::InvalidInput(format!("invalid epoch ms {ms}")))
        };
        let start = fmt_ms(report.start_time_ms)?;
        let end = fmt_ms(report.end_time_ms)?;
        let cutoff = fmt_ms(report.data_cutoff_time_ms)?;
        check_mining_arena_window(&range, &start, &end)?;
        let id = resolve_in_market(tx, &range.market, target)?;
        let factor = global_record(tx, id)?;
        if factor.expr_hash != report.expr_hash {
            return Err(FactorServiceError::Storage(format!(
                "evaluation expression hash differs from factor #{id}"
            )));
        }
        let ts_json = serde_json::to_string(report)?;
        let m = &report.metrics;
        let detail = serde_json::to_string(&StoredEvalDetail {
            scope_coverage: None,
            research: Default::default(),
            yearly_breakdown: Vec::new(),
            monthly_breakdown: Vec::new(),
            quantiles: None,
        })?;
        let timestamp = now();
        let eval_id = archive!(tx, id, report.eval_config_hash,
            market => "crypto",
            bar_interval => report.interval.as_str(),
            fee_bps => report.fee_bps,
            ts_metrics_json => Some(ts_json),
            data_latest_date => cutoff,
            start_date => start,
            end_date => end,
            trading_days => m.days.round().max(0.0) as i64,
            universe => range.universe.as_str(),
            benchmark => range.benchmark.as_str(),
            min_list_days => 0i64,
            neutralize => "none",
            exec_price => range.exec_price.as_str(),
            truncation => 0.0f64,
            decay => 0i64,
            booksize => 1.0f64,
            ic_horizon => 1i64,
            param_overrides_json => "{}",
            ic_periods => 0i64,
            ic_mean => Option::<f64>::None,
            ic_std => Option::<f64>::None,
            ic_ir => Option::<f64>::None,
            ic_ann_ir => Option::<f64>::None,
            ic_t_stat => Option::<f64>::None,
            ic_win_rate => Option::<f64>::None,
            rank_ic_mean => Option::<f64>::None,
            rank_ic_std => Option::<f64>::None,
            rank_ic_ir => Option::<f64>::None,
            rank_ic_ann_ir => Option::<f64>::None,
            rank_ic_t_stat => Option::<f64>::None,
            rank_ic_win_rate => Option::<f64>::None,
            excess_pnl => m.excess_vs_hodl,
            total_excess_return => m.total_net_return,
            ann_excess_return => m.ann_net_return,
            ann_raw_return => m.ann_net_return,
            ann_excess_vol => Option::<f64>::None,
            ir => m.net_sharpe.unwrap_or(0.0),
            max_drawdown => m.max_drawdown,
            max_dd_days => m.max_dd_duration_days.round().max(0.0) as i64,
            calmar => m.net_calmar.unwrap_or(0.0),
            win_days_ratio => m.positive_subperiod_ratio,
            fitness => m.net_sharpe,
            avg_long_count => m.active_exposure_ratio,
            avg_pool_count => report.instruments.len() as f64,
            one_sided_turnover => Some(m.daily_turnover),
            two_sided_turnover => Some(m.daily_turnover),
            margin_bps => m.net_bps_per_turnover,
            limit_up_blocked_count => 0i64,
            limit_up_blocked_ratio => 0.0f64,
            limit_down_blocked_count => 0i64,
            suspended_blocked_count => 0i64,
            monotonicity_corr => Option::<f64>::None,
            top_bottom_spread_ann => Option::<f64>::None,
            detail_json => detail,
            evaluated_at => timestamp,
        )?;
        Ok((arena_record(tx, arena_id, id)?, eval_id))
    }

    pub fn list_global_factors_page(&self, query: &ListFactorsQuery) -> Result<FactorPage> {
        if query.uses_cne5() || query.cne5.cne5_ret_kind.is_some() {
            return Err(FactorServiceError::InvalidInput(
                "CNE5 screening requires a stock study".into(),
            ));
        }
        query.research.validate()?;
        let meta_filters = normalize_factor_filters(query)?;
        let (effective_kinds, single_kind) = resolve_effective_kinds(query)?;
        if query.signal_role.is_some() {
            return Err(FactorServiceError::InvalidInput(
                "signal_role filter requires study_id".into(),
            ));
        }
        let since = query.since.as_deref().map(normalize_since).transpose()?;
        let Some(mut conn) = self.open_ro_if_exists()? else {
            return Ok(FactorPage::default());
        };
        let tx = conn.transaction()?;
        let direction = match query.order.unwrap_or(match query.sort {
            FactorSortField::Id => FactorSortOrder::Asc,
            _ => FactorSortOrder::Desc,
        }) {
            FactorSortOrder::Asc => "ASC",
            FactorSortOrder::Desc => "DESC",
        };
        let from = "
            FROM factors f
            LEFT JOIN mining_arena_factors rf_sel ON rf_sel.arena_id = ?7 AND rf_sel.factor_id = f.id";
        let lineage_tables = mining_arenas::LineageTables::detect(&tx)?;
        let lineage_active =
            query.arena_id.is_some() || query.job_id.is_some() || query.proposal_id.is_some();
        let arena_lineage = if query.arena_id.is_some() {
            Some(mining_arenas::build_lineage_sql(
                lineage_tables,
                "rf_sel",
                "?11",
            ))
        } else {
            None
        };
        let eval_join = "
            LEFT JOIN factor_evals e ON e.id = COALESCE(
                rf_sel.eval_id,
                (SELECT v.id FROM factor_evals v
                 WHERE v.factor_id = f.id AND (?1 IS NULL OR v.universe = ?1)
                 ORDER BY v.evaluated_at DESC, v.id DESC LIMIT 1)
            )";
        let mut conditions = String::from(
            r"
            WHERE (?8 IS NULL OR f.market = ?8)
              AND (?7 IS NULL OR rf_sel.factor_id IS NOT NULL)
              AND (?3 IS NULL OR f.source = ?3)
              AND (?4 IS NULL OR f.created_at >= ?4)
              AND (?5 IS NULL OR f.kind = ?5)
              AND (?6 IS NULL OR CAST(f.id AS TEXT) LIKE ?6 ESCAPE '\'
                   OR coalesce(f.name, '') LIKE ?6 ESCAPE '\'
                   OR coalesce(f.description, '') LIKE ?6 ESCAPE '\'
                   OR lower(coalesce(f.source_model, '')) LIKE ?6 ESCAPE '\'
                   OR f.expr_toml LIKE ?6 ESCAPE '\')
            ",
        );
        // Align status filter with projected status:
        // - Global registry (arena_id = None): every factor has implicit status 'draft'.
        // - Arena scope (arena_id = Some): rf_sel.status is NOT NULL ('accepted' | 'rejected').
        match (query.arena_id, query.status) {
            (_, None) | (None, Some(FactorStatus::Draft)) => {}
            (Some(_), Some(_)) => conditions.push_str(" AND rf_sel.status = ?2"),
            (None, Some(_)) => conditions.push_str(" AND 1 = 0"),
        }
        let mut lineage_join = String::new();
        if let Some(ref lineage) = arena_lineage {
            lineage_join = lineage.join_sql.clone();
            conditions.push_str(&format!(
                " AND (?9 IS NULL OR ({}) = ?9) AND (?10 IS NULL OR ({}) = ?10)",
                lineage.visible_job_expr, lineage.visible_proposal_expr
            ));
        } else if lineage_active {
            let maf_lineage = mining_arenas::build_lineage_sql(lineage_tables, "maf", "?11");
            conditions.push_str(&format!(
                " AND EXISTS (
                      SELECT 1 FROM mining_arena_factors maf
                      {}
                      WHERE maf.factor_id = f.id
                        AND (?9 IS NULL OR ({}) = ?9)
                        AND (?10 IS NULL OR ({}) = ?10)
                  )",
                maf_lineage.join_sql,
                maf_lineage.visible_job_expr,
                maf_lineage.visible_proposal_expr
            ));
        }
        let mut values = Vec::new();
        if effective_kinds.len() > 1 {
            let placeholders = vec!["?"; effective_kinds.len()].join(",");
            conditions.push_str(&format!(" AND f.kind IN ({placeholders})"));
            for k in &effective_kinds {
                values.push(rusqlite::types::Value::Text(k.to_string()));
            }
        }
        let verdict = query
            .verdict
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let curation_join = if let Some(verdict) = verdict {
            match verdict {
                "pending" => conditions.push_str(" AND c.factor_id IS NULL"),
                "dup" => conditions.push_str(" AND c.verdict LIKE 'dup_%'"),
                "low_quality" => conditions.push_str(
                    " AND c.verdict IN ('low_coverage','degenerate_ties','mixed_invalid')",
                ),
                other => {
                    conditions.push_str(" AND c.verdict = ?");
                    values.push(rusqlite::types::Value::Text(other.to_owned()));
                }
            }
            "LEFT JOIN factor_curations c ON c.factor_id = f.id"
        } else {
            ""
        };
        push_factor_metadata_filters(
            &mut conditions,
            &mut values,
            query.max_discovery_end_date,
            &meta_filters,
        );
        let mut has_bounds = false;
        for bound in query.research.bounds(&Default::default(), None) {
            has_bounds = true;
            let mut field = if bound.field == "margin_bps" {
                "e.margin_bps".to_owned()
            } else {
                format!("json_extract(e.detail_json, '$.research.{}')", bound.field)
            };
            if bound.absolute {
                field = format!("abs({field})");
            }
            let op = if bound.upper { "<=" } else { ">=" };
            conditions.push_str(&format!(" AND {field} {op} ?"));
            values.push(rusqlite::types::Value::Real(bound.limit));
        }
        let order = match query.sort {
            FactorSortField::Id => format!("f.id {direction}"),
            FactorSortField::Ir => format!("e.ir {direction} NULLS LAST, f.id"),
            FactorSortField::Fitness => format!("e.fitness {direction} NULLS LAST, f.id"),
            FactorSortField::RankIcIr => format!("e.rank_ic_ir {direction} NULLS LAST, f.id"),
            FactorSortField::AnnExcessReturn => {
                format!("e.ann_excess_return {direction} NULLS LAST, f.id")
            }
            FactorSortField::MaxDrawdown => {
                format!("e.max_drawdown {direction} NULLS LAST, f.id")
            }
            FactorSortField::TwoSidedTurnover => {
                format!("e.two_sided_turnover {direction} NULLS LAST, f.id")
            }
            FactorSortField::NetTop5Excess5d => format!(
                "{} {direction} NULLS LAST, f.id",
                net_top5_excess_sql_expr(5)
            ),
            FactorSortField::NetTop5Excess10d => format!(
                "{} {direction} NULLS LAST, f.id",
                net_top5_excess_sql_expr(10)
            ),
            FactorSortField::CreatedAt => format!("f.created_at {direction}, f.id {direction}"),
            FactorSortField::UpdatedAt => format!("f.updated_at {direction}, f.id {direction}"),
            field => format!(
                "json_extract(e.detail_json, '$.research.{field}') {direction} NULLS LAST, f.id"
            ),
        };
        let status_param = query.status.map(|s| s.to_string());
        let source_param = query.source.map(|s| s.to_string());
        let kind_param = single_kind.map(|k| k.to_string());
        let like_param = query.query.as_deref().and_then(like_pattern);
        let principal_param = query.lineage_visibility.research_principal();
        let mut filter_vec: Vec<&dyn rusqlite::ToSql> = vec![
            &query.universe,
            &status_param,
            &source_param,
            &since,
            &kind_param,
            &like_param,
            &query.arena_id,
            &query.market,
        ];
        if lineage_active {
            filter_vec.push(&query.job_id);
            filter_vec.push(&query.proposal_id);
            filter_vec.push(&principal_param);
        }
        let bindings = || {
            filter_vec
                .iter()
                .copied()
                .chain(values.iter().map(|v| v as &dyn rusqlite::ToSql))
        };
        let offset = i64::try_from(query.offset).unwrap_or(i64::MAX);
        let limit = i64::try_from(query.limit.clamp(1, 200)).unwrap_or(50);
        let sources = format!("{from} {curation_join} {lineage_join}");
        let universe = if query.universe.is_some() {
            "AND e.id IS NOT NULL"
        } else {
            ""
        };
        let lineage_select = match &arena_lineage {
            Some(lineage) => format!(
                ", ({}) AS lineage_job_id, ({}) AS lineage_proposal_id",
                lineage.visible_job_expr, lineage.visible_proposal_expr
            ),
            None => ", NULL AS lineage_job_id, NULL AS lineage_proposal_id".to_owned(),
        };
        let mut page = FactorPage::default();
        // ID order can stop at the page boundary. An arena already pins a
        // single evaluation, so neither path needs to rank the full result.
        let rank_once = has_bounds && query.arena_id.is_none() && query.sort != FactorSortField::Id;
        let (sql, pagination) = if rank_once {
            // Rank narrow keys once. The aggregate drives the LEFT JOIN so even
            // an empty or out-of-range page returns its unpaginated total.
            let sql = format!(
                "WITH ranked AS MATERIALIZED (
                     SELECT f.id AS listed_id, f.market AS listed_market, e.id AS eval_id,
                            row_number() OVER (ORDER BY {order}) AS pos
                     {sources} {eval_join} {conditions} {universe}
                 )
                 SELECT totals.page_total, r.listed_id, r.listed_market,
                        NULL AS lineage_job_id, NULL AS lineage_proposal_id, e.*
                 FROM (SELECT count(*) AS page_total FROM ranked) totals
                 LEFT JOIN ranked r ON r.pos > ? AND r.pos <= ?
                 LEFT JOIN factor_evals e ON e.id = r.eval_id
                 ORDER BY r.pos"
            );
            (sql, [offset, offset.saturating_add(limit)])
        } else {
            // Sorting alone never affects membership. A universe alone only
            // needs existence, except when an arena overrides the latest eval.
            let (count_join, count_universe) = match (has_bounds, &query.universe, query.arena_id) {
                (false, None, _) => ("", ""),
                (false, Some(_), None) => (
                    "",
                    "AND EXISTS (SELECT 1 FROM factor_evals v WHERE v.factor_id=f.id AND v.universe=?1)",
                ),
                _ => (eval_join, universe),
            };
            page.total = tx.query_row(
                &format!("SELECT count(*) {sources} {count_join} {conditions} {count_universe}"),
                rusqlite::params_from_iter(bindings()),
                |row| row.get(0),
            )?;
            let sql = format!(
                "SELECT NULL AS page_total, f.id AS listed_id, f.market AS listed_market{lineage_select}, e.*
                 {sources} {eval_join} {conditions} {universe} ORDER BY {order} LIMIT ? OFFSET ?"
            );
            (sql, [limit, offset])
        };
        let mut stmt = tx.prepare(&sql)?;
        let mut rows = stmt.query(rusqlite::params_from_iter(
            bindings().chain(pagination.iter().map(|v| v as &dyn rusqlite::ToSql)),
        ))?;
        let mut cross_arena_lineage_stmt = if query.arena_id.is_none() {
            let maf_lineage = mining_arenas::build_lineage_sql(lineage_tables, "maf", "?4");
            Some(tx.prepare(&format!(
                "SELECT ({}) AS jid, ({}) AS pid
                   FROM mining_arena_factors maf
                   {}
                  WHERE maf.factor_id = ?1
                    AND (?2 IS NULL OR ({}) = ?2)
                    AND (?3 IS NULL OR ({}) = ?3)
                    AND (({}) IS NOT NULL OR ({}) IS NOT NULL)
                  ORDER BY maf.added_at ASC, maf.arena_id ASC
                  LIMIT 1",
                maf_lineage.visible_job_expr,
                maf_lineage.visible_proposal_expr,
                maf_lineage.join_sql,
                maf_lineage.visible_job_expr,
                maf_lineage.visible_proposal_expr,
                maf_lineage.visible_job_expr,
                maf_lineage.visible_proposal_expr
            ))?)
        } else {
            None
        };
        while let Some(row) = rows.next()? {
            if let Some(total) = row.get("page_total")? {
                page.total = total;
            }
            let Some(listed_id) = row.get::<_, Option<i64>>("listed_id")? else {
                break;
            };
            let listed_market: String = row.get("listed_market")?;
            let eval = row
                .get::<_, Option<i64>>("id")?
                .map(|_| FactorEvalSummary::from_row(row))
                .transpose()?;
            let (job_id, proposal_id) = if let Some(ref mut lstmt) = cross_arena_lineage_stmt {
                lstmt
                    .query_row(
                        params![listed_id, query.job_id, query.proposal_id, principal_param],
                        |r| Ok((r.get::<_, Option<i64>>(0)?, r.get::<_, Option<i64>>(1)?)),
                    )
                    .optional()?
                    .unwrap_or((None, None))
            } else {
                (
                    row.get::<_, Option<i64>>("lineage_job_id")?,
                    row.get::<_, Option<i64>>("lineage_proposal_id")?,
                )
            };
            let factor = match query.arena_id {
                Some(rid) => arena_record(&tx, rid, listed_id)?,
                None => global_record(&tx, listed_id)?,
            };
            page.items.push(FactorListItem {
                cne5: None,
                factor,
                eval,
                segment_history: Vec::new(),
                curation: curation::lookup(&tx, listed_id)?,
                market: listed_market,
                arena_ids: arena_ids_for_factor(&tx, listed_id)?,
                job_id,
                proposal_id,
            });
        }
        page.universes = tx
            .prepare(
                "SELECT DISTINCT e.universe
                 FROM factor_evals e
                 WHERE (?1 IS NULL OR e.market = ?1)
                 ORDER BY e.universe",
            )?
            .query_map(params![query.market.as_deref()], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        page.status_counts = global_status_counts(
            &tx,
            query.arena_id,
            query.market.as_deref(),
            &effective_kinds,
        )?;
        Ok(page)
    }

    pub fn get_global_factor_detail(&self, target: &str) -> Result<FactorDetail> {
        let parts =
            self.read_global_factor_detail(target, |row| Ok(FactorEvalSummary::from_row(row)?))?;
        let eval = parts.evals.first().cloned();
        Ok(FactorDetail {
            curation: parts.curation,
            factor: parts.factor,
            eval,
            parents: parts.parents,
            children: parts.children,
            evals: parts.evals,
            segment_history: Vec::new(),
            input_issue: parts.input_issue,
            lgbm_spec: parts.lgbm_spec,
            gru_spec: parts.gru_spec,
            arena_memberships: parts.arena_memberships,
        })
    }

    pub fn get_global_factor_full_detail(&self, target: &str) -> Result<FactorFullDetail> {
        let parts = self.read_global_factor_detail(target, |row| {
            let detail_json: String = row.get("detail_json")?;
            Ok(FactorEvalWithDetail {
                summary: FactorEvalSummary::from_row(row)?,
                detail: serde_json::from_str(&detail_json)?,
            })
        })?;
        let eval = parts.evals.first().map(|e| e.summary.clone());
        Ok(FactorFullDetail {
            curation: parts.curation,
            factor: parts.factor,
            eval,
            parents: parts.parents,
            children: parts.children,
            evals: parts.evals,
            segment_history: Vec::new(),
            input_issue: parts.input_issue,
            lgbm_spec: parts.lgbm_spec,
            gru_spec: parts.gru_spec,
            arena_memberships: parts.arena_memberships,
        })
    }

    fn read_global_factor_detail<E>(
        &self,
        target: &str,
        read_eval: impl Fn(&rusqlite::Row<'_>) -> Result<E>,
    ) -> Result<FactorDetailParts<E>> {
        let mut conn = self
            .open_ro_if_exists()?
            .ok_or_else(|| FactorServiceError::NotFound(target.into()))?;
        let tx = conn.transaction()?;
        let id = resolve(&tx, target)?;
        let factor = global_record(&tx, id)?;
        let mut stmt = tx.prepare(
            "SELECT e.* FROM factor_evals e WHERE e.factor_id=?1 ORDER BY e.evaluated_at DESC, e.id DESC",
        )?;
        let mut rows = stmt.query([id])?;
        let mut evals = Vec::new();
        while let Some(row) = rows.next()? {
            evals.push(read_eval(row)?);
        }
        let gru_spec = (factor.kind == FactorKind::Gru)
            .then(|| gru::load_spec(&tx, id))
            .transpose()?;
        let related_global = |from: &str, to: &str| -> Result<Vec<RelatedFactorSummary>> {
            let mut stmt = tx.prepare(&format!(
                "SELECT f.id, f.name, 'draft', e.universe, e.ir, e.fitness, f.kind
                 FROM factor_parents link
                 JOIN factors f ON f.id = link.{to}
                 LEFT JOIN factor_evals e ON e.id = (
                     SELECT v.id FROM factor_evals v
                     WHERE v.factor_id = f.id
                     ORDER BY v.evaluated_at DESC, v.id DESC LIMIT 1
                 )
                 WHERE link.{from} = ?1 ORDER BY f.id"
            ))?;
            let mut rows = stmt.query([id])?;
            let mut items = Vec::new();
            while let Some(row) = rows.next()? {
                items.push(RelatedFactorSummary {
                    id: row.get(0)?,
                    name: row.get(1)?,
                    status: FactorStatus::Draft,
                    universe: row.get(3)?,
                    ir: row.get(4)?,
                    fitness: row.get(5)?,
                    kind: parse_stored(row.get(6)?)?,
                });
            }
            Ok(items)
        };
        Ok(FactorDetailParts {
            curation: curation::lookup(&tx, id)?,
            factor,
            parents: related_global("child_id", "parent_id")?,
            children: related_global("parent_id", "child_id")?,
            evals,
            segment_history: Vec::new(),
            input_issue: lgbm::archived_issue(&tx, id)?,
            lgbm_spec: None,
            gru_spec,
            arena_memberships: arena_memberships_for_factor(&tx, id)?,
        })
    }

    /// Pure SQLite lookup of a factor's source specification with CAS `BlobSha256` pointer (zero disk I/O).
    pub fn get_factor_source_spec(
        &self,
        factor_id: i64,
    ) -> Result<qsuite_factor_types::FactorSourceSpec> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Err(FactorServiceError::NotFound(format!("factor #{factor_id}")));
        };
        load_factor_source_spec_in(&conn, factor_id, None)
    }

    /// Pure SQLite lookup of a factor's source specification respecting `RollingContinuation`
    /// segment models for a given `(study_id, segment_seq)` (zero disk I/O).
    pub fn get_factor_source_spec_for_study_segment(
        &self,
        factor_id: i64,
        study_id: i64,
        segment_seq: i32,
    ) -> Result<qsuite_factor_types::FactorSourceSpec> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Err(FactorServiceError::NotFound(format!("factor #{factor_id}")));
        };
        load_factor_source_spec_in(&conn, factor_id, Some((study_id, segment_seq)))
    }

    /// Batch pure SQLite lookup of factor source specifications (zero disk I/O).
    pub fn list_factor_source_specs(
        &self,
        factor_ids: &[i64],
    ) -> Result<std::collections::BTreeMap<i64, qsuite_factor_types::FactorSourceSpec>> {
        let mut out = std::collections::BTreeMap::new();
        if factor_ids.is_empty() {
            return Ok(out);
        }
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(out);
        };
        for &id in factor_ids {
            out.insert(id, load_factor_source_spec_in(&conn, id, None)?);
        }
        Ok(out)
    }

    /// Batch pure SQLite lookup of factor source specs respecting `RollingContinuation` for `(study_id, segment_seq)`.
    pub fn list_factor_source_specs_for_study_segment(
        &self,
        factor_ids: &[i64],
        study_id: i64,
        segment_seq: i32,
    ) -> Result<std::collections::BTreeMap<i64, qsuite_factor_types::FactorSourceSpec>> {
        let mut out = std::collections::BTreeMap::new();
        if factor_ids.is_empty() {
            return Ok(out);
        }
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(out);
        };
        for &id in factor_ids {
            out.insert(
                id,
                load_factor_source_spec_in(&conn, id, Some((study_id, segment_seq)))?,
            );
        }
        Ok(out)
    }
}

pub(super) fn load_factor_source_spec_in(
    conn: &Connection,
    factor_id: i64,
    study_segment: Option<(i64, i32)>,
) -> Result<qsuite_factor_types::FactorSourceSpec> {
    load_projection_source_in(conn, factor_id, study_segment, None)
}

/// A bounded projection checks the actual model selected for every leg, including
/// the continuation of a meta-combine input. Resolve and check in one snapshot.
pub(super) fn load_projection_source_in(
    conn: &Connection,
    factor_id: i64,
    study_segment: Option<(i64, i32)>,
    through: Option<qsuite_core::TradeDate>,
) -> Result<qsuite_factor_types::FactorSourceSpec> {
    load_factor_source_spec_depth(
        conn,
        factor_id,
        study_segment,
        through,
        0,
        &mut BTreeSet::new(),
    )
}

fn check_projection_dates(
    id: i64,
    end: qsuite_core::TradeDate,
    train_end: Option<&str>,
    mut folds: impl ExactSizeIterator<Item = (qsuite_core::TradeDate, Option<qsuite_core::TradeDate>)>,
) -> Result<()> {
    let trained = train_end
        .map(str::parse::<qsuite_core::TradeDate>)
        .transpose()
        .map_err(|_| {
            FactorServiceError::InvalidInput(format!("invalid training date for factor #{id}"))
        })?;
    if folds.len() == 0
        || trained.is_some_and(|d| d > end)
        || folds.any(|(train, valid)| train > end || valid.is_some_and(|d| d > end))
    {
        return Err(FactorServiceError::Conflict(format!(
            "factor #{id} has no verifiable model through {end}"
        )));
    }
    Ok(())
}

fn load_factor_source_spec_depth(
    conn: &Connection,
    factor_id: i64,
    study_segment: Option<(i64, i32)>,
    through: Option<qsuite_core::TradeDate>,
    depth: usize,
    visiting: &mut BTreeSet<i64>,
) -> Result<qsuite_factor_types::FactorSourceSpec> {
    use qsuite_factor_types::combine::MAX_COMBINE_DEPTH;
    use qsuite_factor_types::{BlobSha256, FactorSourceExtraInput, FactorSourceSpec};

    if depth > MAX_COMBINE_DEPTH {
        return Err(FactorServiceError::InvalidInput(format!(
            "meta-combine nesting depth exceeds maximum supported depth ({MAX_COMBINE_DEPTH}) at factor #{factor_id}"
        )));
    }
    if !visiting.insert(factor_id) {
        return Err(FactorServiceError::InvalidInput(format!(
            "circular meta-combine dependency detected involving factor #{factor_id}"
        )));
    }
    let result = (|| -> Result<FactorSourceSpec> {
        let (kind_raw, expr_toml, expr_hash): (String, Option<String>, String) = conn
            .query_row(
                "SELECT kind, expr_toml, expr_hash FROM factors WHERE id = ?1",
                [factor_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?
            .ok_or_else(|| FactorServiceError::NotFound(format!("factor #{factor_id}")))?;
        let kind: FactorKind = parse_stored(kind_raw)?;
        match kind {
            FactorKind::Expr => Ok(FactorSourceSpec::Expr {
                factor_id,
                expr_toml: expr_toml.ok_or_else(|| {
                    FactorServiceError::Storage(format!(
                        "expression factor #{factor_id} missing expr_toml"
                    ))
                })?,
            }),
            FactorKind::Lgbm | FactorKind::Linear => {
                let study_id = study_segment.map_or(0, |(s, _)| s);
                let spec = lgbm::load_spec(conn, study_id, factor_id)?;
                spec.require_verified_inputs()?;
                let (input_factors, extra_factors, model_sha_raw) = if let Some((sid, seq)) =
                    study_segment
                {
                    let policy_raw: Option<String> = conn
                        .query_row(
                            "SELECT holdout_policy FROM studies WHERE id = ?1",
                            [sid],
                            |r| r.get(0),
                        )
                        .optional()?;
                    let is_rolling = policy_raw.as_deref() == Some("rolling_continuation");
                    let train_seg: Option<i32> = conn
                        .query_row(
                            "SELECT r.segment_seq FROM study_combine_runs r
                             JOIN tasks t ON t.task_id = r.task_id
                             WHERE r.study_id = ?1 AND r.result_factor_id = ?2 AND t.status = 'completed'
                             ORDER BY r.segment_seq ASC, r.task_id ASC LIMIT 1",
                            params![sid, factor_id],
                            |r| r.get(0),
                        )
                        .optional()?
                        .or_else(|| {
                            conn.query_row(
                                "SELECT MIN(segment_seq) FROM study_segment_evals
                                 WHERE study_id = ?1 AND factor_id = ?2",
                                params![sid, factor_id],
                                |r| r.get::<_, Option<i32>>(0),
                            )
                            .ok()
                            .flatten()
                        });
                    if is_rolling && seq > train_seg.unwrap_or(1) {
                        let seg_row = conn
                            .query_row(
                                "SELECT input_factors_json, extra_factors_json, model_blob_sha256, folds_json
                                 FROM factor_combine_segment_models
                                 WHERE factor_id = ?1 AND study_id = ?2 AND segment_seq = ?3",
                                params![factor_id, sid, seq],
                                |r| Ok((r.get::<_,String>(0)?, r.get::<_,String>(1)?, r.get::<_,String>(2)?,
                                    through.map(|_|r.get::<_,String>(3)).transpose()?)),
                            )
                            .optional()?;
                        let (in_json, ex_json, sha, folds) = seg_row.ok_or_else(|| {
                            FactorServiceError::Conflict(
                                "模型尚未完成该样本段的因果续滚评估，请先等待 SegmentEval 完成"
                                    .into(),
                            )
                        })?;
                        let inputs =
                            serde_json::from_str::<Vec<LgbmInputFactorSnapshot>>(&in_json)?;
                        let extras =
                            serde_json::from_str::<Vec<LgbmInputFactorSnapshot>>(&ex_json)?;
                        spec.check_segment_inputs(&inputs, &extras)?;
                        if let Some((end, raw)) = through.zip(folds) {
                            let folds = serde_json::from_str::<
                                Vec<qsuite_factor_types::combine::FoldSummary>,
                            >(&raw)?;
                            check_projection_dates(
                                factor_id,
                                end,
                                None,
                                folds.iter().map(|f| (f.train_end, f.valid_end)),
                            )?;
                        }
                        (inputs, extras, sha)
                    } else {
                        if let Some(end) = through {
                            check_projection_dates(
                                factor_id,
                                end,
                                Some(&spec.train_end_date),
                                spec.folds.iter().map(|f| (f.train_end, f.valid_end)),
                            )?;
                        }
                        (
                            spec.input_factors,
                            spec.extra_factors,
                            spec.model_blob_sha256,
                        )
                    }
                } else {
                    (
                        spec.input_factors,
                        spec.extra_factors,
                        spec.model_blob_sha256,
                    )
                };
                let has_non_expr = input_factors.iter().any(|i| i.expr_toml.trim().is_empty());
                let (input_exprs, extra_exprs, ts_norm_window, ts_zscore_col_indices, leg_sources) =
                    if has_non_expr {
                        if depth + 1 > MAX_COMBINE_DEPTH {
                            return Err(FactorServiceError::InvalidInput(format!(
                                "meta-combine nesting depth exceeds maximum supported depth ({MAX_COMBINE_DEPTH}) at factor #{factor_id}"
                            )));
                        }
                        let mut legs = Vec::with_capacity(input_factors.len());
                        for leg in &input_factors {
                            let leg_id = leg.id.ok_or_else(|| {
                                FactorServiceError::Storage(format!(
                                    "meta-combine factor #{factor_id} has leg missing factor id"
                                ))
                            })?;
                            legs.push(load_factor_source_spec_depth(
                                conn,
                                leg_id,
                                study_segment,
                                through,
                                depth + 1,
                                visiting,
                            )?);
                        }
                        (Vec::new(), Vec::new(), None, Vec::new(), legs)
                    } else {
                        let ts_zscore_col_indices = lgbm::resolve_ts_zscore_col_indices(
                            &input_factors,
                            &extra_factors,
                            &spec.combine_config,
                        );
                        let ts_norm_window = (!ts_zscore_col_indices.is_empty())
                            .then(|| spec.combine_config.resolved_ts_norm_window());
                        let seen_input_ids: std::collections::BTreeSet<i64> =
                            input_factors.iter().filter_map(|i| i.id).collect();
                        let input_exprs = input_factors.into_iter().map(|i| i.expr_toml).collect();
                        let extra_exprs = extra_factors
                            .into_iter()
                            .filter(|i| i.id.is_none_or(|fid| !seen_input_ids.contains(&fid)))
                            .map(|i| i.expr_toml)
                            .collect();
                        (
                            input_exprs,
                            extra_exprs,
                            ts_norm_window,
                            ts_zscore_col_indices,
                            Vec::new(),
                        )
                    };
                let model_blob_sha256 = BlobSha256::new(model_sha_raw.to_ascii_lowercase())
                    .map_err(FactorServiceError::InvalidInput)?;
                Ok(FactorSourceSpec::Combine {
                    factor_id,
                    model_kind: spec.combine_config.model_kind(),
                    preprocess: spec.combine_config.effective_preprocess(),
                    sampling: spec.combine_config.sampling(),
                    signal_ema_halflife: spec.combine_config.signal_ema_halflife,
                    post_neutralize: spec.combine_config.post_neutralize.clone(),
                    feature_neutralize: spec.combine_config.feature_neutralize.clone(),
                    winsor_clip_sigma: spec.combine_config.effective_winsor_clip_sigma(),
                    train_universe: spec.train_universe.parse().map_err(|e| {
                        FactorServiceError::Storage(format!(
                            "factor_combine_specs.train_universe (factor_id={factor_id}): {e}"
                        ))
                    })?,
                    train_benchmark: spec.train_benchmark.parse().map_err(|e| {
                        FactorServiceError::Storage(format!(
                            "factor_combine_specs.train_benchmark (factor_id={factor_id}): {e}"
                        ))
                    })?,
                    train_min_list_days: spec.train_min_list_days,
                    input_exprs,
                    extra_exprs,
                    ts_norm_window,
                    ts_zscore_col_indices,
                    leg_sources,
                    model_blob_sha256,
                })
            }
            FactorKind::Gru => {
                let spec = gru::load_spec(conn, factor_id)?;
                let (raw_extra, model_sha_raw) = if let Some((sid, seq)) = study_segment {
                    let policy_raw: Option<String> = conn
                        .query_row(
                            "SELECT holdout_policy FROM studies WHERE id = ?1",
                            [sid],
                            |r| r.get(0),
                        )
                        .optional()?;
                    let is_rolling = policy_raw.as_deref() == Some("rolling_continuation");
                    let train_seg = gru::factor_gru_train_segment_seq_in(conn, sid, factor_id)?;
                    if is_rolling && seq > train_seg.unwrap_or(1) {
                        let seg_model = gru::load_segment_gru_model_in(conn, factor_id, sid, seq)?
                            .ok_or_else(|| {
                                FactorServiceError::Conflict(
                                    "模型尚未完成该样本段的因果续滚评估，请先等待 SegmentEval 完成"
                                        .into(),
                                )
                            })?;
                        if let Some(end) = through {
                            check_projection_dates(
                                factor_id,
                                end,
                                None,
                                seg_model.folds.iter().map(|f| (f.train_end, f.valid_end)),
                            )?;
                        }
                        (seg_model.extra_factors, seg_model.model_blob_sha256)
                    } else {
                        if let Some(end) = through {
                            check_projection_dates(
                                factor_id,
                                end,
                                Some(&spec.train_end_date),
                                spec.folds.iter().map(|f| (f.train_end, f.valid_end)),
                            )?;
                        }
                        (spec.extra_factors, spec.model_blob_sha256)
                    }
                } else {
                    (spec.extra_factors, spec.model_blob_sha256)
                };
                let model_blob_sha256 = BlobSha256::new(model_sha_raw.to_ascii_lowercase())
                    .map_err(FactorServiceError::InvalidInput)?;
                let extra_factors = raw_extra
                    .into_iter()
                    .map(|f| FactorSourceExtraInput {
                        id: f.id,
                        name: f.name,
                        expr_toml: f.expr_toml,
                    })
                    .collect();
                Ok(FactorSourceSpec::Gru {
                    factor_id,
                    spec_hash: expr_hash,
                    train_universe: spec.train_universe.parse().map_err(|e| {
                        FactorServiceError::Storage(format!(
                            "factor_gru_specs.train_universe (factor_id={factor_id}): {e}"
                        ))
                    })?,
                    train_benchmark: spec.train_benchmark.parse().map_err(|e| {
                        FactorServiceError::Storage(format!(
                            "factor_gru_specs.train_benchmark (factor_id={factor_id}): {e}"
                        ))
                    })?,
                    train_min_list_days: spec.train_min_list_days,
                    gru_config: spec.gru_config,
                    extra_factors,
                    model_blob_sha256,
                })
            }
        }
    })();
    visiting.remove(&factor_id);
    result
}

pub(super) fn check_seq(study: &StudyRecord, seq: i32) -> Result<()> {
    if !(1..=study.current_segment_seq).contains(&seq) {
        return Err(FactorServiceError::StudyBoundaryViolation(format!(
            "segment {seq} is locked (current_segment_seq = {})",
            study.current_segment_seq
        )));
    }
    Ok(())
}
pub(super) fn check_end(study: &StudyRecord, seq: i32, end: &str) -> Result<()> {
    check_seq(study, seq)?;
    if let Some(max) = study.segment(seq).and_then(|s| s.end_date.as_deref())
        && end > max
    {
        return Err(FactorServiceError::StudyBoundaryViolation(format!(
            "evaluation end {end} exceeds segment {seq} end {max}"
        )));
    }
    Ok(())
}
pub(super) fn check_range(study: &StudyRecord, seq: i32, start: &str, end: &str) -> Result<()> {
    check_seq(study, seq)?;
    let seg = study.segment(seq).ok_or_else(|| {
        FactorServiceError::StudyBoundaryViolation(format!("missing segment {seq}"))
    })?;
    if start < seg.start_date.as_str() {
        return Err(FactorServiceError::StudyBoundaryViolation(format!(
            "evaluation start {start} precedes segment {seq} start {}",
            seg.start_date
        )));
    }
    if end < start {
        return Err(FactorServiceError::StudyBoundaryViolation(format!(
            "evaluation end {end} precedes start {start}"
        )));
    }
    check_end(study, seq, end)
}
fn segment_evals(db: &Connection, study: &StudyRecord, id: i64) -> Result<Vec<FactorSegmentEval>> {
    let max = study.current_segment().and_then(|s| s.end_date.as_deref());
    let mut stmt=db.prepare_cached(
 "SELECT a.segment_seq,s.name,e.* FROM study_segment_evals a
 JOIN study_segments s ON s.study_id=a.study_id AND s.seq=a.segment_seq
 JOIN factor_evals e ON e.id=a.eval_id WHERE a.study_id=?1 AND a.factor_id=?2 AND a.segment_seq<=?3 AND (?4 IS NULL OR e.end_date<=?4) ORDER BY a.segment_seq")?;
    Ok(stmt
        .query_map(params![study.id, id, study.current_segment_seq, max], |r| {
            Ok(FactorSegmentEval {
                segment_seq: r.get(0)?,
                segment_name: r.get(1)?,
                eval: FactorEvalSummary::from_row(r)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?)
}
pub(super) fn like_pattern(keyword: &str) -> Option<String> {
    let keyword = keyword.trim();
    if keyword.is_empty() {
        return None;
    }
    let mut pattern = String::from("%");
    for ch in keyword.chars() {
        if matches!(ch, '%' | '_' | '\\') {
            pattern.push('\\');
        }
        pattern.push(ch);
    }
    pattern.push('%');
    Some(pattern)
}

fn signal_role_sql_clause(role: StudySignalRole) -> &'static str {
    match role {
        StudySignalRole::Models => " AND f.kind IN ('lgbm','linear','gru')",
        StudySignalRole::Factors => " AND f.kind='expr'",
    }
}

fn resolve_effective_kinds(
    query: &ListFactorsQuery,
) -> Result<(Vec<FactorKind>, Option<FactorKind>)> {
    if query.kind.is_some() && !query.kinds.is_empty() {
        return Err(FactorServiceError::InvalidInput(
            "cannot specify both kind and kinds".into(),
        ));
    }
    let mut effective_kinds: Vec<FactorKind> = Vec::new();
    if let Some(k) = query.kind {
        effective_kinds.push(k);
    } else {
        for &k in &query.kinds {
            if !effective_kinds.contains(&k) {
                effective_kinds.push(k);
            }
        }
    }
    let single_kind = (effective_kinds.len() == 1).then(|| effective_kinds[0]);
    Ok((effective_kinds, single_kind))
}

fn collect_status_counts(
    conn: &Connection,
    sql: &str,
    args: Vec<rusqlite::types::Value>,
) -> Result<FactorStatusCounts> {
    let mut counts = FactorStatusCounts::default();
    let mut stmt = conn.prepare(sql)?;
    let mut rows = stmt.query(rusqlite::params_from_iter(args))?;
    while let Some(row) = rows.next()? {
        let count = row.get::<_, usize>(1)?;
        match parse_stored(row.get(0)?)? {
            FactorStatus::Draft => counts.draft = count,
            FactorStatus::Evaluated => counts.evaluated = count,
            FactorStatus::Accepted => counts.accepted = count,
            FactorStatus::Rejected => counts.rejected = count,
        }
        counts.total += count;
    }
    Ok(counts)
}

fn status_counts(
    conn: &Connection,
    study_id: i64,
    kinds: &[FactorKind],
    signal_role: Option<StudySignalRole>,
) -> Result<FactorStatusCounts> {
    let role_clause = signal_role.map_or("", signal_role_sql_clause);
    let (sql, args): (String, Vec<rusqlite::types::Value>) = if kinds.is_empty() {
        (
            format!(
                "SELECT sf.status, count(*)
                 FROM study_factors sf JOIN factors f ON f.id=sf.factor_id
                 WHERE sf.study_id=?1{role_clause}
                 GROUP BY sf.status"
            ),
            vec![rusqlite::types::Value::Integer(study_id)],
        )
    } else {
        let placeholders = vec!["?"; kinds.len()].join(",");
        let mut args = vec![rusqlite::types::Value::Integer(study_id)];
        for k in kinds {
            args.push(rusqlite::types::Value::Text(k.to_string()));
        }
        (
            format!(
                "SELECT sf.status, count(*)
                 FROM study_factors sf JOIN factors f ON f.id=sf.factor_id
                 WHERE sf.study_id=?1 AND f.kind IN ({placeholders}){role_clause}
                 GROUP BY sf.status"
            ),
            args,
        )
    };
    collect_status_counts(conn, &sql, args)
}

fn global_status_counts(
    conn: &Connection,
    arena_id: Option<i64>,
    market: Option<&str>,
    kinds: &[FactorKind],
) -> Result<FactorStatusCounts> {
    let kind_clause = if kinds.is_empty() {
        String::new()
    } else {
        let placeholders = vec!["?"; kinds.len()].join(",");
        format!(" AND f.kind IN ({placeholders})")
    };
    let market_val = market.map_or(rusqlite::types::Value::Null, |m| {
        rusqlite::types::Value::Text(m.to_owned())
    });
    match arena_id {
        Some(rid) => {
            let mut args = vec![rusqlite::types::Value::Integer(rid), market_val];
            for k in kinds {
                args.push(rusqlite::types::Value::Text(k.to_string()));
            }
            let sql = format!(
                "SELECT rf.status, COUNT(*)
                 FROM mining_arena_factors rf
                 JOIN factors f ON f.id = rf.factor_id
                 WHERE rf.arena_id = ?1
                   AND (?2 IS NULL OR f.market = ?2){kind_clause}
                 GROUP BY rf.status"
            );
            collect_status_counts(conn, &sql, args)
        }
        None => {
            let mut args = vec![market_val];
            for k in kinds {
                args.push(rusqlite::types::Value::Text(k.to_string()));
            }
            let sql = format!(
                "SELECT COUNT(*)
                 FROM factors f
                 WHERE (?1 IS NULL OR f.market = ?1){kind_clause}"
            );
            let total: usize =
                conn.query_row(&sql, rusqlite::params_from_iter(args), |r| r.get(0))?;
            Ok(FactorStatusCounts {
                total,
                draft: total,
                evaluated: 0,
                accepted: 0,
                rejected: 0,
            })
        }
    }
}

pub(super) fn fee_bps_matches(actual: f64, expected: f64) -> bool {
    let actual = qsuite_factor_types::eval::normalize_fee_bps(actual);
    let expected = qsuite_factor_types::eval::normalize_fee_bps(expected);
    actual.is_finite()
        && actual >= 0.0
        && expected.is_finite()
        && expected >= 0.0
        && f64_bits(actual) == f64_bits(expected)
}

pub(super) fn check_mining_arena_contract(
    range: &MiningArenaRecord,
    c: &qsuite_factor_types::eval::EvalSummaryConfig,
    enforce_ic_horizon: bool,
) -> Result<()> {
    if range.market != "cn_a" {
        return Err(FactorServiceError::InvalidInput(format!(
            "mining range {:?} is market {:?}, not cn_a",
            range.name, range.market
        )));
    }
    if range.bar_interval != "1d" {
        return Err(FactorServiceError::InvalidInput(format!(
            "mining range {:?} is bar_interval {:?}, not 1d",
            range.name, range.bar_interval
        )));
    }
    if !fee_bps_matches(c.fee_bps, range.fee_bps) {
        return Err(FactorServiceError::InvalidInput(format!(
            "evaluation fee_bps {} does not match mining arena {:?} contract {}",
            c.fee_bps, range.name, range.fee_bps
        )));
    }
    if !(1..=60).contains(&c.ic_horizon) {
        return Err(FactorServiceError::InvalidInput(format!(
            "evaluation ic_horizon {} out of supported range 1..=60",
            c.ic_horizon
        )));
    }
    check_mining_arena_window(range, &c.start_date.to_string(), &c.end_date.to_string())?;
    let expected_min_list = range.min_list_days.to_string();
    let actual_min_list = c.min_list_days.to_string();
    let expected_ic_horizon = range.ic_horizon.to_string();
    let actual_ic_horizon = c.ic_horizon.to_string();
    let actual_neutralize = c.neutralize.to_string();
    let actual_exec_price = c.exec_price.to_string();
    for (mismatch, field, expected, actual) in [
        (
            c.universe != range.universe,
            "universe",
            range.universe.as_str(),
            c.universe.as_str(),
        ),
        (
            c.benchmark != range.benchmark,
            "benchmark",
            range.benchmark.as_str(),
            c.benchmark.as_str(),
        ),
        (
            c.min_list_days != range.min_list_days,
            "min_list_days",
            expected_min_list.as_str(),
            actual_min_list.as_str(),
        ),
        (
            actual_neutralize != range.neutralize,
            "neutralize",
            range.neutralize.as_str(),
            actual_neutralize.as_str(),
        ),
        (
            actual_exec_price != range.exec_price,
            "exec_price",
            range.exec_price.as_str(),
            actual_exec_price.as_str(),
        ),
        (
            enforce_ic_horizon && c.ic_horizon != range.ic_horizon as usize,
            "ic_horizon",
            expected_ic_horizon.as_str(),
            actual_ic_horizon.as_str(),
        ),
    ] {
        if mismatch {
            return Err(FactorServiceError::InvalidInput(format!(
                "evaluation {field} {actual:?} does not match mining arena {:?} contract {expected:?}",
                range.name
            )));
        }
    }
    Ok(())
}

pub(super) fn archive_arena_eval_with_horizon_check(
    tx: &Connection,
    range: &MiningArenaRecord,
    factor: &FactorRecord,
    report: &FactorEvalReport,
    enforce_ic_horizon: bool,
) -> Result<i64> {
    if factor.expr_hash != report.expr_hash {
        return Err(FactorServiceError::Storage(format!(
            "evaluation expression hash differs from factor #{}",
            factor.id
        )));
    }
    let c = &report.config;
    check_mining_arena_contract(range, c, enforce_ic_horizon)?;
    let detail = serde_json::to_string(&StoredEvalDetail {
        scope_coverage: report.scope_coverage.clone(),
        research: report.research,
        yearly_breakdown: report.yearly_breakdown.clone(),
        monthly_breakdown: report.monthly_breakdown.clone(),
        quantiles: report.quantiles.clone(),
    })?;
    let p = &report.portfolio;
    let timestamp = now();
    let eval_id = archive!(tx, factor.id, report.eval_config_hash,
        market => "cn_a",
        bar_interval => "1d",
        fee_bps => qsuite_factor_types::eval::normalize_fee_bps(c.fee_bps),
        ts_metrics_json => Option::<String>::None,
        data_latest_date => c.data_latest_date.to_string(),
        start_date => c.start_date.to_string(),
        end_date => c.end_date.to_string(),
        trading_days => c.trading_days,
        universe => c.universe,
        benchmark => c.benchmark,
        min_list_days => c.min_list_days,
        neutralize => c.neutralize.to_string(),
        exec_price => c.exec_price.to_string(),
        truncation => c.truncation,
        decay => c.decay,
        booksize => c.booksize,
        ic_horizon => c.ic_horizon,
        param_overrides_json => report.param_overrides_json,
        ic_periods => report.ic.periods,
        ic_mean => report.ic.mean,
        ic_std => report.ic.std,
        ic_ir => report.ic.ir,
        ic_ann_ir => report.ic.annualized_ir,
        ic_t_stat => report.ic.t_stat,
        ic_win_rate => report.ic.win_rate,
        rank_ic_mean => report.rank_ic.mean,
        rank_ic_std => report.rank_ic.std,
        rank_ic_ir => report.rank_ic.ir,
        rank_ic_ann_ir => report.rank_ic.annualized_ir,
        rank_ic_t_stat => report.rank_ic.t_stat,
        rank_ic_win_rate => report.rank_ic.win_rate,
        excess_pnl => p.excess_pnl,
        total_excess_return => p.total_excess_return,
        ann_excess_return => p.ann_excess_return,
        ann_raw_return => p.ann_raw_return,
        ann_excess_vol => p.ann_excess_vol,
        ir => p.ir,
        max_drawdown => p.max_drawdown,
        max_dd_days => p.max_dd_days,
        calmar => p.calmar,
        win_days_ratio => p.win_days_ratio,
        fitness => p.fitness,
        avg_long_count => p.avg_long_count,
        avg_pool_count => p.avg_pool_count,
        one_sided_turnover => p.one_sided_turnover,
        two_sided_turnover => p.two_sided_turnover,
        margin_bps => p.margin_bps,
        limit_up_blocked_count => report.constraints.limit_up_blocked_count,
        limit_up_blocked_ratio => report.constraints.limit_up_blocked_ratio,
        limit_down_blocked_count => report.constraints.limit_down_blocked_count,
        suspended_blocked_count => report.constraints.suspended_blocked_count,
        monotonicity_corr => report.quantiles.as_ref().and_then(|q| q.monotonicity),
        top_bottom_spread_ann => report.quantiles.as_ref().map(|q| q.top_bottom_spread_ann),
        detail_json => detail,
        evaluated_at => timestamp,
    )?;
    Ok(eval_id)
}

pub(super) fn archive_eval(
    tx: &Connection,
    study: &StudyRecord,
    seq: i32,
    factor: &FactorRecord,
    report: &FactorEvalReport,
) -> Result<i64> {
    let id = factor.id;
    let eval_id = archive_seed_eval(tx, study, seq, id, &factor.expr_hash, report)?;
    if factor.status == FactorStatus::Draft
        && study.is_phase_active(production_phase_for_factor(tx, factor.kind, id)?)
    {
        tx.execute(
            "UPDATE study_factors SET status='evaluated',updated_at=?
             WHERE study_id=? AND factor_id=?",
            params![now(), study.id, id],
        )?;
    }
    Ok(eval_id)
}
fn f64_bits(v: f64) -> u64 {
    const NEG_ZERO_BITS: u64 = (-0.0_f64).to_bits();
    let bits = v.to_bits();
    if bits == NEG_ZERO_BITS {
        0.0_f64.to_bits()
    } else {
        bits
    }
}

pub(super) fn load_holdout_locked_settings(
    conn: &Connection,
    study_id: i64,
    factor_id: i64,
    holdout_seq: i32,
) -> Result<HoldoutLockedEvalSettings> {
    let locked = conn
        .query_row(
            "SELECT e.param_overrides_json, e.decay, e.truncation, e.booksize, e.ic_horizon
             FROM study_segment_evals a
             JOIN factor_evals e ON e.id = a.eval_id
             WHERE a.study_id = ?1 AND a.factor_id = ?2 AND a.segment_seq < ?3
             ORDER BY a.segment_seq DESC
             LIMIT 1",
            params![study_id, factor_id, holdout_seq],
            |r| {
                Ok(HoldoutLockedEvalSettings {
                    param_overrides_json: r.get(0)?,
                    decay: r.get::<_, i64>(1)?.try_into().unwrap_or(0),
                    truncation: r.get(2)?,
                    booksize: r.get(3)?,
                    ic_horizon: r.get::<_, i64>(4)?.try_into().unwrap_or(1),
                })
            },
        )
        .optional()?;
    Ok(locked.unwrap_or_default())
}

fn check_holdout_eval_contract(
    tx: &Connection,
    study: &StudyRecord,
    seq: i32,
    factor_id: i64,
    report: &FactorEvalReport,
) -> Result<()> {
    if study.phase_segment_seq(PhaseKind::HoldoutAudit) != Some(seq) {
        return Ok(());
    }
    let c = &report.config;
    for (mismatch, field, expected, actual) in [
        (
            c.universe != study.universe,
            "universe",
            study.universe.clone(),
            c.universe.clone(),
        ),
        (
            c.benchmark != study.benchmark,
            "benchmark",
            study.benchmark.clone(),
            c.benchmark.clone(),
        ),
        (
            c.min_list_days != study.min_list_days,
            "min_list_days",
            study.min_list_days.to_string(),
            c.min_list_days.to_string(),
        ),
        (
            c.neutralize.to_string() != study.neutralize,
            "neutralize",
            study.neutralize.clone(),
            c.neutralize.to_string(),
        ),
        (
            c.exec_price.to_string() != study.exec_price,
            "exec_price",
            study.exec_price.clone(),
            c.exec_price.to_string(),
        ),
        (
            f64_bits(c.fee_bps) != f64_bits(study.fee_bps),
            "fee_bps",
            study.fee_bps.to_string(),
            c.fee_bps.to_string(),
        ),
    ] {
        if mismatch {
            return Err(FactorServiceError::StudyBoundaryViolation(format!(
                "holdout_audit segment {seq} locks {field} to study contract {expected}, got {actual}"
            )));
        }
    }
    let locked = load_holdout_locked_settings(tx, study.id, factor_id, seq)?;
    if report.param_overrides_json != locked.param_overrides_json {
        return Err(FactorServiceError::StudyBoundaryViolation(format!(
            "holdout_audit segment {seq} locks param_overrides to {}, got {}",
            locked.param_overrides_json, report.param_overrides_json
        )));
    }
    for (mismatch, field, expected, actual) in [
        (
            c.decay != locked.decay,
            "decay",
            locked.decay.to_string(),
            c.decay.to_string(),
        ),
        (
            f64_bits(c.truncation) != f64_bits(locked.truncation),
            "truncation",
            locked.truncation.to_string(),
            c.truncation.to_string(),
        ),
        (
            f64_bits(c.booksize) != f64_bits(locked.booksize),
            "booksize",
            locked.booksize.to_string(),
            c.booksize.to_string(),
        ),
        (
            c.ic_horizon != locked.ic_horizon,
            "ic_horizon",
            locked.ic_horizon.to_string(),
            c.ic_horizon.to_string(),
        ),
    ] {
        if mismatch {
            return Err(FactorServiceError::StudyBoundaryViolation(format!(
                "holdout_audit segment {seq} locks {field} to {expected}, got {actual}"
            )));
        }
    }
    Ok(())
}

pub(super) fn upsert_eval_report(
    tx: &Connection,
    id: i64,
    expr_hash: &str,
    report: &FactorEvalReport,
) -> Result<i64> {
    if expr_hash != report.expr_hash {
        return Err(FactorServiceError::Storage(format!(
            "evaluation expression hash differs from factor #{id}"
        )));
    }
    let detail = serde_json::to_string(&StoredEvalDetail {
        scope_coverage: report.scope_coverage.clone(),
        research: report.research,
        yearly_breakdown: report.yearly_breakdown.clone(),
        monthly_breakdown: report.monthly_breakdown.clone(),
        quantiles: report.quantiles.clone(),
    })?;
    let c = &report.config;
    let p = &report.portfolio;
    let timestamp = now();
    let eval_id = archive!(tx, id, report.eval_config_hash,
        market => "cn_a",
        bar_interval => "1d",
        fee_bps => qsuite_factor_types::eval::normalize_fee_bps(c.fee_bps),
        ts_metrics_json => Option::<String>::None,
        data_latest_date => c.data_latest_date.to_string(),
        start_date => c.start_date.to_string(),
        end_date => c.end_date.to_string(),
        trading_days => c.trading_days,
        universe => c.universe,
        benchmark => c.benchmark,
        min_list_days => c.min_list_days,
        neutralize => c.neutralize.to_string(),
        exec_price => c.exec_price.to_string(),
        truncation => c.truncation,
        decay => c.decay,
        booksize => c.booksize,
        ic_horizon => c.ic_horizon,
        param_overrides_json => report.param_overrides_json,
        ic_periods => report.ic.periods,
        ic_mean => report.ic.mean,
        ic_std => report.ic.std,
        ic_ir => report.ic.ir,
        ic_ann_ir => report.ic.annualized_ir,
        ic_t_stat => report.ic.t_stat,
        ic_win_rate => report.ic.win_rate,
        rank_ic_mean => report.rank_ic.mean,
        rank_ic_std => report.rank_ic.std,
        rank_ic_ir => report.rank_ic.ir,
        rank_ic_ann_ir => report.rank_ic.annualized_ir,
        rank_ic_t_stat => report.rank_ic.t_stat,
        rank_ic_win_rate => report.rank_ic.win_rate,
        excess_pnl => p.excess_pnl,
        total_excess_return => p.total_excess_return,
        ann_excess_return => p.ann_excess_return,
        ann_raw_return => p.ann_raw_return,
        ann_excess_vol => p.ann_excess_vol,
        ir => p.ir,
        max_drawdown => p.max_drawdown,
        max_dd_days => p.max_dd_days,
        calmar => p.calmar,
        win_days_ratio => p.win_days_ratio,
        fitness => p.fitness,
        avg_long_count => p.avg_long_count,
        avg_pool_count => p.avg_pool_count,
        one_sided_turnover => p.one_sided_turnover,
        two_sided_turnover => p.two_sided_turnover,
        margin_bps => p.margin_bps,
        limit_up_blocked_count => report.constraints.limit_up_blocked_count,
        limit_up_blocked_ratio => report.constraints.limit_up_blocked_ratio,
        limit_down_blocked_count => report.constraints.limit_down_blocked_count,
        suspended_blocked_count => report.constraints.suspended_blocked_count,
        monotonicity_corr => report.quantiles.as_ref().and_then(|q|q.monotonicity),
        top_bottom_spread_ann => report.quantiles.as_ref().map(|q|q.top_bottom_spread_ann),
        detail_json => detail,
        evaluated_at => timestamp,
    )?;
    Ok(eval_id)
}

pub(super) fn archive_seed_eval(
    tx: &Connection,
    study: &StudyRecord,
    seq: i32,
    id: i64,
    expr_hash: &str,
    report: &FactorEvalReport,
) -> Result<i64> {
    if expr_hash != report.expr_hash {
        return Err(FactorServiceError::Storage(format!(
            "evaluation expression hash differs from factor #{id}"
        )));
    }
    check_holdout_eval_contract(tx, study, seq, id, report)?;
    let eval_id = upsert_eval_report(tx, id, expr_hash, report)?;
    tx.execute(
        "INSERT INTO study_segment_evals(study_id,factor_id,segment_seq,eval_id)
             VALUES(?,?,?,?)
             ON CONFLICT(study_id,factor_id,segment_seq) DO UPDATE
             SET eval_id=excluded.eval_id",
        params![study.id, id, seq, eval_id],
    )?;
    Ok(eval_id)
}

fn related(
    conn: &Connection,
    study: &StudyRecord,
    id: i64,
    from: &str,
    to: &str,
) -> Result<Vec<RelatedFactorSummary>> {
    let sql = format!(
        "SELECT f.id,f.name,sf.status,e.universe,e.ir,e.fitness,f.kind
        FROM factor_parents link JOIN factors f ON f.id=link.{to}
JOIN study_factors sf ON sf.factor_id=f.id AND sf.study_id=?2
 LEFT JOIN factor_evals e ON e.id=(SELECT a.eval_id FROM study_segment_evals a JOIN factor_evals v ON v.id=a.eval_id WHERE a.factor_id=f.id AND a.study_id=?2 AND a.segment_seq<=?3 AND (?4 IS NULL OR v.end_date<=?4)
 ORDER BY a.segment_seq DESC LIMIT 1)
        WHERE link.{from}=?1 ORDER BY f.id"
    );
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query(params![
        id,
        study.id,
        study.current_segment_seq,
        study.current_segment().and_then(|s| s.end_date.as_deref())
    ])?;
    let mut items = Vec::new();
    while let Some(row) = rows.next()? {
        items.push(RelatedFactorSummary {
            id: row.get(0)?,
            name: row.get(1)?,
            status: parse_stored(row.get(2)?)?,
            universe: row.get(3)?,
            ir: row.get(4)?,
            fitness: row.get(5)?,
            kind: parse_stored(row.get(6)?)?,
        });
    }
    Ok(items)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn global_count_follows_the_selected_eval_and_survives_empty_pages() {
        let dir = std::env::temp_dir().join(format!("qsuite-global-page-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let service = FactorService::open_pool_default(dir.join("factors.db")).unwrap();
        service.write_tx(|tx| {
            tx.execute_batch(
                "INSERT INTO factors(id,kind,source,expr_hash,created_at,updated_at) VALUES
                 (1,'gru','gru','a','t','t'),(2,'gru','gru','b','t','t'),(3,'gru','gru','c','t','t');
                 WITH scores(id,factor_id,margin) AS (VALUES (1,1,8),(2,1,0),(3,2,8))
                 INSERT INTO factor_evals(
                     id,factor_id,eval_config_hash,universe,margin_bps,data_latest_date,start_date,end_date,
                     trading_days,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,
                     param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,
                     ann_raw_return,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,
                     limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,
                     detail_json,evaluated_at)
                 SELECT id,factor_id,id,'all-stock',margin,'d','d','d',1,0,'none','open',0,0,1,1,
                        '{}',1,0,0,0,0,0,0,0,0,0,0,0,0,0,'{}','t' FROM scores;
                 INSERT INTO mining_arenas(id,name,universe,benchmark,neutralize,exec_price,start_date,end_date,created_at,updated_at)
                 VALUES(1,'pinned','all-stock','000300.SH','none','open','d','d','t','t');
                 INSERT INTO mining_arena_factors(arena_id,factor_id,eval_id,status,origin,added_at,updated_at)
                 VALUES(1,1,1,'accepted','gru','t','t');",
            )?;
            Ok(())
        }).unwrap();
        let mut q = ListFactorsQuery {
            sort: FactorSortField::Fitness,
            ..Default::default()
        };
        let all = service.list_global_factors_page(&q).unwrap();
        assert_eq!(all.total, 3);
        assert_eq!(all.items[0].eval.as_ref().unwrap().id, 2);
        assert!(all.items[2].eval.is_none());

        q.verdict = Some("pending".into());
        let pending = service.list_global_factors_page(&q).unwrap();
        assert_eq!(pending.total, 3);
        assert_eq!(pending.items.len(), pending.total);
        q.verdict = Some("keep".into());
        assert_eq!(service.list_global_factors_page(&q).unwrap().total, 0);
        q.verdict = None;
        q.universe = Some("all-stock".into());
        let universe = service.list_global_factors_page(&q).unwrap();
        assert_eq!(universe.total, 2);
        assert_eq!(universe.items.len(), 2);
        q.universe = None;
        q.research.min_margin_bps = Some(1.0);
        let filtered = service.list_global_factors_page(&q).unwrap();
        assert_eq!(filtered.total, 1);
        assert_eq!(filtered.items[0].factor.id, 2);
        q.offset = usize::MAX;
        let empty = service.list_global_factors_page(&q).unwrap();
        assert!(empty.items.is_empty());
        assert_eq!(empty.total, 1);
        assert_eq!(empty.status_counts, all.status_counts);
        assert_eq!(empty.universes, all.universes);

        q.offset = 0;
        q.universe = Some("other".into());
        let missing = service.list_global_factors_page(&q).unwrap();
        assert_eq!(missing.total, 0);
        assert!(missing.items.is_empty());
        q.arena_id = Some(1);
        let pinned = service.list_global_factors_page(&q).unwrap();
        assert_eq!(pinned.total, 1);
        assert_eq!(pinned.items[0].eval.as_ref().unwrap().id, 1);
        assert_eq!(pinned.status_counts.accepted, 1);
        drop(service);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
