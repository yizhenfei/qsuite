use super::*;
use qsuite_eval::FactorEvalReport;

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
impl FactorStore {
    pub fn save_factor_eval(
        &self,
        target: &str,
        report: &FactorEvalReport,
    ) -> Result<(FactorRecord, i64)> {
        let mut conn = self.existing_rw(target)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let id = resolve(&tx, target)?;
        let factor = record(&tx, id)?;
        let eval_id = archive_eval(&tx, &factor, report)?;
        let factor = record(&tx, id)?;
        tx.commit()?;
        Ok((factor, eval_id))
    }
    pub fn list_factors(&self, query: &ListFactorsQuery) -> Result<Vec<FactorListItem>> {
        let since = query.since.as_deref().map(normalize_since).transpose()?;
        let Some(mut conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let tx = conn.transaction()?;
        let order = match query.sort {
            FactorSortField::Id => "f.id",
            FactorSortField::Ir => "e.ir DESC NULLS LAST, f.id",
            FactorSortField::Fitness => "e.fitness DESC NULLS LAST, f.id",
            FactorSortField::RankIcIr => "e.rank_ic_ir DESC NULLS LAST, f.id",
            FactorSortField::CreatedAt => "f.created_at DESC, f.id DESC",
            FactorSortField::UpdatedAt => "f.updated_at DESC, f.id DESC",
        };
        let sql = format!(
            "SELECT f.id AS listed_id,e.* FROM factors f
            LEFT JOIN factor_evals e ON e.id=(SELECT id FROM factor_evals WHERE factor_id=f.id
                AND (?1 IS NULL OR universe=?1) ORDER BY evaluated_at DESC,id DESC LIMIT 1)
            WHERE (?1 IS NULL OR e.id IS NOT NULL) AND (?2 IS NULL OR f.status=?2)
                AND (?3 IS NULL OR f.source=?3) AND (?4 IS NULL OR f.created_at>=?4)
                AND (?5 IS NULL OR f.kind=?5)
            ORDER BY {order} LIMIT ?6"
        );
        let mut stmt = tx.prepare(&sql)?;
        let mut rows = stmt.query(params![
            query.universe,
            query.status.map(|s| s.to_string()),
            query.source.map(|s| s.to_string()),
            since,
            query.kind.map(|kind| kind.to_string()),
            i64::try_from(query.limit).unwrap_or(i64::MAX)
        ])?;
        let mut items = Vec::new();
        while let Some(row) = rows.next()? {
            let eval = row
                .get::<_, Option<i64>>("id")?
                .map(|_| FactorEvalSummary::from_row(row))
                .transpose()?;
            items.push(FactorListItem {
                factor: record(&tx, row.get("listed_id")?)?,
                eval,
            });
        }
        Ok(items)
    }
    pub fn get_factor_detail(&self, target: &str) -> Result<FactorDetail> {
        let mut conn = self
            .open_ro_if_exists()?
            .ok_or_else(|| FactorStoreError::NotFound(target.into()))?;
        let tx = conn.transaction()?;
        let id = resolve(&tx, target)?;
        let mut stmt = tx.prepare(
            "SELECT * FROM factor_evals WHERE factor_id=?1 ORDER BY evaluated_at DESC,id DESC",
        )?;
        let evals = stmt
            .query_map([id], FactorEvalSummary::from_row)?
            .collect::<rusqlite::Result<_>>()?;
        let factor = record(&tx, id)?;
        let lgbm_spec = (factor.kind == FactorKind::Lgbm)
            .then(|| lgbm::load_spec(&tx, id))
            .transpose()?;
        Ok(FactorDetail {
            factor,
            lgbm_spec,
            parents: related(&tx, id, "child_id", "parent_id")?,
            children: related(&tx, id, "parent_id", "child_id")?,
            evals,
        })
    }
}
pub(super) fn archive_eval(
    tx: &Connection,
    factor: &FactorRecord,
    report: &FactorEvalReport,
) -> Result<i64> {
    let id = factor.id;
    if factor.expr_hash != report.expr_hash {
        return Err(FactorStoreError::Storage(format!(
            "evaluation expression hash differs from factor #{id}"
        )));
    }
    let detail = serde_json::to_string(&StoredEvalDetail {
        yearly_breakdown: report.yearly_breakdown.clone(),
        quantiles: report.quantiles.clone(),
    })?;
    let c = &report.config;
    let p = &report.portfolio;
    let timestamp = now();
    let eval_id = archive!(tx,id,report.eval_config_hash,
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
        monotonicity_corr => report.quantiles.as_ref().and_then(|q|q.monotonicity_corr),
        top_bottom_spread_ann => report.quantiles.as_ref().map(|q|q.top_bottom_spread_ann),
        detail_json => detail,
        evaluated_at => timestamp,
    )?;
    if factor.status == FactorStatus::Draft {
        tx.execute(
            "UPDATE factors SET status='evaluated', updated_at=?1 WHERE id=?2",
            params![timestamp, id],
        )?;
    }
    Ok(eval_id)
}

fn related(conn: &Connection, id: i64, from: &str, to: &str) -> Result<Vec<RelatedFactorSummary>> {
    let sql = format!(
        "SELECT f.id,f.name,f.status,e.universe,e.ir,e.fitness,f.kind
        FROM factor_parents link JOIN factors f ON f.id=link.{to}
        LEFT JOIN factor_evals e ON e.id=(SELECT id FROM factor_evals WHERE factor_id=f.id
            ORDER BY evaluated_at DESC,id DESC LIMIT 1)
        WHERE link.{from}=?1 ORDER BY f.id"
    );
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query([id])?;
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
