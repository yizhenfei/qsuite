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

const FACTOR_LIST_FILTERS: &str = r"
    FROM factors f
    LEFT JOIN factor_evals e ON e.id=(SELECT id FROM factor_evals WHERE factor_id=f.id
        AND (?1 IS NULL OR universe=?1) ORDER BY evaluated_at DESC,id DESC LIMIT 1)
    WHERE (?1 IS NULL OR e.id IS NOT NULL) AND (?2 IS NULL OR f.status=?2)
        AND (?3 IS NULL OR f.source=?3) AND (?4 IS NULL OR f.created_at>=?4)
        AND (?5 IS NULL OR f.kind=?5)
        AND (?6 IS NULL OR CAST(f.id AS TEXT) LIKE ?6 ESCAPE '\'
            OR coalesce(f.name, '') LIKE ?6 ESCAPE '\'
            OR coalesce(f.description, '') LIKE ?6 ESCAPE '\'
            OR lower(coalesce(f.source_model, '')) LIKE ?6 ESCAPE '\'
            OR f.expr_toml LIKE ?6 ESCAPE '\')
";

struct FactorDetailParts<E> {
    factor: FactorRecord,
    parents: Vec<RelatedFactorSummary>,
    children: Vec<RelatedFactorSummary>,
    evals: Vec<E>,
    lgbm_spec: Option<LgbmFactorSpec>,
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
            FactorSortField::CreatedAt => format!("f.created_at {direction}, f.id {direction}"),
            FactorSortField::UpdatedAt => format!("f.updated_at {direction}, f.id {direction}"),
        };
        let sql = format!(
            "SELECT f.id AS listed_id,e.* {FACTOR_LIST_FILTERS} ORDER BY {order} LIMIT ?8 OFFSET ?7"
        );
        let filters: [&dyn rusqlite::ToSql; 6] = [
            &query.universe,
            &query.status.map(|status| status.to_string()),
            &query.source.map(|source| source.to_string()),
            &since,
            &query.kind.map(|kind| kind.to_string()),
            &query.query.as_deref().and_then(like_pattern),
        ];
        let offset = i64::try_from(query.offset).unwrap_or(i64::MAX);
        let limit = i64::try_from(query.limit).unwrap_or(i64::MAX);
        let mut stmt = tx.prepare(&sql)?;
        let mut rows = stmt.query(rusqlite::params_from_iter(
            filters
                .into_iter()
                .chain([&offset as &dyn rusqlite::ToSql, &limit]),
        ))?;
        let mut page = FactorPage::default();
        while let Some(row) = rows.next()? {
            let eval = row
                .get::<_, Option<i64>>("id")?
                .map(|_| FactorEvalSummary::from_row(row))
                .transpose()?;
            page.items.push(FactorListItem {
                factor: record(&tx, row.get("listed_id")?)?,
                eval,
            });
        }
        if include_metadata {
            page.total = tx.query_row(
                &format!("SELECT count(*) {FACTOR_LIST_FILTERS}"),
                filters,
                |row| row.get(0),
            )?;
            page.universes = tx
                .prepare("SELECT DISTINCT universe FROM factor_evals ORDER BY universe")?
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            page.status_counts = status_counts(&tx)?;
        }
        Ok(page)
    }

    pub fn get_factor_detail(&self, target: &str) -> Result<FactorDetail> {
        let parts = self.read_factor_detail(target, |row| Ok(FactorEvalSummary::from_row(row)?))?;
        Ok(FactorDetail {
            factor: parts.factor,
            parents: parts.parents,
            children: parts.children,
            evals: parts.evals,
            lgbm_spec: parts.lgbm_spec,
        })
    }

    pub fn get_factor_full_detail(&self, target: &str) -> Result<FactorFullDetail> {
        let parts = self.read_factor_detail(target, |row| {
            let detail_json: String = row.get("detail_json")?;
            Ok(FactorEvalWithDetail {
                summary: FactorEvalSummary::from_row(row)?,
                detail: serde_json::from_str(&detail_json)?,
            })
        })?;
        Ok(FactorFullDetail {
            factor: parts.factor,
            parents: parts.parents,
            children: parts.children,
            evals: parts.evals,
            lgbm_spec: parts.lgbm_spec,
        })
    }

    fn read_factor_detail<E>(
        &self,
        target: &str,
        read_eval: impl Fn(&rusqlite::Row<'_>) -> Result<E>,
    ) -> Result<FactorDetailParts<E>> {
        let mut conn = self
            .open_ro_if_exists()?
            .ok_or_else(|| FactorStoreError::NotFound(target.into()))?;
        let tx = conn.transaction()?;
        let id = resolve(&tx, target)?;
        let mut stmt = tx.prepare(
            "SELECT * FROM factor_evals WHERE factor_id=?1 ORDER BY evaluated_at DESC,id DESC",
        )?;
        let mut rows = stmt.query([id])?;
        let mut evals = Vec::new();
        while let Some(row) = rows.next()? {
            evals.push(read_eval(row)?);
        }
        let factor = record(&tx, id)?;
        let lgbm_spec = (factor.kind == FactorKind::Lgbm)
            .then(|| lgbm::load_spec(&tx, id))
            .transpose()?;
        Ok(FactorDetailParts {
            factor,
            lgbm_spec,
            parents: related(&tx, id, "child_id", "parent_id")?,
            children: related(&tx, id, "parent_id", "child_id")?,
            evals,
        })
    }
}

fn like_pattern(keyword: &str) -> Option<String> {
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

fn status_counts(conn: &Connection) -> Result<FactorStatusCounts> {
    let mut counts = FactorStatusCounts::default();
    let mut stmt = conn.prepare("SELECT status, count(*) FROM factors GROUP BY status")?;
    let mut rows = stmt.query([])?;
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
