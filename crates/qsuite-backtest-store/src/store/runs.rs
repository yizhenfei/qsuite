use super::{BacktestStore, Result};
use crate::{
    BacktestRunSummary, BacktestStoreError as Error, StoredBacktestTrade, types::equity_from_row,
    workbench::*,
};
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::HashSet;

const RUN_TASK_SUBQUERY: &str = "(SELECT CASE
        WHEN count(bt.task_id) = 0 THEN NULL
        WHEN count(bt.task_id) = 1 THEN min(bt.task_id)
        ELSE -1
    END
    FROM backtest_tasks bt
    INNER JOIN tasks tk ON tk.task_id = bt.task_id
    WHERE bt.run_id = r.id
      AND bt.study_id = r.study_id
      AND bt.segment_seq = r.segment_seq
      AND tk.kind = 'backtest'
      AND tk.study_id = r.study_id) AS resolved_task_id";

fn decode_summary_pair(
    summary: BacktestRunSummary,
    resolved: Option<i64>,
) -> Result<BacktestRunSummary> {
    if resolved == Some(-1) {
        return Err(Error::Conflict(format!(
            "multiple backtest tasks linked to run {}",
            summary.id
        )));
    }
    Ok(BacktestRunSummary {
        task_id: resolved,
        ..summary
    })
}

fn visible(db: &Connection, study: i64, max: i32, id: i64) -> Result<BacktestRunSummary> {
    let pair = db
        .query_row(
            &format!(
                "SELECT r.*, {RUN_TASK_SUBQUERY}
                 FROM backtest_runs r
                 WHERE r.study_id=? AND r.segment_seq<=? AND r.id=?"
            ),
            params![study, max, id],
            |r| {
                Ok((
                    BacktestRunSummary::from_row(r)?,
                    r.get::<_, Option<i64>>("resolved_task_id")?,
                ))
            },
        )
        .optional()?
        .ok_or_else(|| Error::NotFound(format!("run {id}")))?;
    decode_summary_pair(pair.0, pair.1)
}

fn curve(db: &Connection, id: i64) -> Result<Vec<qsuite_factor_types::backtest::DailyEquityRow>> {
    Ok(db
        .prepare("SELECT * FROM backtest_equity WHERE run_id=? ORDER BY trade_date")?
        .query_map([id], equity_from_row)?
        .collect::<rusqlite::Result<_>>()?)
}
fn json_num_expr(path: &str) -> String {
    format!(
        "CASE WHEN typeof(json_extract(r.metrics_json, '{path}')) IN ('integer', 'real') \
         THEN json_extract(r.metrics_json, '{path}') ELSE NULL END"
    )
}

fn order_by_sql(sort: BacktestRunSort, order: SortOrder) -> String {
    let dir = match order {
        SortOrder::Asc => "ASC",
        SortOrder::Desc => "DESC",
    };
    let expr = match sort {
        BacktestRunSort::Id => return format!("r.id {dir}"),
        BacktestRunSort::CreatedAt => return format!("r.created_at {dir}, r.id DESC"),
        BacktestRunSort::AnnualizedReturn => json_num_expr("$.annualized_return"),
        BacktestRunSort::AnnualizedExcessReturn => json_num_expr("$.annualized_excess_return"),
        BacktestRunSort::SharpeRatio => json_num_expr("$.sharpe_ratio"),
        BacktestRunSort::SortinoRatio => json_num_expr("$.sortino_ratio"),
        BacktestRunSort::MaxDrawdown => json_num_expr("$.max_drawdown"),
        BacktestRunSort::CalmarRatio => json_num_expr("$.calmar_ratio"),
        BacktestRunSort::AnnualizedTurnover => json_num_expr("$.annualized_turnover"),
        BacktestRunSort::TotalFills => json_num_expr("$.total_fills"),
        BacktestRunSort::TotalFundingPnl => "CAST(r.total_funding_pnl AS REAL)".to_owned(),
    };
    format!("CASE WHEN ({expr}) IS NULL THEN 1 ELSE 0 END ASC, ({expr}) {dir}, r.id DESC")
}

impl BacktestStore {
    pub fn list_runs_page_in_study(
        &self,
        study: i64,
        max: i32,
        segment: Option<i32>,
        query: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<BacktestRunPage> {
        self.list_runs_page_in_study_with_options(
            study,
            max,
            &BacktestRunListQuery {
                segment,
                strategy_id: None,
                query,
                sort: BacktestRunSort::Id,
                order: SortOrder::Desc,
                limit,
                offset,
            },
        )
    }

    pub fn list_runs_page_in_study_with_options(
        &self,
        study: i64,
        max: i32,
        opts: &BacktestRunListQuery<'_>,
    ) -> Result<BacktestRunPage> {
        let conn = self.pool.read();
        let tx = conn.unchecked_transaction()?;
        let filter = "FROM backtest_runs r
             WHERE r.study_id=?1
             AND r.segment_seq<=?2
             AND (?3 IS NULL OR r.segment_seq=?3)
             AND (?4 IS NULL OR r.strategy_id=?4)
             AND (?5='' OR instr(lower(coalesce(r.name, '')), lower(?5))>0
                 OR instr(lower(r.strategy_name), lower(?5))>0
                 OR instr(lower(r.factor_bindings_json), lower(?5))>0
                 OR instr(lower(r.params_json), lower(?5))>0
                 OR instr(CAST(r.id AS TEXT), ?5)>0)";
        let search = opts.query.unwrap_or_default().trim();
        let total = tx.query_row(
            &format!("SELECT count(*) {filter}"),
            params![study, max, opts.segment, opts.strategy_id, search],
            |r| r.get(0),
        )?;
        let order_sql = order_by_sql(opts.sort, opts.order);
        let rows = tx
            .prepare(&format!(
                "SELECT r.*, {RUN_TASK_SUBQUERY} {filter} ORDER BY {order_sql} LIMIT ?6 OFFSET ?7"
            ))?
            .query_map(
                params![
                    study,
                    max,
                    opts.segment,
                    opts.strategy_id,
                    search,
                    opts.limit,
                    opts.offset
                ],
                |r| {
                    Ok((
                        BacktestRunSummary::from_row(r)?,
                        r.get::<_, Option<i64>>("resolved_task_id")?,
                    ))
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let items = rows
            .into_iter()
            .map(|(summary, resolved)| decode_summary_pair(summary, resolved))
            .collect::<Result<Vec<_>>>()?;
        let strategies = tx
            .prepare(
                "SELECT DISTINCT r.strategy_id, r.strategy_name
                 FROM backtest_runs r
                 WHERE r.study_id=?1
                   AND r.segment_seq<=?2
                   AND (?3 IS NULL OR r.segment_seq=?3)
                   AND r.strategy_id IS NOT NULL
                 ORDER BY r.strategy_name ASC, r.strategy_id ASC",
            )?
            .query_map(params![study, max, opts.segment], |r| {
                Ok(BacktestRunStrategyOption {
                    id: r.get(0)?,
                    name: r.get(1)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(BacktestRunPage {
            items,
            total,
            strategies,
        })
    }

    pub fn get_run_summary_in_study(
        &self,
        study: i64,
        max: i32,
        id: i64,
    ) -> Result<BacktestRunSummary> {
        visible(&self.pool.read(), study, max, id)
    }

    pub fn list_run_summaries_by_ids_in_study(
        &self,
        study: i64,
        max: i32,
        ids: &[i64],
    ) -> Result<Vec<BacktestRunSummary>> {
        if !(1..=257).contains(&ids.len()) {
            return Err(Error::InvalidInput(
                "summary query requires 1 to 257 distinct run IDs".into(),
            ));
        }
        let unique: HashSet<i64> = ids.iter().copied().collect();
        if unique.len() != ids.len() {
            return Err(Error::InvalidInput(
                "summary query requires distinct run IDs".into(),
            ));
        }
        let conn = self.pool.read();
        let tx = conn.unchecked_transaction()?;
        let mut params_vec: Vec<rusqlite::types::Value> = vec![study.into(), max.into()];
        let mut placeholders = Vec::with_capacity(ids.len());
        for &id in ids {
            params_vec.push(id.into());
            placeholders.push(format!("?{}", params_vec.len()));
        }
        let sql = format!(
            "SELECT r.*, {RUN_TASK_SUBQUERY}
             FROM backtest_runs r
             WHERE r.study_id = ?1
               AND r.segment_seq <= ?2
               AND r.id IN ({})",
            placeholders.join(",")
        );
        let rows = tx
            .prepare(&sql)?
            .query_map(rusqlite::params_from_iter(params_vec), |r| {
                Ok((
                    BacktestRunSummary::from_row(r)?,
                    r.get::<_, Option<i64>>("resolved_task_id")?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut by_id = std::collections::HashMap::with_capacity(rows.len());
        for (summary, resolved) in rows {
            let summary = decode_summary_pair(summary, resolved)?;
            by_id.insert(summary.id, summary);
        }
        ids.iter()
            .map(|id| {
                by_id
                    .remove(id)
                    .ok_or_else(|| Error::NotFound(format!("run {id}")))
            })
            .collect()
    }
    pub fn get_run_detail_in_study(
        &self,
        study: i64,
        max: i32,
        id: i64,
    ) -> Result<BacktestRunDetail> {
        let conn = self.pool.read();
        let tx = conn.unchecked_transaction()?;
        let (summary, resolved, build_seq, frozen_source_code, trade_count) = tx
            .query_row(
                &format!(
                    "SELECT r.*, {RUN_TASK_SUBQUERY}, b.build_seq, b.source_code,(SELECT count(*)
                 FROM backtest_trades
                 WHERE run_id=r.id) AS trade_count
                 FROM backtest_runs r
                 LEFT JOIN strategy_builds b ON b.id=r.strategy_build_id
                 WHERE r.study_id=?
                 AND r.segment_seq<=?
                 AND r.id=?"
                ),
                params![study, max, id],
                |r| {
                    Ok((
                        BacktestRunSummary::from_row(r)?,
                        r.get::<_, Option<i64>>("resolved_task_id")?,
                        r.get("build_seq")?,
                        r.get("source_code")?,
                        r.get("trade_count")?,
                    ))
                },
            )
            .optional()?
            .ok_or_else(|| Error::NotFound(format!("run {id}")))?;
        let summary = decode_summary_pair(summary, resolved)?;
        let task_id = summary.task_id;
        Ok(BacktestRunDetail {
            task_id,
            summary,
            build_seq,
            frozen_source_code,
            trade_count,
            equity_curve: curve(&tx, id)?,
        })
    }
    #[allow(clippy::too_many_arguments)]
    pub fn list_run_trades_in_study(
        &self,
        study: i64,
        max: i32,
        id: i64,
        query: Option<&str>,
        side: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<BacktestTradePage> {
        let conn = self.pool.read();
        let tx = conn.unchecked_transaction()?;
        visible(&tx, study, max, id)?;
        let filter = "FROM backtest_trades
             WHERE run_id=?1
             AND instr(lower(security_id), lower(?2))>0
             AND (?3 IS NULL OR side=?3 COLLATE NOCASE)";
        let search = query.unwrap_or_default().trim();
        let total = tx.query_row(
            &format!("SELECT count(*) {filter}"),
            params![id, search, side],
            |r| r.get(0),
        )?;
        let items = tx
            .prepare(&format!(
                "SELECT * {filter} ORDER BY trade_date,id LIMIT ?4 OFFSET ?5"
            ))?
            .query_map(
                params![id, search, side, limit, offset],
                StoredBacktestTrade::from_row,
            )?
            .collect::<rusqlite::Result<_>>()?;
        Ok(BacktestTradePage { items, total })
    }

    pub fn delete_run_in_study(
        &self,
        study: i64,
        editable: i32,
        id: i64,
    ) -> Result<BacktestRunSummary> {
        self.pool
            .write_tx(|tx| Self::delete_run_in_study_in(tx, study, editable, id))
    }
    pub fn delete_run_in_study_in(
        tx: &Connection,
        study: i64,
        editable: i32,
        id: i64,
    ) -> Result<BacktestRunSummary> {
        let run = tx
            .query_row(
                "SELECT * FROM backtest_runs WHERE study_id=? AND id=?",
                [study, id],
                BacktestRunSummary::from_row,
            )
            .optional()?
            .ok_or_else(|| Error::NotFound(format!("run {id}")))?;
        if run.segment_seq != Some(editable) {
            return Err(Error::Conflict(format!(
                "run {id} is outside the editable segment"
            )));
        }
        tx.execute("DELETE FROM backtest_runs WHERE id=?", [id])?;

        Ok(run)
    }

    pub fn compare_runs_in_study(
        &self,
        study: i64,
        max: i32,
        ids: &[i64],
    ) -> Result<Vec<BacktestCompareItem>> {
        if !(2..=4).contains(&ids.len()) || ids.iter().collect::<HashSet<_>>().len() != ids.len() {
            return Err(Error::InvalidInput(
                "comparison requires 2 to 4 distinct run IDs".into(),
            ));
        }
        let conn = self.pool.read();
        let tx = conn.unchecked_transaction()?;
        ids.iter()
            .map(|&id| {
                let summary = visible(&tx, study, max, id)?;
                let build_seq = summary
                    .strategy_build_id
                    .map(|b| {
                        tx.query_row(
                            "SELECT build_seq FROM strategy_builds WHERE id=?",
                            [b],
                            |r| r.get(0),
                        )
                    })
                    .transpose()?;
                Ok(BacktestCompareItem {
                    summary,
                    build_seq,
                    equity_curve: curve(&tx, id)?,
                })
            })
            .collect()
    }
}
