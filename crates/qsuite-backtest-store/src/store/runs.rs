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
fn segment_strategies(
    tx: &Connection,
    study: i64,
    segment: i32,
    require_source: bool,
) -> Result<Vec<BacktestStrategyOption>> {
    let extra = if require_source {
        "AND r.source_run_id IS NOT NULL"
    } else {
        "AND r.strategy_build_id IS NOT NULL"
    };
    let sql = format!(
        "SELECT DISTINCT s.id, s.name
         FROM backtest_runs r
         INNER JOIN strategies s ON s.id = r.strategy_id
         WHERE r.study_id = ?1 AND r.segment_seq = ?2 {extra}
         ORDER BY s.name ASC, s.id ASC"
    );
    Ok(tx
        .prepare(&sql)?
        .query_map(params![study, segment], |r| {
            Ok(BacktestStrategyOption {
                id: r.get(0)?,
                name: r.get(1)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?)
}

fn run_order_clause(alias: &str, sort: BacktestRunSort, order: BacktestSortOrder) -> String {
    let dir = match order {
        BacktestSortOrder::Asc => "ASC",
        BacktestSortOrder::Desc => "DESC",
    };
    match sort {
        BacktestRunSort::Id => format!("{alias}.id {dir}"),
        BacktestRunSort::CreatedAt => format!("{alias}.created_at {dir}, {alias}.id DESC"),
        BacktestRunSort::TotalFundingPnl => {
            format!("CAST({alias}.total_funding_pnl AS REAL) {dir} NULLS LAST, {alias}.id DESC")
        }
        BacktestRunSort::TotalFills => {
            format!(
                "CAST(json_extract({alias}.metrics_json, '$.total_fills') AS INTEGER) {dir} NULLS LAST, {alias}.id DESC"
            )
        }
        field => {
            let expr = match field {
                BacktestRunSort::AnnualizedReturn => {
                    format!(
                        "coalesce(json_extract({alias}.metrics_json, '$.cagr'), json_extract({alias}.metrics_json, '$.annualized_return'))"
                    )
                }
                BacktestRunSort::AnnualizedExcessReturn => {
                    format!("json_extract({alias}.metrics_json, '$.annualized_excess_return')")
                }
                BacktestRunSort::SharpeRatio => {
                    format!(
                        "coalesce(json_extract({alias}.metrics_json, '$.sharpe'), json_extract({alias}.metrics_json, '$.sharpe_ratio'))"
                    )
                }
                BacktestRunSort::MaxDrawdown => {
                    format!("json_extract({alias}.metrics_json, '$.max_drawdown')")
                }
                BacktestRunSort::CalmarRatio => {
                    format!(
                        "coalesce(json_extract({alias}.metrics_json, '$.calmar'), json_extract({alias}.metrics_json, '$.calmar_ratio'))"
                    )
                }
                BacktestRunSort::AnnualizedTurnover => {
                    format!(
                        "coalesce(json_extract({alias}.metrics_json, '$.turnover'), json_extract({alias}.metrics_json, '$.annualized_turnover'))"
                    )
                }
                BacktestRunSort::Id
                | BacktestRunSort::CreatedAt
                | BacktestRunSort::TotalFills
                | BacktestRunSort::TotalFundingPnl => {
                    format!("json_extract({alias}.metrics_json, '$.created_at')")
                }
            };
            format!("CAST({expr} AS REAL) {dir} NULLS LAST, {alias}.id DESC")
        }
    }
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
        let conn = self.pool.read();
        let tx = conn.unchecked_transaction()?;
        let filter = "FROM backtest_runs r
             WHERE r.study_id=?1
             AND r.segment_seq<=?2
             AND (?3 IS NULL OR r.segment_seq=?3)
             AND (instr(lower(r.name), lower(?4))>0 OR instr(lower(r.strategy_name), lower(?4))>0)";
        let search = query.unwrap_or_default().trim();
        let total = tx.query_row(
            &format!("SELECT count(*) {filter}"),
            params![study, max, segment, search],
            |r| r.get(0),
        )?;
        let rows = tx
            .prepare(&format!(
                "SELECT r.*, {RUN_TASK_SUBQUERY} {filter} ORDER BY r.id DESC LIMIT ?5 OFFSET ?6"
            ))?
            .query_map(params![study, max, segment, search, limit, offset], |r| {
                Ok((
                    BacktestRunSummary::from_row(r)?,
                    r.get::<_, Option<i64>>("resolved_task_id")?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let items = rows
            .into_iter()
            .map(|(summary, resolved)| decode_summary_pair(summary, resolved))
            .collect::<Result<Vec<_>>>()?;
        Ok(BacktestRunPage { items, total })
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
        if run.source_run_id.is_some() {
            return Err(Error::Conflict(
                "样本外验收回测记录已锁定留痕，不可删除".into(),
            ));
        }
        if run.segment_seq != Some(editable) {
            return Err(Error::Conflict(format!(
                "run {id} is outside the editable segment"
            )));
        }
        tx.execute("DELETE FROM backtest_runs WHERE id=?", [id])?;

        Ok(run)
    }

    pub fn count_runs_in_segment_in(db: &Connection, study: i64, segment: i32) -> Result<usize> {
        Ok(db.query_row(
            "SELECT count(*) FROM backtest_runs WHERE study_id=?1 AND segment_seq=?2",
            params![study, segment],
            |r| r.get(0),
        )?)
    }

    pub fn load_upstream_replay_source(
        &self,
        study: i64,
        bt_segment: i32,
        source_run_id: i64,
    ) -> Result<UpstreamReplaySource> {
        let conn = self.pool.read();
        let tx = conn.unchecked_transaction()?;
        let (summary, resolved) = tx
            .query_row(
                &format!(
                    "SELECT r.*, {RUN_TASK_SUBQUERY}
                     FROM backtest_runs r
                     WHERE r.study_id=?1 AND r.segment_seq=?2 AND r.id=?3"
                ),
                params![study, bt_segment, source_run_id],
                |r| {
                    Ok((
                        BacktestRunSummary::from_row(r)?,
                        r.get::<_, Option<i64>>("resolved_task_id")?,
                    ))
                },
            )
            .optional()?
            .ok_or_else(|| {
                Error::NotFound(format!("上游策略回测段未找到可重放记录 #{source_run_id}"))
            })?;
        let run = decode_summary_pair(summary, resolved)?;
        let persisted_request = if let Some(tid) = run.task_id {
            tx.query_row(
                "SELECT request_json FROM backtest_tasks WHERE task_id=?1 AND study_id=?2",
                params![tid, study],
                |r| crate::types::json_column::<BacktestTaskRequest>(r, "request_json"),
            )
            .optional()?
        } else {
            None
        };
        Ok(UpstreamReplaySource {
            run,
            persisted_request,
        })
    }

    pub fn list_holdout_candidates_in_study(
        &self,
        study: i64,
        bt_segment: i32,
        holdout_segment: i32,
        query: &ListHoldoutBacktestsQuery,
    ) -> Result<HoldoutBacktestCandidatePage> {
        let conn = self.pool.read();
        let tx = conn.unchecked_transaction()?;
        let strategies = segment_strategies(&tx, study, bt_segment, false)?;
        let search = query.query.as_deref().unwrap_or_default().trim();
        let filter = "FROM backtest_runs r
            WHERE r.study_id = ?1
              AND r.segment_seq = ?2
              AND r.strategy_build_id IS NOT NULL
              AND (?3 IS NULL OR r.strategy_id = ?3)
              AND (?4 = ''
                   OR CAST(r.id AS TEXT) = ?4
                   OR instr(lower(coalesce(r.name, '')), lower(?4)) > 0
                   OR instr(lower(r.strategy_name), lower(?4)) > 0
                   OR instr(lower(r.factor_bindings_json), lower(?4)) > 0)";
        let total: usize = tx.query_row(
            &format!("SELECT count(*) {filter}"),
            params![study, bt_segment, query.strategy_id, search],
            |r| r.get(0),
        )?;
        let order_sql = run_order_clause("r", query.sort, query.order);
        let sql = format!(
            "SELECT r.*, {RUN_TASK_SUBQUERY}, b.build_seq,
                (SELECT h.id FROM backtest_runs h
                 WHERE h.study_id = ?1 AND h.segment_seq = ?5 AND h.source_run_id = r.id
                 LIMIT 1) AS holdout_run_id,
                (SELECT bt.task_id FROM backtest_tasks bt
                 INNER JOIN tasks tk ON tk.task_id = bt.task_id
                 WHERE bt.study_id = ?1 AND bt.segment_seq = ?5 AND bt.source_run_id = r.id
                   AND tk.status IN ('queued','running','pausing','paused','cancelling')
                 ORDER BY bt.task_id DESC LIMIT 1) AS active_task_id
             {filter}
             LEFT JOIN strategy_builds b ON b.id = r.strategy_build_id
             ORDER BY {order_sql}
             LIMIT ?6 OFFSET ?7"
        );
        // Note: LEFT JOIN must precede WHERE in SQLite; rewrite with explicit FROM + LEFT JOIN + WHERE.
        let _ = sql;
        let query_sql = format!(
            "SELECT r.*, {RUN_TASK_SUBQUERY}, b.build_seq,
                (SELECT h.id FROM backtest_runs h
                 WHERE h.study_id = ?1 AND h.segment_seq = ?5 AND h.source_run_id = r.id
                 LIMIT 1) AS holdout_run_id,
                (SELECT bt.task_id FROM backtest_tasks bt
                 INNER JOIN tasks tk ON tk.task_id = bt.task_id
                 WHERE bt.study_id = ?1 AND bt.segment_seq = ?5 AND bt.source_run_id = r.id
                   AND tk.status IN ('queued','running','pausing','paused','cancelling')
                 ORDER BY bt.task_id DESC LIMIT 1) AS active_task_id
             FROM backtest_runs r
             LEFT JOIN strategy_builds b ON b.id = r.strategy_build_id
             WHERE r.study_id = ?1
               AND r.segment_seq = ?2
               AND r.strategy_build_id IS NOT NULL
               AND (?3 IS NULL OR r.strategy_id = ?3)
               AND (?4 = ''
                    OR CAST(r.id AS TEXT) = ?4
                    OR instr(lower(coalesce(r.name, '')), lower(?4)) > 0
                    OR instr(lower(r.strategy_name), lower(?4)) > 0
                    OR instr(lower(r.factor_bindings_json), lower(?4)) > 0)
             ORDER BY {order_sql}
             LIMIT ?6 OFFSET ?7"
        );
        let rows = tx
            .prepare(&query_sql)?
            .query_map(
                params![
                    study,
                    bt_segment,
                    query.strategy_id,
                    search,
                    holdout_segment,
                    query.limit,
                    query.offset
                ],
                |r| {
                    Ok((
                        BacktestRunSummary::from_row(r)?,
                        r.get::<_, Option<i64>>("resolved_task_id")?,
                        r.get::<_, Option<i64>>("build_seq")?,
                        r.get::<_, Option<i64>>("holdout_run_id")?,
                        r.get::<_, Option<i64>>("active_task_id")?,
                    ))
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut items = Vec::with_capacity(rows.len());
        for (summary, resolved, build_seq, holdout_run_id, active_task_id) in rows {
            items.push(HoldoutBacktestCandidateItem {
                upstream: decode_summary_pair(summary, resolved)?,
                build_seq,
                holdout_run_id,
                active_task_id,
            });
        }
        Ok(HoldoutBacktestCandidatePage {
            items,
            total,
            strategies,
        })
    }

    pub fn list_holdout_pairs_in_study(
        &self,
        study: i64,
        holdout_segment: i32,
        query: &ListHoldoutBacktestsQuery,
    ) -> Result<HoldoutBacktestPairPage> {
        let conn = self.pool.read();
        let tx = conn.unchecked_transaction()?;
        let strategies = segment_strategies(&tx, study, holdout_segment, true)?;
        let search = query.query.as_deref().unwrap_or_default().trim();
        let where_sql = "WHERE r.study_id = ?1
              AND r.segment_seq = ?2
              AND r.source_run_id IS NOT NULL
              AND (?3 IS NULL OR r.strategy_id = ?3)
              AND (?4 = ''
                   OR CAST(r.id AS TEXT) = ?4
                   OR CAST(u.id AS TEXT) = ?4
                   OR instr(lower(coalesce(r.name, '')), lower(?4)) > 0
                   OR instr(lower(coalesce(u.name, '')), lower(?4)) > 0
                   OR instr(lower(r.strategy_name), lower(?4)) > 0
                   OR instr(lower(r.factor_bindings_json), lower(?4)) > 0)";
        let total: usize = tx.query_row(
            &format!(
                "SELECT count(*)
                 FROM backtest_runs r
                 INNER JOIN backtest_runs u ON u.id = r.source_run_id
                 {where_sql}"
            ),
            params![study, holdout_segment, query.strategy_id, search],
            |r| r.get(0),
        )?;
        let order_sql = run_order_clause("r", query.sort, query.order);
        let sql = format!(
            "SELECT r.*, {RUN_TASK_SUBQUERY}, b.build_seq
             FROM backtest_runs r
             INNER JOIN backtest_runs u ON u.id = r.source_run_id
             LEFT JOIN strategy_builds b ON b.id = r.strategy_build_id
             {where_sql}
             ORDER BY {order_sql}
             LIMIT ?5 OFFSET ?6"
        );
        let rows = tx
            .prepare(&sql)?
            .query_map(
                params![
                    study,
                    holdout_segment,
                    query.strategy_id,
                    search,
                    query.limit,
                    query.offset
                ],
                |r| {
                    Ok((
                        BacktestRunSummary::from_row(r)?,
                        r.get::<_, Option<i64>>("resolved_task_id")?,
                        r.get::<_, Option<i64>>("build_seq")?,
                    ))
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut items = Vec::with_capacity(rows.len());
        for (summary, resolved, build_seq) in rows {
            let holdout = decode_summary_pair(summary, resolved)?;
            let src_id = holdout
                .source_run_id
                .ok_or_else(|| Error::Conflict("missing source_run_id on holdout run".into()))?;
            let upstream = visible(&tx, study, holdout_segment, src_id)?;
            items.push(HoldoutBacktestPairItem {
                holdout,
                upstream,
                build_seq,
            });
        }
        Ok(HoldoutBacktestPairPage {
            items,
            total,
            strategies,
        })
    }

    pub fn get_holdout_pair_detail_in_study(
        &self,
        study: i64,
        holdout_segment: i32,
        holdout_run_id: i64,
    ) -> Result<HoldoutBacktestPairDetail> {
        let holdout = self.get_run_detail_in_study(study, holdout_segment, holdout_run_id)?;
        if holdout.summary.segment_seq != Some(holdout_segment) {
            return Err(Error::NotFound(format!(
                "holdout run {holdout_run_id} not in segment {holdout_segment}"
            )));
        }
        let src_id = holdout.summary.source_run_id.ok_or_else(|| {
            Error::InvalidInput(format!("run {holdout_run_id} is not a holdout replay"))
        })?;
        let conn = self.pool.read();
        let tx = conn.unchecked_transaction()?;
        let upstream_summary = visible(&tx, study, holdout_segment, src_id)?;
        Ok(HoldoutBacktestPairDetail {
            upstream: BacktestCompareItem {
                summary: upstream_summary,
                build_seq: holdout.build_seq,
                equity_curve: curve(&tx, src_id)?,
            },
            holdout,
        })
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_order_clause_coalesces_canonical_and_legacy_keys() {
        for (sort, expected) in [
            (BacktestRunSort::Id, "r.id DESC"),
            (BacktestRunSort::CreatedAt, "r.created_at DESC, r.id DESC"),
            (BacktestRunSort::AnnualizedReturn, "$.cagr"),
            (
                BacktestRunSort::AnnualizedExcessReturn,
                "$.annualized_excess_return",
            ),
            (BacktestRunSort::SharpeRatio, "$.sharpe"),
            (BacktestRunSort::MaxDrawdown, "$.max_drawdown"),
            (BacktestRunSort::CalmarRatio, "$.calmar"),
            (BacktestRunSort::AnnualizedTurnover, "$.turnover"),
            (BacktestRunSort::TotalFills, "$.total_fills"),
            (BacktestRunSort::TotalFundingPnl, "total_funding_pnl"),
        ] {
            let sql = run_order_clause("r", sort, BacktestSortOrder::Desc);
            assert!(sql.contains(expected), "{sort:?}: {sql}");
        }
        assert!(
            run_order_clause("r", BacktestRunSort::SharpeRatio, BacktestSortOrder::Asc)
                .contains("ASC")
        );
    }
}
