use super::{BacktestStore, Result};
use crate::{
    BacktestRunSummary, BacktestStoreError as Error, StoredBacktestTrade, types::equity_from_row,
    workbench::*,
};
use rusqlite::{Connection, OptionalExtension, params, params_from_iter};
use std::collections::{BTreeMap, HashSet};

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

fn curve(db: &Connection, id: i64) -> Result<Vec<qsuite_backtest_types::DailyEquityRow>> {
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
    pub fn list_equity_curves_by_run_ids_in_study(
        &self,
        study: i64,
        max: i32,
        run_ids: &[i64],
    ) -> Result<BTreeMap<i64, Vec<qsuite_backtest_types::DailyEquityRow>>> {
        let mut unique = Vec::with_capacity(run_ids.len());
        let mut seen = HashSet::with_capacity(run_ids.len());
        for &id in run_ids {
            if seen.insert(id) {
                unique.push(id);
            }
        }
        if unique.is_empty() {
            return Ok(BTreeMap::new());
        }
        let db = self.pool.read();
        let tx = db.unchecked_transaction()?;
        let mut out: BTreeMap<i64, Vec<qsuite_backtest_types::DailyEquityRow>> = BTreeMap::new();
        // Chunk IN (...) clauses so arbitrarily large queries stay under SQLite's variable limit.
        for chunk in unique.chunks(500) {
            let placeholders = std::iter::repeat_n("?", chunk.len())
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!(
                "SELECT e.*
                 FROM backtest_equity e
                 INNER JOIN backtest_runs r ON r.id = e.run_id
                 WHERE r.study_id = ? AND r.segment_seq <= ? AND e.run_id IN ({placeholders})
                 ORDER BY e.run_id ASC, e.trade_date ASC"
            );
            let mut bind: Vec<rusqlite::types::Value> = Vec::with_capacity(2 + chunk.len());
            bind.push(study.into());
            bind.push(max.into());
            for &id in chunk {
                bind.push(id.into());
            }
            let mut stmt = tx.prepare(&sql)?;
            let rows = stmt.query_map(params_from_iter(bind), |r| {
                Ok((r.get::<_, i64>("run_id")?, equity_from_row(r)?))
            })?;
            for row in rows {
                let (run_id, entry) = row?;
                out.entry(run_id).or_default().push(entry);
            }
        }
        Ok(out)
    }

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

    pub fn list_experiments_page_in_study(
        &self,
        study: i64,
        max: i32,
        filter: &BacktestListFilter,
        limit: usize,
        offset: usize,
    ) -> Result<BacktestExperimentPage> {
        let norm_tags =
            qsuite_core::meta::normalize_tags(&filter.tags).map_err(Error::InvalidInput)?;
        let conn = self.pool.read();
        let tx = conn.unchecked_transaction()?;
        let runs = load_filtered_runs(&tx, study, max, filter, &norm_tags)?;
        let mut groups: std::collections::BTreeMap<String, Vec<BacktestRunSummary>> =
            std::collections::BTreeMap::new();
        let mut singles: Vec<BacktestRunSummary> = Vec::new();
        for run in runs {
            if let Some(gid) = run.phase_group_id.clone() {
                groups.entry(gid).or_default().push(run);
            } else {
                singles.push(run);
            }
        }
        let mut rows = Vec::with_capacity(groups.len() + singles.len());
        for (gid, mut members) in groups {
            members.sort_by_key(|r| (r.phase_offset.unwrap_or(0), r.id));
            rows.push(build_group_experiment_row(gid, &members));
        }
        for run in singles {
            rows.push(build_single_experiment_row(&run));
        }
        sort_experiment_rows(&mut rows, filter.sort);
        let total = rows.len();
        let items = rows.into_iter().skip(offset).take(limit).collect();
        Ok(BacktestExperimentPage { items, total })
    }

    pub fn list_runs_page_in_study_filtered(
        &self,
        study: i64,
        max: i32,
        filter: &BacktestListFilter,
        limit: usize,
        offset: usize,
    ) -> Result<BacktestRunPage> {
        let norm_tags =
            qsuite_core::meta::normalize_tags(&filter.tags).map_err(Error::InvalidInput)?;
        let conn = self.pool.read();
        let tx = conn.unchecked_transaction()?;
        let mut runs = load_filtered_runs(&tx, study, max, filter, &norm_tags)?;
        sort_run_summaries(&mut runs, filter.sort);
        let total = runs.len();
        let items = runs.into_iter().skip(offset).take(limit).collect();
        Ok(BacktestRunPage { items, total })
    }

    pub fn resolve_target_in_study(
        &self,
        study: i64,
        max: i32,
        target: &str,
    ) -> Result<ResolvedBacktestTarget> {
        let conn = self.pool.read();
        let tx = conn.unchecked_transaction()?;
        resolve_target_in(&tx, study, max, target)
    }

    pub fn update_target_meta_in_study(
        &self,
        study: i64,
        max: i32,
        target: &str,
        input: &UpdateBacktestMetaInput,
    ) -> Result<ResolvedBacktestTarget> {
        let norm_note = match &input.note {
            Some(opt) => Some(
                qsuite_core::meta::normalize_note(opt.as_deref()).map_err(Error::InvalidInput)?,
            ),
            None => None,
        };
        self.pool.write_tx(|tx| {
            if tx
                .prepare_cached("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='studies'")?
                .exists([])?
            {
                let row: Option<(String, String)> = tx
                    .query_row("SELECT name, status FROM studies WHERE id=?1", [study], |r| {
                        Ok((r.get(0)?, r.get(1)?))
                    })
                    .optional()?;
                if let Some((name, status)) = row
                    && status != "active"
                {
                    return Err(Error::Conflict(format!(
                        "study {name} is {status} and read-only"
                    )));
                }
            }
            let resolved = resolve_target_in(tx, study, max, target)?;
            let now_ts = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
            match resolved {
                ResolvedBacktestTarget::Single { run, .. } => {
                    let next_tags = qsuite_core::meta::apply_tag_delta(
                        &run.tags,
                        &input.add_tags,
                        &input.remove_tags,
                    )
                    .map_err(Error::InvalidInput)?;
                    let next_note = match &norm_note {
                        Some(n) => n.clone(),
                        None => run.note.clone(),
                    };
                    let next_archived = match input.archived {
                        Some(true) => run.archived_at.clone().or(Some(now_ts.clone())),
                        Some(false) => None,
                        None => run.archived_at.clone(),
                    };
                    tx.execute(
                        "UPDATE backtest_runs SET tags_json=?1, note=?2, archived_at=?3 WHERE id=?4",
                        params![
                            serde_json::to_string(&next_tags)?,
                            next_note,
                            next_archived,
                            run.id
                        ],
                    )?;
                }
                ResolvedBacktestTarget::Group {
                    group_id, phases, ..
                } => {
                    let base_tags = phases.first().map_or(&[][..], |r| r.tags.as_slice());
                    let next_tags = qsuite_core::meta::apply_tag_delta(
                        base_tags,
                        &input.add_tags,
                        &input.remove_tags,
                    )
                    .map_err(Error::InvalidInput)?;
                    let tags_json = serde_json::to_string(&next_tags)?;
                    let base_note = phases.first().and_then(|r| r.note.clone());
                    let next_note = match &norm_note {
                        Some(n) => n.clone(),
                        None => base_note,
                    };
                    let existing_archived = phases.first().and_then(|r| r.archived_at.clone());
                    let next_archived = match input.archived {
                        Some(true) => existing_archived.or(Some(now_ts.clone())),
                        Some(false) => None,
                        None => existing_archived,
                    };
                    tx.execute(
                        "UPDATE backtest_runs SET tags_json=?1, note=?2, archived_at=?3
                         WHERE study_id=?4 AND segment_seq<=?5 AND phase_group_id=?6",
                        params![tags_json, next_note, next_archived, study, max, group_id],
                    )?;
                }
            }
            resolve_target_in(tx, study, max, target)
        })
    }
}

fn load_filtered_runs(
    tx: &Connection,
    study: i64,
    max: i32,
    filter: &BacktestListFilter,
    norm_tags: &[String],
) -> Result<Vec<BacktestRunSummary>> {
    let search = filter.query.as_deref().unwrap_or_default().trim();
    let sql = format!(
        "SELECT r.*, {RUN_TASK_SUBQUERY}
         FROM backtest_runs r
         WHERE r.study_id=?1
           AND r.segment_seq<=?2
           AND (?3 IS NULL OR r.segment_seq=?3)
           AND (?4 = 1 OR r.archived_at IS NULL)
           AND (?5 = '' OR instr(lower(COALESCE(r.name, '')), lower(?5))>0
                OR instr(lower(COALESCE(r.group_name, '')), lower(?5))>0
                OR instr(lower(r.strategy_name), lower(?5))>0
                OR instr(lower(COALESCE(r.note, '')), lower(?5))>0)
         ORDER BY r.id DESC"
    );
    let rows = tx
        .prepare(&sql)?
        .query_map(
            params![
                study,
                max,
                filter.segment_seq,
                i32::from(filter.include_archived),
                search
            ],
            |r| {
                Ok((
                    BacktestRunSummary::from_row(r)?,
                    r.get::<_, Option<i64>>("resolved_task_id")?,
                ))
            },
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let strat_filter = filter
        .strategy
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let factor_filter = filter
        .factor
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let mut out = Vec::with_capacity(rows.len());
    for (summary, resolved) in rows {
        let run = decode_summary_pair(summary, resolved)?;
        if !norm_tags.is_empty() && !norm_tags.iter().all(|t| run.tags.contains(t)) {
            continue;
        }
        if let Some(sf) = strat_filter {
            let matched = sf
                .parse::<i64>()
                .ok()
                .is_some_and(|id| run.strategy_id == Some(id))
                || run.strategy_name.eq_ignore_ascii_case(sf)
                || run
                    .strategy_name
                    .to_ascii_lowercase()
                    .contains(&sf.to_ascii_lowercase());
            if !matched {
                continue;
            }
        }
        if let Some(ff) = factor_filter {
            let matched = if let Ok(fid) = ff.parse::<i64>() {
                run.factor_bindings.iter().any(|b| b.factor_id == fid)
            } else {
                run.factor_bindings.iter().any(|b| {
                    b.factor_name
                        .as_deref()
                        .is_some_and(|n| n.eq_ignore_ascii_case(ff))
                })
            };
            if !matched {
                continue;
            }
        }
        out.push(run);
    }
    Ok(out)
}

#[allow(clippy::float_arithmetic)]
fn summarize_metric(values: impl Iterator<Item = (u8, Option<f64>)>) -> MetricSummary {
    let mut iter =
        values.filter_map(|(offset, v)| v.filter(|x| x.is_finite()).map(|x| (offset, x)));
    let Some(first) = iter.next() else {
        return MetricSummary::default();
    };
    let (mut low, mut high) = (first, first);
    let (mut n, mut mean, mut m2) = (1usize, first.1, 0.0_f64);
    for pair in iter {
        if pair.1 < low.1 {
            low = pair;
        }
        if pair.1 > high.1 {
            high = pair;
        }
        n += 1;
        let delta = pair.1 - mean;
        mean += delta / n as f64;
        m2 += delta * (pair.1 - mean);
    }
    MetricSummary {
        count: n,
        mean: Some(mean),
        stddev: Some((m2 / n as f64).sqrt()),
        min: Some(low.1),
        max: Some(high.1),
        spread: Some(high.1 - low.1),
        min_offset: Some(low.0),
        max_offset: Some(high.0),
    }
}

fn capacity_wan_of(run: &BacktestRunSummary) -> Option<f64> {
    use rust_decimal::prelude::ToPrimitive;
    run.holdings_attribution
        .as_ref()?
        .capacity_wan
        .and_then(|d| d.to_f64())
        .filter(|v| v.is_finite())
}

fn build_single_experiment_row(run: &BacktestRunSummary) -> BacktestExperimentRow {
    BacktestExperimentRow {
        kind: "single".into(),
        id: run.id.to_string(),
        run_id: Some(run.id),
        group_id: None,
        name: run.name.clone(),
        strategy_name: run.strategy_name.clone(),
        segment_seq: run.segment_seq,
        start_date: run.start_date.clone(),
        end_date: run.end_date.clone(),
        tags: run.tags.clone(),
        note: run.note.clone(),
        archived_at: run.archived_at.clone(),
        phases_completed: 1,
        phases_expected: 1,
        cagr: summarize_metric(std::iter::once((0, run.metrics.cagr))),
        sharpe: summarize_metric(std::iter::once((0, run.metrics.sharpe))),
        max_drawdown: summarize_metric(std::iter::once((0, Some(run.metrics.max_drawdown)))),
        calmar: summarize_metric(std::iter::once((0, run.metrics.calmar))),
        turnover: summarize_metric(std::iter::once((0, run.metrics.turnover))),
        capacity_wan: capacity_wan_of(run),
        config: run.config.clone(),
        created_at: run.created_at.clone(),
        member_run_ids: vec![run.id],
        max_run_id: run.id,
    }
}

fn build_group_experiment_row(
    group_id: String,
    members: &[BacktestRunSummary],
) -> BacktestExperimentRow {
    let first = &members[0];
    let latest = members.iter().max_by_key(|r| r.id).unwrap_or(first);
    let expected = members
        .iter()
        .filter_map(|r| r.phase_count.map(usize::from))
        .max()
        .unwrap_or(members.len());
    let mut tags_set = std::collections::BTreeSet::new();
    for m in members {
        tags_set.extend(m.tags.iter().cloned());
    }
    let capacity_wan = members.iter().filter_map(capacity_wan_of).reduce(f64::min);
    let all_archived = members.iter().all(|m| m.archived_at.is_some());
    let archived_at = all_archived
        .then(|| members.iter().filter_map(|m| m.archived_at.clone()).max())
        .flatten();
    let display_name = first
        .group_name
        .clone()
        .or_else(|| members.iter().find_map(|m| m.group_name.clone()))
        .or_else(|| first.name.clone());
    let start_date = members
        .iter()
        .map(|m| m.start_date.as_str())
        .min()
        .unwrap_or("")
        .to_owned();
    let end_date = members
        .iter()
        .map(|m| m.end_date.as_str())
        .max()
        .unwrap_or("")
        .to_owned();
    BacktestExperimentRow {
        kind: "phase_group".into(),
        id: group_id.clone(),
        run_id: None,
        group_id: Some(group_id),
        name: display_name,
        strategy_name: first.strategy_name.clone(),
        segment_seq: first.segment_seq,
        start_date,
        end_date,
        tags: tags_set.into_iter().collect(),
        note: members.iter().find_map(|m| m.note.clone()),
        archived_at,
        phases_completed: members.len(),
        phases_expected: expected,
        cagr: summarize_metric(
            members
                .iter()
                .map(|r| (r.phase_offset.unwrap_or(0), r.metrics.cagr)),
        ),
        sharpe: summarize_metric(
            members
                .iter()
                .map(|r| (r.phase_offset.unwrap_or(0), r.metrics.sharpe)),
        ),
        max_drawdown: summarize_metric(
            members
                .iter()
                .map(|r| (r.phase_offset.unwrap_or(0), Some(r.metrics.max_drawdown))),
        ),
        calmar: summarize_metric(
            members
                .iter()
                .map(|r| (r.phase_offset.unwrap_or(0), r.metrics.calmar)),
        ),
        turnover: summarize_metric(
            members
                .iter()
                .map(|r| (r.phase_offset.unwrap_or(0), r.metrics.turnover)),
        ),
        capacity_wan,
        config: first.config.clone(),
        created_at: latest.created_at.clone(),
        member_run_ids: members.iter().map(|m| m.id).collect(),
        max_run_id: latest.id,
    }
}

fn cmp_opt_desc(a: Option<f64>, b: Option<f64>) -> std::cmp::Ordering {
    match (a.filter(|v| v.is_finite()), b.filter(|v| v.is_finite())) {
        (Some(x), Some(y)) => y.total_cmp(&x),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    }
}

fn cmp_opt_asc(a: Option<f64>, b: Option<f64>) -> std::cmp::Ordering {
    match (a.filter(|v| v.is_finite()), b.filter(|v| v.is_finite())) {
        (Some(x), Some(y)) => x.total_cmp(&y),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    }
}

fn sort_experiment_rows(rows: &mut [BacktestExperimentRow], sort: BacktestExperimentSort) {
    rows.sort_by(|a, b| {
        let ord = match sort {
            BacktestExperimentSort::Created => b.max_run_id.cmp(&a.max_run_id),
            BacktestExperimentSort::Sharpe => cmp_opt_desc(a.sharpe.mean, b.sharpe.mean),
            BacktestExperimentSort::Calmar => cmp_opt_desc(a.calmar.mean, b.calmar.mean),
            BacktestExperimentSort::Cagr => cmp_opt_desc(a.cagr.mean, b.cagr.mean),
            BacktestExperimentSort::Maxdd => cmp_opt_asc(a.max_drawdown.mean, b.max_drawdown.mean),
        };
        ord.then_with(|| b.max_run_id.cmp(&a.max_run_id))
    });
}

fn sort_run_summaries(rows: &mut [BacktestRunSummary], sort: BacktestExperimentSort) {
    rows.sort_by(|a, b| {
        let ord = match sort {
            BacktestExperimentSort::Created => b.id.cmp(&a.id),
            BacktestExperimentSort::Sharpe => cmp_opt_desc(a.metrics.sharpe, b.metrics.sharpe),
            BacktestExperimentSort::Calmar => cmp_opt_desc(a.metrics.calmar, b.metrics.calmar),
            BacktestExperimentSort::Cagr => cmp_opt_desc(a.metrics.cagr, b.metrics.cagr),
            BacktestExperimentSort::Maxdd => {
                cmp_opt_asc(Some(a.metrics.max_drawdown), Some(b.metrics.max_drawdown))
            }
        };
        ord.then_with(|| b.id.cmp(&a.id))
    });
}

fn fetch_group_members(
    tx: &Connection,
    study: i64,
    max: i32,
    group_id: &str,
) -> Result<Vec<BacktestRunSummary>> {
    let rows = tx
        .prepare(&format!(
            "SELECT r.*, {RUN_TASK_SUBQUERY}
             FROM backtest_runs r
             WHERE r.study_id=?1 AND r.segment_seq<=?2 AND r.phase_group_id=?3
             ORDER BY COALESCE(r.phase_offset, 0) ASC, r.id ASC"
        ))?
        .query_map(params![study, max, group_id], |r| {
            Ok((
                BacktestRunSummary::from_row(r)?,
                r.get::<_, Option<i64>>("resolved_task_id")?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    rows.into_iter()
        .map(|(s, t)| decode_summary_pair(s, t))
        .collect()
}

fn resolve_target_in(
    tx: &Connection,
    study: i64,
    max: i32,
    raw_target: &str,
) -> Result<ResolvedBacktestTarget> {
    let target = raw_target.trim();
    if target.is_empty() {
        return Err(Error::InvalidInput(
            "backtest target cannot be empty".into(),
        ));
    }
    let normalized = target.strip_prefix('#').unwrap_or(target);
    if !normalized.is_empty()
        && normalized.bytes().all(|b| b.is_ascii_digit())
        && let Ok(id) = normalized.parse::<i64>()
        && id > 0
    {
        let run = visible(tx, study, max, id)?;
        let summary = build_single_experiment_row(&run);
        return Ok(ResolvedBacktestTarget::Single {
            run: Box::new(run),
            summary,
        });
    }

    let group_probe = target
        .strip_prefix("g:")
        .unwrap_or(target)
        .to_ascii_lowercase();
    let is_hex = !group_probe.is_empty()
        && (8..=32).contains(&group_probe.len())
        && group_probe.bytes().all(|b| b.is_ascii_hexdigit());
    if is_hex {
        let mut stmt = if group_probe.len() == 32 {
            tx.prepare(
                "SELECT DISTINCT phase_group_id FROM backtest_runs
                 WHERE study_id=?1 AND segment_seq<=?2 AND phase_group_id=?3
                 ORDER BY phase_group_id",
            )?
        } else {
            tx.prepare(
                "SELECT DISTINCT phase_group_id FROM backtest_runs
                 WHERE study_id=?1 AND segment_seq<=?2 AND phase_group_id LIKE ?3 || '%'
                 ORDER BY phase_group_id",
            )?
        };
        let matched: Vec<String> = stmt
            .query_map(params![study, max, group_probe], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        match matched.as_slice() {
            [gid] => {
                let phases = fetch_group_members(tx, study, max, gid)?;
                let summary = build_group_experiment_row(gid.clone(), &phases);
                let name = summary.name.clone();
                return Ok(ResolvedBacktestTarget::Group {
                    group_id: gid.clone(),
                    name,
                    summary,
                    phases,
                });
            }
            [] if group_probe.len() == 32 => {
                return Err(Error::NotFound(format!("backtest group {group_probe}")));
            }
            [] => {}
            many => {
                return Err(Error::Conflict(format!(
                    "ambiguous group prefix '{target}' matches {} groups: {}",
                    many.len(),
                    many.join(", ")
                )));
            }
        }
    }

    // Exact match on group_name (distinct phase_group_id) and single run name.
    let mut group_ids: Vec<String> = tx
        .prepare(
            "SELECT DISTINCT phase_group_id FROM backtest_runs
             WHERE study_id=?1 AND segment_seq<=?2
               AND phase_group_id IS NOT NULL
               AND group_name=?3
             ORDER BY phase_group_id",
        )?
        .query_map(params![study, max, target], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    group_ids.dedup();
    let single_ids: Vec<i64> = tx
        .prepare(
            "SELECT id FROM backtest_runs
             WHERE study_id=?1 AND segment_seq<=?2 AND name=?3
             ORDER BY id",
        )?
        .query_map(params![study, max, target], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;

    match (group_ids.as_slice(), single_ids.as_slice()) {
        ([gid], []) => {
            let phases = fetch_group_members(tx, study, max, gid)?;
            let summary = build_group_experiment_row(gid.clone(), &phases);
            let name = summary.name.clone();
            Ok(ResolvedBacktestTarget::Group {
                group_id: gid.clone(),
                name,
                summary,
                phases,
            })
        }
        ([], [id]) => {
            let run = visible(tx, study, max, *id)?;
            let summary = build_single_experiment_row(&run);
            Ok(ResolvedBacktestTarget::Single {
                run: Box::new(run),
                summary,
            })
        }
        ([], []) => Err(Error::NotFound(format!("backtest '{target}'"))),
        (gs, ss) => {
            let mut candidates = Vec::new();
            for g in gs {
                candidates.push(format!("g:{}", &g[..g.len().min(8)]));
            }
            for s in ss {
                candidates.push(format!("#{s}"));
            }
            Err(Error::Conflict(format!(
                "ambiguous backtest name '{target}' matches: {}",
                candidates.join(", ")
            )))
        }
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
