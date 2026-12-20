use super::{BacktestStore, Result};
use crate::{
    BacktestRunSummary, BacktestStoreError as Error, StoredBacktestTrade, types::equity_from_row,
    workbench::*,
};
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::HashSet;

fn visible(db: &Connection, study: i64, max: i32, id: i64) -> Result<BacktestRunSummary> {
    db.query_row(
        "SELECT * FROM backtest_runs WHERE study_id=? AND segment_seq<=? AND id=?",
        params![study, max, id],
        BacktestRunSummary::from_row,
    )
    .optional()?
    .ok_or_else(|| Error::NotFound(format!("run {id}")))
}

fn curve(db: &Connection, id: i64) -> Result<Vec<qsuite_factor_types::backtest::DailyEquityRow>> {
    Ok(db
        .prepare("SELECT * FROM backtest_equity WHERE run_id=? ORDER BY trade_date")?
        .query_map([id], equity_from_row)?
        .collect::<rusqlite::Result<_>>()?)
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
        let filter = "FROM backtest_runs
             WHERE study_id=?1
             AND segment_seq<=?2
             AND (?3 IS NULL OR segment_seq=?3)
             AND (instr(lower(name), lower(?4))>0 OR instr(lower(strategy_name), lower(?4))>0)";
        let search = query.unwrap_or_default().trim();
        let total = tx.query_row(
            &format!("SELECT count(*) {filter}"),
            params![study, max, segment, search],
            |r| r.get(0),
        )?;
        let items = tx
            .prepare(&format!(
                "SELECT * {filter} ORDER BY id DESC LIMIT ?5 OFFSET ?6"
            ))?
            .query_map(
                params![study, max, segment, search, limit, offset],
                BacktestRunSummary::from_row,
            )?
            .collect::<rusqlite::Result<_>>()?;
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
    pub fn get_run_detail_in_study(
        &self,
        study: i64,
        max: i32,
        id: i64,
    ) -> Result<BacktestRunDetail> {
        let conn = self.pool.read();
        let tx = conn.unchecked_transaction()?;
        let (summary, build_seq, frozen_source_code, trade_count) = tx
            .query_row(
                "SELECT r.*, b.build_seq, b.source_code,(SELECT count(*)
             FROM backtest_trades
             WHERE run_id=r.id) AS trade_count
             FROM backtest_runs r
             LEFT JOIN strategy_builds b ON b.id=r.strategy_build_id
             WHERE r.study_id=?
             AND r.segment_seq<=?
             AND r.id=?",
                params![study, max, id],
                |r| {
                    Ok((
                        BacktestRunSummary::from_row(r)?,
                        r.get("build_seq")?,
                        r.get("source_code")?,
                        r.get("trade_count")?,
                    ))
                },
            )
            .optional()?
            .ok_or_else(|| Error::NotFound(format!("run {id}")))?;
        Ok(BacktestRunDetail {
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
