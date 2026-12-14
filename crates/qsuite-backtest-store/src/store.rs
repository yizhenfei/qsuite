use std::{
    fs::{File, create_dir_all},
    io::{BufWriter, Write},
    path::Path,
};

use qsuite_backtest::{
    BacktestResult,
    report::{export_equity_csv, report_config, write_csv},
};
use qsuite_storage::sqlite::{self, Migration, SqliteConfig};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

use crate::{
    BacktestRunSummary, BacktestStoreError, StoredBacktestRun, StoredBacktestTrade,
    types::equity_from_row,
};

mod runs;
mod strategies;
mod tasks;
pub use strategies::valid_strategy_slot;

fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
}
const NAMESPACE: &str = "backtest";
pub const BACKTEST_MIGRATIONS: &[Migration] = &[
    Migration {
        namespace: NAMESPACE,
        version: 1,
        name: "init_backtests",
        sql: include_str!("schema_v2.sql"),
    },
    Migration {
        namespace: NAMESPACE,
        version: 2,
        name: "backtest_study_binding",
        sql: include_str!("backtest_study_binding.sql"),
    },
    Migration {
        namespace: NAMESPACE,
        version: 3,
        name: "strategy_workbench",
        sql: include_str!("schema_v3.sql"),
    },
];
type Result<T> = std::result::Result<T, BacktestStoreError>;

#[derive(Debug)]
pub struct BacktestStore {
    conn: Connection,
}

impl BacktestStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_config(path, &SqliteConfig::default())
    }

    pub fn open_with_config(path: impl AsRef<Path>, config: &SqliteConfig) -> Result<Self> {
        let mut conn = sqlite::open_read_write(path.as_ref(), config)?;
        sqlite::migrate(&mut conn, NAMESPACE, BACKTEST_MIGRATIONS)?;
        Ok(Self { conn })
    }

    pub fn save_run(
        &self,
        name: Option<&str>,
        plugin_sha256: &str,
        result: &BacktestResult,
    ) -> Result<BacktestRunSummary> {
        self.save_run_in_study(None, None, name, plugin_sha256, result)
    }

    pub fn save_run_in_study(
        &self,
        study_id: Option<i64>,
        segment_seq: Option<i32>,
        name: Option<&str>,
        plugin_sha256: &str,
        result: &BacktestResult,
    ) -> Result<BacktestRunSummary> {
        self.save_run_with_lineage(
            study_id,
            segment_seq,
            name,
            plugin_sha256,
            None,
            None,
            &[],
            result,
        )
    }
    #[allow(clippy::too_many_arguments)]
    pub fn save_run_with_lineage(
        &self,
        study_id: Option<i64>,
        segment_seq: Option<i32>,
        name: Option<&str>,
        plugin_sha256: &str,
        strategy_id: Option<i64>,
        strategy_build_id: Option<i64>,
        factor_bindings: &[crate::BacktestFactorBinding],
        result: &BacktestResult,
    ) -> Result<BacktestRunSummary> {
        let config = &result.config;
        let meta = &result.strategy_meta;
        let config_json = serde_json::to_string(&report_config(config))?;
        let params_json = serde_json::to_string(&result.params)?;
        let metrics_json = serde_json::to_string(&result.metrics)?;
        let created_at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);

        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        let strategy_id = if let Some(build) = strategy_build_id {
            let (owner, hash): (i64, String) = tx
                .query_row(
                    "SELECT strategy_id,plugin_sha256 FROM strategy_builds WHERE id=?",
                    [build],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?
                .ok_or_else(|| BacktestStoreError::NotFound(format!("build {build}")))?;
            if strategy_id.is_some_and(|id| id != owner) || hash != plugin_sha256 {
                return Err(BacktestStoreError::InvalidInput(
                    "strategy or plugin does not match build".into(),
                ));
            }
            Some(owner)
        } else {
            strategy_id
        };
        let changed = tx.execute(
            "INSERT INTO backtest_runs (
                name, strategy_name, strategy_version, strategy_description, plugin_sha256,
                start_date, end_date, data_latest_date, benchmark, initial_cash, final_equity,
                config_json, params_json, metrics_json, created_at, study_id, segment_seq,strategy_id,strategy_build_id,factor_bindings_json
             ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20)
             ON CONFLICT(name) DO NOTHING",
            params![
                name,
                meta.name,
                meta.version,
                meta.description,
                plugin_sha256,
                config.start_date.to_string(),
                config.end_date.to_string(),
                result.data_latest_date.to_string(),
                config.benchmark.map(|id| id.to_string()),
                config.initial_cash.to_string(),
                result.metrics.final_equity.to_string(),
                config_json,
                params_json,
                metrics_json,
                created_at,
                study_id,
                segment_seq,strategy_id,strategy_build_id,serde_json::to_string(factor_bindings)?,
            ],
        )?;
        if changed == 0 {
            return Err(BacktestStoreError::DuplicateName(
                name.unwrap_or_default().into(),
            ));
        }

        let id = tx.last_insert_rowid();
        {
            let mut insert = tx.prepare(
                "INSERT INTO backtest_equity (
                    run_id, trade_date, cash, market_value, total_equity, daily_return,
                    benchmark_close, benchmark_nav, drawdown, position_count, turnover_amount
                 ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
            )?;
            for row in &result.equity_curve {
                insert.execute(params![
                    id,
                    row.trade_date.to_string(),
                    row.cash.to_string(),
                    row.market_value.to_string(),
                    row.total_equity.to_string(),
                    row.daily_return,
                    row.benchmark_close.map(|close| close.to_string()),
                    row.benchmark_nav,
                    row.drawdown,
                    row.position_count,
                    row.turnover_amount.to_string(),
                ])?;
            }
        }
        {
            let mut insert = tx.prepare(
                "INSERT INTO backtest_trades (
                    run_id, order_id, trade_date, security_id, side, qty, price, amount,
                    commission, stamp_duty, transfer_fee, slippage_cost
                 ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
            )?;
            for trade in &result.fills {
                insert.execute(params![
                    id,
                    trade.order_id,
                    trade.trade_date.to_string(),
                    trade.symbol.to_string(),
                    format!("{:?}", trade.side),
                    trade.qty,
                    trade.price.to_string(),
                    trade.amount.to_string(),
                    trade.commission.to_string(),
                    trade.stamp_duty.to_string(),
                    trade.transfer_fee.to_string(),
                    trade.slippage_cost.to_string(),
                ])?;
            }
        }

        let summary = tx.query_row(
            "SELECT * FROM backtest_runs WHERE id = ?1",
            [id],
            BacktestRunSummary::from_row,
        )?;
        tx.commit()?;
        Ok(summary)
    }

    pub fn list_runs(&self, limit: Option<usize>) -> Result<Vec<BacktestRunSummary>> {
        let limit = limit.map_or(-1, |limit| i64::try_from(limit).unwrap_or(i64::MAX));
        let mut stmt = self
            .conn
            .prepare("SELECT * FROM backtest_runs ORDER BY id DESC LIMIT ?1")?;
        Ok(stmt
            .query_map([limit], BacktestRunSummary::from_row)?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn list_runs_in_study(
        &self,
        study_id: i64,
        max_segment_seq: Option<i32>,
        limit: Option<usize>,
    ) -> Result<Vec<BacktestRunSummary>> {
        let limit = limit.map_or(-1, |limit| i64::try_from(limit).unwrap_or(i64::MAX));
        let mut stmt = self.conn.prepare("SELECT * FROM backtest_runs WHERE study_id = ?1 AND (?2 IS NULL OR segment_seq <= ?2) ORDER BY id DESC LIMIT ?3")?;
        Ok(stmt
            .query_map(
                params![study_id, max_segment_seq, limit],
                BacktestRunSummary::from_row,
            )?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn compare_runs(&self, a: &str, b: &str) -> Result<[BacktestRunSummary; 2]> {
        let tx = self.conn.unchecked_transaction()?;
        let summaries = [resolve(&tx, a)?, resolve(&tx, b)?];
        tx.commit()?;
        Ok(summaries)
    }

    pub fn get_run(&self, target: &str) -> Result<StoredBacktestRun> {
        let tx = self.conn.unchecked_transaction()?;
        let summary = resolve(&tx, target)?;
        let equity_curve = tx
            .prepare("SELECT * FROM backtest_equity WHERE run_id = ?1 ORDER BY trade_date")?
            .query_map([summary.id], equity_from_row)?
            .collect::<rusqlite::Result<_>>()?;
        let trades = tx
            .prepare("SELECT * FROM backtest_trades WHERE run_id = ?1 ORDER BY trade_date, id")?
            .query_map([summary.id], StoredBacktestTrade::from_row)?
            .collect::<rusqlite::Result<_>>()?;
        tx.commit()?;
        Ok(StoredBacktestRun {
            summary,
            equity_curve,
            trades,
        })
    }

    pub fn delete_run(&self, target: &str) -> Result<BacktestRunSummary> {
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        let summary = resolve(&tx, target)?;
        tx.execute("DELETE FROM backtest_runs WHERE id = ?1", [summary.id])?;
        tx.commit()?;
        Ok(summary)
    }

    pub fn export_run(&self, target: &str, out_dir: &Path) -> Result<BacktestRunSummary> {
        let run = self.get_run(target)?;
        create_dir_all(out_dir)?;
        let mut summary = BufWriter::new(File::create(out_dir.join("summary.json"))?);
        serde_json::to_writer_pretty(&mut summary, &run.summary)?;
        writeln!(summary)?;
        summary.flush()?;
        export_equity_csv(&run.equity_curve, out_dir)?;
        write_csv(
            out_dir,
            "trades.csv",
            "order_id,trade_date,security_id,side,qty,price,amount,commission,stamp_duty,transfer_fee,slippage_cost",
            run.trades.into_iter().map(StoredBacktestTrade::csv_row),
        )?;
        Ok(run.summary)
    }
}

fn resolve(conn: &Connection, target: &str) -> Result<BacktestRunSummary> {
    if let Ok(id) = target.parse::<i64>()
        && let Some(run) = conn
            .query_row(
                "SELECT * FROM backtest_runs WHERE id = ?1",
                [id],
                BacktestRunSummary::from_row,
            )
            .optional()?
    {
        return Ok(run);
    }
    conn.query_row(
        "SELECT * FROM backtest_runs WHERE name = ?1",
        [target],
        BacktestRunSummary::from_row,
    )
    .optional()?
    .ok_or_else(|| BacktestStoreError::NotFound(target.into()))
}
