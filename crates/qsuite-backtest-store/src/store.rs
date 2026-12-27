use std::{
    fs::{File, create_dir_all},
    io::{BufWriter, Write},
    path::Path,
};

use qsuite_backtest_types::{BacktestRunInput, DailyEquityRow, write_csv_rows, write_equity_csv};

fn export_equity_csv(equity: &[DailyEquityRow], dir: &Path) -> std::io::Result<()> {
    let mut file = BufWriter::new(File::create(dir.join("equity.csv"))?);
    write_equity_csv(equity, &mut file)
}

fn write_csv<const N: usize>(
    dir: &Path,
    name: &str,
    header: &str,
    rows: impl IntoIterator<Item = [String; N]>,
) -> std::io::Result<()> {
    let mut file = BufWriter::new(File::create(dir.join(name))?);
    write_csv_rows(&mut file, header, rows)
}
use qsuite_storage::sqlite::{self, Migration, SqliteConfig, SqlitePool};
use rusqlite::{Connection, OptionalExtension, params};

use crate::{
    BacktestRunSummary, BacktestStoreError, StoredBacktestRun, StoredBacktestTrade,
    types::equity_from_row,
};

mod archive;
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
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 1,
        name: "init_backtests",
        sql: include_str!("schema_v2.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 2,
        name: "backtest_study_binding",
        sql: include_str!("backtest_study_binding.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 3,
        name: "strategy_workbench",
        sql: include_str!("schema_v3.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 4,
        name: "strategy_source_builds",
        sql: "ALTER TABLE strategy_builds DROP COLUMN artifact_rel_path;
              ALTER TABLE strategy_builds DROP COLUMN plugin_sha256;
              ALTER TABLE strategy_builds DROP COLUMN abi_version;",
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 5,
        name: "backtest_run_timing",
        sql: "ALTER TABLE backtest_runs ADD COLUMN timing_json TEXT;",
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 6,
        name: "backtest_archive_chunks",
        sql: "CREATE TABLE backtest_archives(
             run_id INTEGER PRIMARY KEY REFERENCES backtest_runs(id) ON DELETE CASCADE,
             position_parts INTEGER NOT NULL CHECK(position_parts>0),
             log_parts INTEGER NOT NULL CHECK(log_parts>0)
             );
             CREATE TABLE backtest_archive_chunks(
             run_id INTEGER NOT NULL REFERENCES backtest_archives(run_id) ON DELETE CASCADE,
             part INTEGER NOT NULL CHECK(part>=0),
             blob_sha256 TEXT NOT NULL CHECK(length(blob_sha256)=64),
             PRIMARY KEY(run_id,part)
             ) WITHOUT ROWID;",
    },
    Migration {
        disable_foreign_keys: true,
        namespace: NAMESPACE,
        version: 7,
        name: "converge_backtest_tasks",
        sql: "",
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 8,
        name: "backtest_tasks_run_lookup",
        sql: "CREATE INDEX IF NOT EXISTS idx_backtest_tasks_run_lookup
              ON backtest_tasks(run_id, study_id, segment_seq)
              WHERE run_id IS NOT NULL;",
    },
    Migration {
        disable_foreign_keys: true,
        namespace: NAMESPACE,
        version: 9,
        name: "multi_market_crypto",
        sql: include_str!("schema_v9.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 10,
        name: "holdout_replay_lineage",
        sql: include_str!("schema_v10.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 11,
        name: "experiment_assets_and_phase_groups",
        sql: include_str!("schema_v11.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 12,
        name: "backtest_tasks_phase_group_id",
        sql: include_str!("schema_v12.sql"),
    },
];
type Result<T> = std::result::Result<T, BacktestStoreError>;

#[derive(Debug, Clone)]
pub struct BacktestStore {
    pool: SqlitePool,
}

fn reject_partial_shared_upgrade(conn: &Connection) -> Result<()> {
    let has_shared: bool = conn
        .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='jobs'")?
        .exists([])?;
    if !has_shared {
        return Ok(());
    }
    let has_migrations: bool = conn
        .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='schema_migrations'")?
        .exists([])?;
    let jobs_converged = has_migrations
        && conn
            .prepare("SELECT 1 FROM schema_migrations WHERE namespace='jobs' AND version>=16")?
            .exists([])?;
    if !jobs_converged {
        return Err(BacktestStoreError::Conflict(
            "shared QSuite database requires full qsuited migration before standalone backtest-store access".into(),
        ));
    }
    Ok(())
}

pub fn migrate_backtest_pre_convergence(conn: &mut Connection) -> Result<()> {
    if sqlite::validate_migrations(conn, NAMESPACE, BACKTEST_MIGRATIONS)? >= 7 {
        return Ok(());
    }
    sqlite::migrate(conn, NAMESPACE, &BACKTEST_MIGRATIONS[..6])?;
    Ok(())
}

pub fn converge_backtest_tasks_in(tx: &rusqlite::Transaction<'_>) -> Result<()> {
    use qsuite_storage::tasks::{
        drop_legacy_task_triggers_in, ensure_global_task_ids_in, has_column_in, table_exists_in,
        verify_bidirectional_except_in,
    };
    if !table_exists_in(tx, "backtest_tasks")? {
        return Ok(());
    }
    let legacy = has_column_in(tx, "backtest_tasks", "id")?
        || has_column_in(tx, "backtest_tasks", "status")?;
    if !legacy {
        return Ok(());
    }
    drop_legacy_task_triggers_in(tx)?;
    let allocated = ensure_global_task_ids_in(
        tx,
        "backtest_tasks",
        "backtest",
        "coalesce(b.name, '回测')",
        "b.study_id",
        "b.status",
        "NULL",
        "0",
        "NULL",
        "'交易日'",
        "NULL",
        "b.error_message",
        "b.created_at",
        "b.started_at",
        "b.finished_at",
        "b.updated_at",
    )?;
    let key_col = if allocated { "id" } else { "task_id" };
    tx.execute_batch(&format!(
        "DROP TABLE IF EXISTS backtest_tasks_new;
         CREATE TABLE backtest_tasks_new (
             task_id           INTEGER PRIMARY KEY REFERENCES tasks(task_id),
             study_id          INTEGER NOT NULL,
             segment_seq       INTEGER NOT NULL,
             name              TEXT,
             strategy_id       INTEGER NOT NULL REFERENCES strategies(id),
             strategy_build_id INTEGER NOT NULL REFERENCES strategy_builds(id),
             request_json      TEXT NOT NULL,
             run_id            INTEGER REFERENCES backtest_runs(id) ON DELETE SET NULL
         );
         INSERT INTO backtest_tasks_new(
             task_id, study_id, segment_seq, name, strategy_id, strategy_build_id,
             request_json, run_id
         )
         SELECT
             m.task_id, b.study_id, b.segment_seq, b.name, b.strategy_id, b.strategy_build_id,
             b.request_json, b.run_id
         FROM backtest_tasks b
         JOIN _conv_id_map m ON m.old_id = b.{key_col};"
    ))?;
    verify_bidirectional_except_in(
        tx,
        "backtest_tasks",
        &format!(
            "SELECT m.task_id, b.study_id, b.segment_seq, b.name, b.strategy_id, b.strategy_build_id,
                    b.request_json, b.run_id
             FROM backtest_tasks b JOIN _conv_id_map m ON m.old_id = b.{key_col}"
        ),
        "SELECT task_id, study_id, segment_seq, name, strategy_id, strategy_build_id,
                request_json, run_id
         FROM backtest_tasks_new",
    )?;
    tx.execute_batch(
        "DROP INDEX IF EXISTS idx_backtest_tasks_study;
         DROP INDEX IF EXISTS idx_backtest_tasks_status;
         DROP TABLE backtest_tasks;
         ALTER TABLE backtest_tasks_new RENAME TO backtest_tasks;
         CREATE INDEX idx_backtest_tasks_study ON backtest_tasks(study_id, segment_seq, task_id DESC);
         DROP TABLE IF EXISTS temp._conv_id_map;",
    )?;
    Ok(())
}

fn validate_backtest_target_version(version: i64) -> Result<()> {
    let supported = BACKTEST_MIGRATIONS.len() as i64;
    if version <= 0 {
        return Err(qsuite_storage::StorageError::InvalidBaselineVersion {
            namespace: NAMESPACE.into(),
            version,
        }
        .into());
    }
    if version > supported {
        return Err(BacktestStoreError::UnsupportedVersion {
            found: version,
            supported,
        });
    }
    Ok(())
}

fn migrate_backtest_to_version(conn: &mut Connection, target_version: i64) -> Result<()> {
    validate_backtest_target_version(target_version)?;
    reject_partial_shared_upgrade(conn)?;
    let current = sqlite::validate_migrations(conn, NAMESPACE, BACKTEST_MIGRATIONS)?;
    if current > target_version {
        return Err(BacktestStoreError::UnsupportedVersion {
            found: current,
            supported: target_version,
        });
    }
    if current == target_version {
        if target_version >= 7 {
            qsuite_storage::tasks::migrate_task_schema(conn)?;
        }
        return Ok(());
    }
    let pre = target_version.min(6);
    if current < pre {
        sqlite::migrate(conn, NAMESPACE, &BACKTEST_MIGRATIONS[..pre as usize])?;
    }
    if target_version >= 7 {
        qsuite_storage::tasks::migrate_task_schema(conn)?;
        sqlite::migrate_with(
            conn,
            NAMESPACE,
            &BACKTEST_MIGRATIONS[..target_version as usize],
            |tx, migration| -> Result<()> {
                if migration.version == 7 {
                    converge_backtest_tasks_in(tx)?;
                    qsuite_storage::tasks::verify_foreign_keys_in(tx)?;
                }
                Ok(())
            },
        )?;
    }
    Ok(())
}

pub fn migrate_backtest_schema(conn: &mut Connection) -> Result<()> {
    migrate_backtest_to_version(conn, BACKTEST_MIGRATIONS.len() as i64)
}

impl BacktestStore {
    /// Opens a SQLite database at `path` migrated through the formal sequential path up to
    /// `version` (`1..=BACKTEST_MIGRATIONS.len()`). Idempotent when reopened at the same version.
    pub fn open_at_version(path: impl AsRef<Path>, version: i64) -> Result<Connection> {
        validate_backtest_target_version(version)?;
        let mut conn = sqlite::open_foreign_keys_connection(path)?;
        migrate_backtest_to_version(&mut conn, version)?;
        Ok(conn)
    }

    pub fn open_cli(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_cli_with_config(path, &SqliteConfig::default())
    }

    pub fn open_cli_with_config(path: impl AsRef<Path>, config: &SqliteConfig) -> Result<Self> {
        let pool = SqlitePool::open_with_init(path, config, 1, migrate_backtest_schema)?;
        Ok(Self::from_pool(pool))
    }

    pub fn from_pool(pool: SqlitePool) -> Self {
        Self { pool }
    }

    pub fn save_run(
        &self,
        name: Option<&str>,
        plugin_sha256: &str,
        result: impl Into<BacktestRunInput>,
    ) -> Result<BacktestRunSummary> {
        self.save_run_in_study(None, None, name, plugin_sha256, result)
    }

    pub fn save_run_in_study(
        &self,
        study_id: Option<i64>,
        segment_seq: Option<i32>,
        name: Option<&str>,
        plugin_sha256: &str,
        result: impl Into<BacktestRunInput>,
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
        result: impl Into<BacktestRunInput>,
    ) -> Result<BacktestRunSummary> {
        self.pool.write_tx(|tx| {
            Self::save_run_with_lineage_and_meta_in(
                tx,
                study_id,
                segment_seq,
                None,
                name,
                plugin_sha256,
                strategy_id,
                strategy_build_id,
                factor_bindings,
                None,
                &[],
                None,
                result,
            )
        })
    }
    #[allow(clippy::too_many_arguments)]
    fn save_run_with_lineage_and_meta_in(
        tx: &Connection,
        study_id: Option<i64>,
        segment_seq: Option<i32>,
        source_run_id: Option<i64>,
        name: Option<&str>,
        plugin_sha256: &str,
        strategy_id: Option<i64>,
        strategy_build_id: Option<i64>,
        factor_bindings: &[crate::BacktestFactorBinding],
        phase: Option<&crate::BacktestPhase>,
        tags: &[String],
        note: Option<&str>,
        result: impl Into<BacktestRunInput>,
    ) -> Result<BacktestRunSummary> {
        let result = result.into();
        if let Some(sid) = study_id
            && tx
                .prepare_cached(
                    "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='studies'",
                )?
                .exists([])?
            && let Some(status) = tx
                .query_row("SELECT status FROM studies WHERE id=?1", [sid], |r| {
                    r.get::<_, String>(0)
                })
                .optional()?
            && status != "active"
        {
            return Err(BacktestStoreError::Conflict(
                "课题已结束或已作废，不可新增归档回测".into(),
            ));
        }
        let config_json = serde_json::to_string(&result.config_json)?;
        let params_json = serde_json::to_string(&result.params)?;
        let metrics_json = serde_json::to_string(&crate::types::StoredMetrics {
            metrics: &result.metrics,
            holdings_attribution: result.holdings_attribution.as_ref(),
        })?;
        let timing_json = result
            .timing
            .as_ref()
            .map(serde_json::to_string)
            .transpose()?;
        let created_at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);

        let strategy_id = if let Some(build) = strategy_build_id {
            let owner: i64 = tx
                .query_row(
                    "SELECT strategy_id FROM strategy_builds WHERE id=?",
                    [build],
                    |r| r.get(0),
                )
                .optional()?
                .ok_or_else(|| BacktestStoreError::NotFound(format!("build {build}")))?;
            if strategy_id.is_some_and(|id| id != owner) {
                return Err(BacktestStoreError::InvalidInput(
                    "strategy does not match build".into(),
                ));
            }
            Some(owner)
        } else {
            strategy_id
        };
        if let (Some(sid), Some(seg), Some(src_id)) = (study_id, segment_seq, source_run_id)
            && tx.query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM backtest_runs
                    WHERE study_id=?1 AND segment_seq=?2 AND source_run_id=?3
                )",
                params![sid, seg, src_id],
                |r| r.get::<_, bool>(0),
            )?
        {
            return Err(BacktestStoreError::Conflict(format!(
                "上游回测 #{src_id} 已在当前样本外段完成重放"
            )));
        }
        let tags_norm =
            qsuite_core::meta::normalize_tags(tags).map_err(BacktestStoreError::InvalidInput)?;
        let note_norm =
            qsuite_core::meta::normalize_note(note).map_err(BacktestStoreError::InvalidInput)?;
        let phase_group_id = phase.map(|p| p.group_id.as_str());
        let phase_offset = phase.map(|p| i64::from(p.offset));
        let phase_count = phase.map(|p| i64::from(p.count));
        let group_name = phase.and_then(|p| p.group_name.as_deref()).or_else(|| {
            if phase.is_some() {
                name.and_then(|n| {
                    if n.len() > 4
                        && n.as_bytes()[n.len() - 4..n.len() - 2] == *b"-p"
                        && n.as_bytes()[n.len() - 2..].iter().all(u8::is_ascii_digit)
                    {
                        Some(&n[..n.len() - 4])
                    } else {
                        None
                    }
                })
            } else {
                None
            }
        });
        let changed = tx.execute(
            "INSERT INTO backtest_runs (
                market, bar_interval, quote_currency, max_leverage, total_funding_pnl, liquidation_count,
                name, strategy_name, strategy_version, strategy_description, plugin_sha256,
                start_date, end_date, data_latest_date, benchmark, initial_cash, final_equity,
                config_json, params_json, metrics_json, created_at, study_id, segment_seq,
                strategy_id, strategy_build_id, factor_bindings_json, timing_json, source_run_id,
                phase_group_id, phase_offset, phase_count, group_name, tags_json, note
             ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24,?25,?26,?27,?28,?29,?30,?31,?32,?33,?34)
             ON CONFLICT(name) DO NOTHING",
            params![
                result.market,
                result.bar_interval,
                result.quote_currency,
                result.max_leverage.to_string(),
                result.total_funding_pnl.to_string(),
                result.liquidation_count,
                name,
                result.strategy_name,
                result.strategy_version,
                result.strategy_description,
                plugin_sha256,
                result.start_date.to_string(),
                result.end_date.to_string(),
                result.data_latest_date.to_string(),
                result.benchmark,
                result.initial_cash.to_string(),
                result.metrics.final_equity.to_string(),
                config_json,
                params_json,
                metrics_json,
                created_at,
                study_id,
                segment_seq,
                strategy_id,
                strategy_build_id,
                serde_json::to_string(factor_bindings)?,
                timing_json,
                source_run_id,
                phase_group_id,
                phase_offset,
                phase_count,
                group_name,
                serde_json::to_string(&tags_norm)?,
                note_norm,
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
                    benchmark_close, benchmark_nav, drawdown, position_count, turnover_amount,
                    unrealized_pnl, margin_used, cumulative_funding
                 ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)",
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
                    row.unrealized_pnl.to_string(),
                    row.margin_used.to_string(),
                    row.cumulative_funding.to_string(),
                ])?;
            }
        }
        {
            let mut insert = tx.prepare(
                "INSERT INTO backtest_trades (
                    run_id, order_id, trade_date, security_id, side, qty, price, amount,
                    commission, stamp_duty, transfer_fee, slippage_cost, liquidity_role, realized_pnl
                 ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)",
            )?;
            for trade in &result.trades {
                insert.execute(params![
                    id,
                    trade.order_id,
                    trade.trade_date.to_string(),
                    trade.security_id,
                    trade.side,
                    trade.qty.to_string(),
                    trade.price.to_string(),
                    trade.amount.to_string(),
                    trade.commission.to_string(),
                    trade.stamp_duty.to_string(),
                    trade.transfer_fee.to_string(),
                    trade.slippage_cost.to_string(),
                    trade.liquidity_role,
                    trade.realized_pnl.map(|v| v.to_string()),
                ])?;
            }
        }

        let summary = tx.query_row(
            "SELECT * FROM backtest_runs WHERE id = ?1",
            [id],
            BacktestRunSummary::from_row,
        )?;
        Ok(summary)
    }

    pub fn list_runs(&self, limit: Option<usize>) -> Result<Vec<BacktestRunSummary>> {
        let limit = limit.map_or(-1, |limit| i64::try_from(limit).unwrap_or(i64::MAX));
        let conn = self.pool.read();
        let mut stmt = conn.prepare("SELECT * FROM backtest_runs ORDER BY id DESC LIMIT ?1")?;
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
        let conn = self.pool.read();
        let mut stmt = conn.prepare("SELECT * FROM backtest_runs WHERE study_id = ?1 AND (?2 IS NULL OR segment_seq <= ?2) ORDER BY id DESC LIMIT ?3")?;
        Ok(stmt
            .query_map(
                params![study_id, max_segment_seq, limit],
                BacktestRunSummary::from_row,
            )?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn compare_runs(&self, a: &str, b: &str) -> Result<[BacktestRunSummary; 2]> {
        let mut conn = self.pool.read();
        let tx = conn.transaction()?;
        let summaries = [resolve(&tx, a)?, resolve(&tx, b)?];
        tx.commit()?;
        Ok(summaries)
    }

    pub fn get_run(&self, target: &str) -> Result<StoredBacktestRun> {
        let mut conn = self.pool.read();
        let tx = conn.transaction()?;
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
        self.pool.write_tx(|tx| {
            let summary = resolve(tx, target)?;
            tx.execute("DELETE FROM backtest_runs WHERE id = ?1", [summary.id])?;
            Ok(summary)
        })
    }

    pub fn export_run(&self, target: &str, out_dir: &Path) -> Result<BacktestRunSummary> {
        let run = self.get_run(target)?;
        for extra in ["orders.csv", "positions.csv"] {
            if out_dir.join(extra).try_exists()? {
                return Err(BacktestStoreError::Conflict(format!(
                    "output directory {} already contains {extra} which archived export cannot replace; choose a separate directory",
                    out_dir.display()
                )));
            }
        }
        create_dir_all(out_dir)?;
        let mut summary = BufWriter::new(File::create(out_dir.join("summary.json"))?);
        serde_json::to_writer_pretty(&mut summary, &run.summary)?;
        writeln!(summary)?;
        summary.flush()?;
        export_equity_csv(&run.equity_curve, out_dir)?;
        write_csv(
            out_dir,
            "trades.csv",
            "order_id,trade_date,symbol,side,qty,price,amount,commission,stamp_duty,transfer_fee,slippage_cost,liquidity_role,realized_pnl",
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
