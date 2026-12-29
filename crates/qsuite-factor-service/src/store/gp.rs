use super::*;
use FactorServiceError::{InvalidInput, NotFound};
use qsuite_core::MarketDomain;
use qsuite_factor_types::gp::{
    GpCorrelationStats, GpEliteOutcome, GpGenerationSummary, GpMineConfig, GpSeedMode, GpStage,
};
use qsuite_storage::tasks::{TaskKind, TaskPriority, TaskStatus, TaskStore};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone)]
pub struct CreateGpMiningRunInput<'a> {
    pub mining_arena_id: i64,
    pub name: &'a str,
    pub config: &'a GpMineConfig,
    pub submitted_by: Option<&'a str>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GpMiningRunRecord {
    pub task_id: i64,
    pub mining_arena_id: i64,
    pub mining_arena_name: String,
    pub market: String,
    pub name: String,
    pub config_hash: String,
    pub config_json: String,
    pub seed_mode: GpSeedMode,
    pub rng_seed: u64,
    pub generations_total: usize,
    pub generations_completed: usize,
    pub population_size: usize,
    pub total_evaluated: usize,
    pub total_dedup_skipped: usize,
    pub hall_of_fame_size: usize,
    pub total_accepted: usize,
    pub best_train_icir: Option<f64>,
    pub best_val_icir: Option<f64>,
    pub status: TaskStatus,
    pub stage: Option<String>,
    pub wait_reason: Option<String>,
    pub progress_done: i64,
    pub progress_total: Option<i64>,
    pub error_message: Option<String>,
    pub core_secs: f64,
    pub started_at: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    pub finished_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GpGenerationStatRecord {
    pub run_id: i64,
    pub generation: usize,
    pub evaluated_count: usize,
    pub dedup_skipped_count: usize,
    pub viable_count: usize,
    pub best_fitness: Option<f64>,
    pub best_train_icir: Option<f64>,
    pub median_train_icir: Option<f64>,
    pub mean_ast_nodes: f64,
    pub mean_ast_depth: f64,
    pub unique_skeletons: usize,
    pub hall_of_fame_count: usize,
    pub elapsed_ms: u64,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GpMiningEliteRecord {
    pub id: i64,
    pub run_id: i64,
    pub elite_index: usize,
    pub generation_found: usize,
    pub factor_id: Option<i64>,
    pub expr_hash: String,
    pub expr_toml: String,
    pub parent_factor_ids: Vec<i64>,
    pub ast_nodes: usize,
    pub ast_depth: usize,
    pub train_icir: Option<f64>,
    pub val_icir: Option<f64>,
    pub rank_autocorr_1d: Option<f64>,
    pub max_range_corr: Option<f64>,
    pub outcome: GpEliteOutcome,
    pub diagnostic_json: String,
    pub elapsed_ms: u64,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GpMiningRunDetail {
    pub run: GpMiningRunRecord,
    pub generations: Vec<GpGenerationStatRecord>,
    pub elites: Vec<GpMiningEliteRecord>,
}

#[derive(Debug, Clone)]
pub struct InsertGpEliteInput<'a> {
    pub elite_index: usize,
    pub generation_found: usize,
    pub factor_id: Option<i64>,
    pub expr_hash: &'a str,
    pub expr_toml: &'a str,
    pub parent_factor_ids: &'a [i64],
    pub ast_nodes: usize,
    pub ast_depth: usize,
    pub train_icir: Option<f64>,
    pub val_icir: Option<f64>,
    pub rank_autocorr_1d: Option<f64>,
    pub max_range_corr: Option<f64>,
    pub outcome: GpEliteOutcome,
    pub diagnostic_json: &'a str,
    pub elapsed_ms: u64,
}

const GP_RUN_SELECT: &str = "SELECT
    r.task_id, r.mining_arena_id, mr.name AS mining_arena_name, mr.market,
    r.name, r.config_hash, r.config_json, r.seed_mode, r.rng_seed,
    r.generations_total, r.generations_completed, r.population_size,
    r.total_evaluated, r.total_dedup_skipped, r.hall_of_fame_size,
    r.total_accepted, r.best_train_icir, r.best_val_icir,
    t.status, t.stage, t.wait_reason, t.progress_done, t.progress_total,
    t.error_message, COALESCE(ts.total_core_secs, 0.0) AS core_secs,
    t.started_at, r.created_at, t.updated_at, t.finished_at
    FROM gp_mining_runs r
    INNER JOIN tasks t ON t.task_id = r.task_id
    INNER JOIN mining_arenas mr ON mr.id = r.mining_arena_id
    LEFT JOIN task_stats ts ON ts.task_id = r.task_id";

fn read_gp_run(row: &rusqlite::Row<'_>) -> rusqlite::Result<GpMiningRunRecord> {
    let seed_mode_raw: String = row.get(7)?;
    let seed_mode = seed_mode_raw.parse::<GpSeedMode>().map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(7, rusqlite::types::Type::Text, e.into())
    })?;
    Ok(GpMiningRunRecord {
        task_id: row.get(0)?,
        mining_arena_id: row.get(1)?,
        mining_arena_name: row.get(2)?,
        market: row.get(3)?,
        name: row.get(4)?,
        config_hash: row.get(5)?,
        config_json: row.get(6)?,
        seed_mode,
        rng_seed: row.get::<_, i64>(8)? as u64,
        generations_total: row.get::<_, i64>(9)?.max(0) as usize,
        generations_completed: row.get::<_, i64>(10)?.max(0) as usize,
        population_size: row.get::<_, i64>(11)?.max(0) as usize,
        total_evaluated: row.get::<_, i64>(12)?.max(0) as usize,
        total_dedup_skipped: row.get::<_, i64>(13)?.max(0) as usize,
        hall_of_fame_size: row.get::<_, i64>(14)?.max(0) as usize,
        total_accepted: row.get::<_, i64>(15)?.max(0) as usize,
        best_train_icir: row.get(16)?,
        best_val_icir: row.get(17)?,
        status: row.get(18)?,
        stage: row.get(19)?,
        wait_reason: row.get(20)?,
        progress_done: row.get(21)?,
        progress_total: row.get(22)?,
        error_message: row.get(23)?,
        core_secs: row.get(24)?,
        started_at: row.get(25)?,
        created_at: row.get(26)?,
        updated_at: row.get(27)?,
        finished_at: row.get(28)?,
    })
}

fn read_generation_stat(row: &rusqlite::Row<'_>) -> rusqlite::Result<GpGenerationStatRecord> {
    Ok(GpGenerationStatRecord {
        run_id: row.get(0)?,
        generation: row.get::<_, i64>(1)?.max(0) as usize,
        evaluated_count: row.get::<_, i64>(2)?.max(0) as usize,
        dedup_skipped_count: row.get::<_, i64>(3)?.max(0) as usize,
        viable_count: row.get::<_, i64>(4)?.max(0) as usize,
        best_fitness: row.get(5)?,
        best_train_icir: row.get(6)?,
        median_train_icir: row.get(7)?,
        mean_ast_nodes: row.get(8)?,
        mean_ast_depth: row.get(9)?,
        unique_skeletons: row.get::<_, i64>(10)?.max(0) as usize,
        hall_of_fame_count: row.get::<_, i64>(11)?.max(0) as usize,
        elapsed_ms: row.get::<_, i64>(12)?.max(0) as u64,
        created_at: row.get(13)?,
    })
}

fn read_elite(row: &rusqlite::Row<'_>) -> rusqlite::Result<GpMiningEliteRecord> {
    let parents_raw: String = row.get(7)?;
    let parent_factor_ids: Vec<i64> = serde_json::from_str(&parents_raw).unwrap_or_default();
    let outcome_raw: String = row.get(14)?;
    let outcome = outcome_raw.parse::<GpEliteOutcome>().map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(14, rusqlite::types::Type::Text, e.into())
    })?;
    Ok(GpMiningEliteRecord {
        id: row.get(0)?,
        run_id: row.get(1)?,
        elite_index: row.get::<_, i64>(2)?.max(0) as usize,
        generation_found: row.get::<_, i64>(3)?.max(0) as usize,
        factor_id: row.get(4)?,
        expr_hash: row.get(5)?,
        expr_toml: row.get(6)?,
        parent_factor_ids,
        ast_nodes: row.get::<_, i64>(8)?.max(0) as usize,
        ast_depth: row.get::<_, i64>(9)?.max(0) as usize,
        train_icir: row.get(10)?,
        val_icir: row.get(11)?,
        rank_autocorr_1d: row.get(12)?,
        max_range_corr: row.get(13)?,
        outcome,
        diagnostic_json: row.get(15)?,
        elapsed_ms: row.get::<_, i64>(16)?.max(0) as u64,
        created_at: row.get(17)?,
    })
}

impl FactorService {
    pub fn create_gp_mining_run(
        &self,
        input: CreateGpMiningRunInput<'_>,
    ) -> Result<GpMiningRunRecord> {
        self.write_tx(|tx| Self::create_gp_mining_run_in(tx, input))
    }

    pub fn create_gp_mining_run_in(
        tx: &Transaction<'_>,
        input: CreateGpMiningRunInput<'_>,
    ) -> Result<GpMiningRunRecord> {
        input.config.validate().map_err(InvalidInput)?;
        let range = mining_arenas::load_mining_arena(tx, input.mining_arena_id)?;
        if range.market != MarketDomain::CnA.as_str() {
            return Err(InvalidInput(
                "GP mining currently supports cn_a mining ranges only".into(),
            ));
        }
        let mut config = input.config.clone();
        config.style_gate.tighten(range.style_gate());
        config
            .style_gate
            .validate_for_market(MarketDomain::CnA, &range.universe)
            .map_err(InvalidInput)?;
        mining_arenas::require_active_arena(&range)?;
        let stamp = now();
        let name = if input.name.trim().is_empty() {
            config.name.trim()
        } else {
            input.name.trim()
        };
        let title = if name.is_empty() {
            format!("GP 演化 · {}", range.name)
        } else {
            format!("GP 演化 · {name}")
        };
        let task_id = TaskStore::create_task_with_submitter_in(
            tx,
            TaskKind::Gp,
            &title,
            None,
            TaskPriority::Normal,
            None,
            input.submitted_by,
            &stamp,
        )?;
        let generations_total = i64::try_from(config.evolution.generations)
            .map_err(|_| InvalidInput("generations overflows i64".into()))?;
        let pop_size = i64::try_from(config.evolution.population_size)
            .map_err(|_| InvalidInput("population_size overflows i64".into()))?;
        tx.execute(
            "UPDATE tasks SET stage=?2, progress_done=0, progress_total=?3, progress_unit='generations', updated_at=?4 WHERE task_id=?1",
            params![task_id, GpStage::GpSeeding.as_str(), generations_total, stamp],
        )?;
        let config_json = serde_json::to_string(&config)
            .map_err(|e| InvalidInput(format!("serialize GpMineConfig: {e}")))?;
        let config_hash = config.config_hash();
        tx.execute(
            "INSERT INTO gp_mining_runs(
                task_id, mining_arena_id, name, config_hash, config_json,
                seed_mode, rng_seed, generations_total, generations_completed,
                population_size, created_at, updated_at
            ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,0,?9,?10,?10)",
            params![
                task_id,
                range.id,
                name,
                config_hash,
                config_json,
                config.seed.mode.as_str(),
                config.evolution.rng_seed as i64,
                generations_total,
                pop_size,
                stamp,
            ],
        )?;
        Self::get_gp_mining_run_in(tx, task_id)
    }

    /// Copies saved GP checkpoint, generation stats, and task progress from `old_id` to `new_id`.
    /// Returns `Ok(true)` when a checkpoint row existed and was carried over.
    pub fn copy_gp_checkpoint_progress_in(
        tx: &Transaction<'_>,
        old_id: i64,
        new_id: i64,
    ) -> Result<bool> {
        let Some(old_cp) = TaskStore::get_checkpoint_in(tx, old_id)? else {
            return Ok(false);
        };
        let stamp = now();
        let new_cp = qsuite_storage::tasks::TaskCheckpoint {
            task_id: new_id,
            schema_version: old_cp.schema_version,
            commit_seq: old_cp.commit_seq,
            snapshot_ref: old_cp.snapshot_ref,
            cursor_json: old_cp.cursor_json,
            artifact_refs: old_cp.artifact_refs,
            updated_at: stamp.clone(),
        };
        tx.execute(
            "INSERT INTO task_checkpoints(task_id, schema_version, commit_seq, snapshot_ref, cursor_json, artifact_refs, updated_at)
             VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                new_cp.task_id,
                new_cp.schema_version,
                new_cp.commit_seq,
                new_cp.snapshot_ref,
                new_cp.cursor_json,
                new_cp.artifact_refs,
                new_cp.updated_at,
            ],
        )?;
        let copied_generations = tx.execute(
            "INSERT OR REPLACE INTO gp_generation_stats(
                run_id, generation, evaluated_count, dedup_skipped_count, viable_count,
                best_fitness, best_train_icir, median_train_icir,
                mean_ast_nodes, mean_ast_depth, unique_skeletons,
                hall_of_fame_count, elapsed_ms, created_at
             )
             SELECT ?1, generation, evaluated_count, dedup_skipped_count, viable_count,
                    best_fitness, best_train_icir, median_train_icir,
                    mean_ast_nodes, mean_ast_depth, unique_skeletons,
                    hall_of_fame_count, elapsed_ms, created_at
             FROM gp_generation_stats
             WHERE run_id = ?2",
            params![new_id, old_id],
        )?;
        // Only committed generations carry over. The new attempt will run Gate 2
        // against a fresh arena snapshot and account for its own worker calls.
        if copied_generations > 0
            && let Some(mut stats) = Self::gp_correlation_stats_in(tx, old_id)?
        {
            stats.final_review = Default::default();
            Self::record_gp_correlation_stats_in(tx, new_id, &stats)?;
        }
        tx.execute(
            "UPDATE gp_mining_runs
             SET generations_completed = (SELECT generations_completed FROM gp_mining_runs WHERE task_id = ?2),
                 total_evaluated = (SELECT total_evaluated FROM gp_mining_runs WHERE task_id = ?2),
                 total_dedup_skipped = (SELECT total_dedup_skipped FROM gp_mining_runs WHERE task_id = ?2),
                 hall_of_fame_size = (SELECT hall_of_fame_size FROM gp_mining_runs WHERE task_id = ?2),
                 best_train_icir = (SELECT best_train_icir FROM gp_mining_runs WHERE task_id = ?2),
                 updated_at = ?3
             WHERE task_id = ?1",
            params![new_id, old_id, stamp],
        )?;
        tx.execute(
            "UPDATE tasks
             SET stage = COALESCE((SELECT stage FROM tasks WHERE task_id = ?2), stage),
                 progress_done = (SELECT progress_done FROM tasks WHERE task_id = ?2),
                 updated_at = ?3
             WHERE task_id = ?1",
            params![new_id, old_id, stamp],
        )?;
        Ok(true)
    }

    pub fn get_gp_mining_run_in(tx: &Connection, task_id: i64) -> Result<GpMiningRunRecord> {
        tx.query_row(
            &format!("{GP_RUN_SELECT} WHERE r.task_id = ?1"),
            [task_id],
            read_gp_run,
        )
        .optional()?
        .ok_or_else(|| NotFound(format!("gp mining run #{task_id}")))
    }

    pub fn gp_correlation_stats(&self, run_id: i64) -> Result<Option<GpCorrelationStats>> {
        Self::gp_correlation_stats_in(&self.pool.read(), run_id)
    }

    fn gp_correlation_stats_in(
        conn: &Connection,
        run_id: i64,
    ) -> Result<Option<GpCorrelationStats>> {
        let raw: Option<String> = conn
            .query_row(
                "SELECT json_extract(biz_counters_json, '$.gp_correlation')
                 FROM task_stats WHERE task_id = ?1",
                [run_id],
                |row| row.get(0),
            )
            .optional()?
            .flatten();
        Ok(raw.map(|s| serde_json::from_str(&s)).transpose()?)
    }

    /// Replace this task's snapshot without disturbing worker accounting.
    pub fn record_gp_correlation_stats_in(
        tx: &Transaction<'_>,
        run_id: i64,
        stats: &GpCorrelationStats,
    ) -> Result<()> {
        let changed = tx.execute(
            "INSERT INTO task_stats(task_id, last_run_epoch, biz_counters_json, updated_at)
             SELECT task_id, run_epoch, json_object('gp_correlation', json(?2)), ?3
             FROM tasks WHERE task_id = ?1 AND kind = 'gp'
             ON CONFLICT(task_id) DO UPDATE SET
                 biz_counters_json = json_set(task_stats.biz_counters_json, '$.gp_correlation', json(?2)),
                 updated_at = excluded.updated_at
             WHERE task_stats.is_finalized = 0 AND task_stats.last_run_epoch = excluded.last_run_epoch",
            params![run_id, serde_json::to_string(stats)?, now()],
        )?;
        if changed == 0 {
            return Err(FactorServiceError::Conflict(format!(
                "cannot update correlation stats for GP task #{run_id}"
            )));
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_gp_generation_in(
        tx: &Transaction<'_>,
        run_id: i64,
        summary: &GpGenerationSummary,
        total_evaluated: usize,
        total_dedup_skipped: usize,
        hall_of_fame_size: usize,
        best_train_icir: Option<f64>,
    ) -> Result<()> {
        let stamp = now();
        let completed = i64::try_from(summary.generation.saturating_add(1)).unwrap_or(i64::MAX);
        tx.execute(
            "INSERT OR REPLACE INTO gp_generation_stats(
                run_id, generation, evaluated_count, dedup_skipped_count, viable_count,
                best_fitness, best_train_icir, median_train_icir,
                mean_ast_nodes, mean_ast_depth, unique_skeletons,
                hall_of_fame_count, elapsed_ms, created_at
            ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)",
            params![
                run_id,
                summary.generation as i64,
                summary.evaluated_count as i64,
                summary.dedup_skipped_count as i64,
                summary.viable_count as i64,
                summary.best_fitness,
                summary.best_train_icir,
                summary.median_train_icir,
                summary.mean_ast_nodes,
                summary.mean_ast_depth,
                summary.unique_skeletons as i64,
                summary.hall_of_fame_count as i64,
                summary.elapsed_ms as i64,
                stamp,
            ],
        )?;
        tx.execute(
            "UPDATE gp_mining_runs
             SET generations_completed = MAX(generations_completed, ?2),
                 total_evaluated = ?3,
                 total_dedup_skipped = ?4,
                 hall_of_fame_size = ?5,
                 best_train_icir = COALESCE(?6, best_train_icir),
                 updated_at = ?7
             WHERE task_id = ?1",
            params![
                run_id,
                completed,
                total_evaluated as i64,
                total_dedup_skipped as i64,
                hall_of_fame_size as i64,
                best_train_icir,
                stamp,
            ],
        )?;
        tx.execute(
            "UPDATE tasks
             SET progress_done = MAX(progress_done, ?2),
                 updated_at = ?3
             WHERE task_id = ?1",
            params![run_id, completed, stamp],
        )?;
        Ok(())
    }

    pub fn record_gp_elite_in(
        tx: &Transaction<'_>,
        run_id: i64,
        input: InsertGpEliteInput<'_>,
    ) -> Result<()> {
        let stamp = now();
        let parents_json = serde_json::to_string(input.parent_factor_ids)
            .map_err(|e| InvalidInput(format!("serialize parent_factor_ids: {e}")))?;
        let inserted = tx.execute(
            "INSERT OR IGNORE INTO gp_mining_elites(
                run_id, elite_index, generation_found, factor_id, expr_hash, expr_toml,
                parent_factor_ids_json, ast_nodes, ast_depth, train_icir, val_icir,
                rank_autocorr_1d, max_range_corr, outcome, diagnostic_json, elapsed_ms, created_at
            ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17)",
            params![
                run_id,
                input.elite_index as i64,
                input.generation_found as i64,
                input.factor_id,
                input.expr_hash,
                input.expr_toml,
                parents_json,
                input.ast_nodes as i64,
                input.ast_depth as i64,
                input.train_icir,
                input.val_icir,
                input.rank_autocorr_1d,
                input.max_range_corr,
                input.outcome.as_str(),
                input.diagnostic_json,
                input.elapsed_ms as i64,
                stamp,
            ],
        )?;
        if inserted > 0 && input.outcome == GpEliteOutcome::Accepted {
            tx.execute(
                "UPDATE gp_mining_runs
                 SET total_accepted = total_accepted + 1,
                     best_val_icir = CASE
                         WHEN ?2 IS NULL THEN best_val_icir
                         WHEN best_val_icir IS NULL OR ABS(?2) > ABS(best_val_icir) THEN ?2
                         ELSE best_val_icir
                     END,
                     updated_at = ?3
                 WHERE task_id = ?1",
                params![run_id, input.val_icir, stamp],
            )?;
        }
        Ok(())
    }

    pub fn list_gp_mining_runs(
        &self,
        arena_id: Option<i64>,
        market: Option<MarketDomain>,
        status: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<GpMiningRunRecord>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let market_str = market.map(MarketDomain::as_str);
        let limit_i = i64::try_from(limit.clamp(1, 200)).unwrap_or(50);
        let offset_i = i64::try_from(offset).unwrap_or(0);
        let mut stmt = conn.prepare(&format!(
            "{GP_RUN_SELECT}
             WHERE (?1 IS NULL OR r.mining_arena_id = ?1)
               AND (?2 IS NULL OR mr.market = ?2)
               AND (?3 IS NULL OR t.status = ?3)
             ORDER BY r.task_id DESC
             LIMIT ?4 OFFSET ?5"
        ))?;
        let rows = stmt
            .query_map(
                params![arena_id, market_str, status, limit_i, offset_i],
                read_gp_run,
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn get_gp_mining_run_detail(
        &self,
        task_id: i64,
        expected_arena_id: Option<i64>,
    ) -> Result<GpMiningRunDetail> {
        let conn = self
            .open_ro_if_exists()?
            .ok_or_else(|| NotFound(format!("gp mining run #{task_id}")))?;
        let run = Self::get_gp_mining_run_in(&conn, task_id)?;
        if let Some(expected) = expected_arena_id
            && run.mining_arena_id != expected
        {
            return Err(NotFound(format!(
                "gp mining run #{task_id} not found in mining range #{expected}"
            )));
        }
        let generations = conn
            .prepare(
                "SELECT run_id, generation, evaluated_count, dedup_skipped_count, viable_count,
                        best_fitness, best_train_icir, median_train_icir,
                        mean_ast_nodes, mean_ast_depth, unique_skeletons,
                        hall_of_fame_count, elapsed_ms, created_at
                 FROM gp_generation_stats
                 WHERE run_id = ?1
                 ORDER BY generation ASC",
            )?
            .query_map([task_id], read_generation_stat)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let elites = conn
            .prepare(
                "SELECT id, run_id, elite_index, generation_found, factor_id, expr_hash, expr_toml,
                        parent_factor_ids_json, ast_nodes, ast_depth, train_icir, val_icir,
                        rank_autocorr_1d, max_range_corr, outcome, diagnostic_json, elapsed_ms, created_at
                 FROM gp_mining_elites
                 WHERE run_id = ?1
                 ORDER BY elite_index ASC",
            )?
            .query_map([task_id], read_elite)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(GpMiningRunDetail {
            run,
            generations,
            elites,
        })
    }

    pub fn list_accepted_expr_seeds_in_arena(
        &self,
        arena_id: i64,
        explicit_ids: Option<&[i64]>,
    ) -> Result<Vec<(i64, String)>> {
        self.list_accepted_expr_seeds_in_arena_for_horizon(arena_id, explicit_ids, None)
    }

    pub fn list_accepted_expr_seeds_in_arena_for_horizon(
        &self,
        arena_id: i64,
        explicit_ids: Option<&[i64]>,
        ic_horizon: Option<u32>,
    ) -> Result<Vec<(i64, String)>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        if let Some(ids) = explicit_ids {
            if ids.is_empty() {
                return Ok(Vec::new());
            }
            let range = mining_arenas::load_mining_arena(&conn, arena_id)?;
            let market = range
                .market
                .parse::<MarketDomain>()
                .map_err(|e| InvalidInput(e.to_string()))?;
            let cutoff = range
                .end_date
                .parse::<qsuite_core::TradeDate>()
                .map_err(|e| FactorServiceError::Storage(e.to_string()))?;
            let factors = register::list_factors_by_ids_in(&conn, market, ids, Some(cutoff))?;
            let mut out = Vec::with_capacity(factors.len());
            for f in factors {
                if f.kind == FactorKind::Expr
                    && let Some(expr_toml) = f.expr_toml
                {
                    out.push((f.id, expr_toml));
                }
            }
            return Ok(out);
        }
        let mut stmt = conn.prepare(
            "SELECT f.id, f.expr_toml
             FROM mining_arena_factors rf
             INNER JOIN mining_arenas ma ON ma.id = rf.arena_id
             INNER JOIN factor_evals e ON e.id = rf.eval_id
             INNER JOIN factors f ON f.id = rf.factor_id
             WHERE rf.arena_id = ?1
               AND e.ic_horizon = COALESCE(?2, ma.ic_horizon)
               AND rf.status = 'accepted' AND f.kind = 'expr'
             ORDER BY f.id ASC",
        )?;
        let rows = stmt
            .query_map(params![arena_id, ic_horizon], |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }
}
