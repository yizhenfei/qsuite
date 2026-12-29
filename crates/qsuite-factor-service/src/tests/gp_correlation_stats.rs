use super::*;
use qsuite_factor_types::gp::{
    GpCorrelationStats, GpEvolutionCorrelationStats, GpFinalReviewStats, GpGenerationSummary,
    GpMineConfig,
};

fn run(store: &FactorService) -> i64 {
    store
        .create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: test_range(store, "gp-correlation").id,
            name: "gp",
            config: &GpMineConfig::default(),
            submitted_by: None,
        })
        .unwrap()
        .task_id
}

fn checkpoint(tx: &rusqlite::Transaction<'_>, id: i64) -> Result<(), FactorServiceError> {
    tx.execute(
        "INSERT INTO task_checkpoints(task_id,schema_version,commit_seq,cursor_json,updated_at)
         VALUES(?1,1,1,'{}','now')",
        [id],
    )?;
    Ok(())
}

#[test]
fn gp_stats_commit_with_the_generation_and_preserve_worker_counters() {
    let fixture = Fixture::empty();
    let store = &fixture.store;
    let id = run(store);
    assert_eq!(store.gp_correlation_stats(id).unwrap(), None);
    store.write_tx(|tx| {
        tx.execute("UPDATE tasks SET status='running', run_epoch=1 WHERE task_id=?1", [id])?;
        tx.execute(
            r#"UPDATE task_stats SET biz_counters_json='{"compute":{"CurateScreen":{"attempts":5}}}', total_core_secs=7
               WHERE task_id=?1"#,
            [id],
        )?;
        Ok(())
    }).unwrap();
    assert_eq!(store.gp_correlation_stats(id).unwrap(), None);
    let mut stats = GpCorrelationStats {
        evolution: GpEvolutionCorrelationStats {
            total: 4,
            cache_hits: 1,
            missing: 1,
            unreadable: 1,
            dimension_mismatch: 1,
            query_failures: 1,
            backfilled: 3,
            available: 4,
            ..Default::default()
        },
        ..Default::default()
    };
    store
        .write_tx(|tx| FactorService::record_gp_correlation_stats_in(tx, id, &stats))
        .unwrap();
    let prepared = stats.clone();
    stats.evolution.compared = 6;
    stats.evolution.penalized = 2;
    let commit = |tx: &rusqlite::Transaction<'_>| {
        FactorService::record_gp_generation_in(
            tx,
            id,
            &GpGenerationSummary {
                generation: 0,
                evaluated_count: 10,
                dedup_skipped_count: 0,
                viable_count: 6,
                best_fitness: Some(1.0),
                best_train_icir: Some(1.5),
                median_train_icir: Some(0.4),
                mean_ast_nodes: 5.0,
                mean_ast_depth: 3.0,
                unique_skeletons: 8,
                hall_of_fame_count: 3,
                elapsed_ms: 50,
            },
            10,
            0,
            3,
            Some(1.5),
        )?;
        FactorService::record_gp_correlation_stats_in(tx, id, &stats)
    };
    let rollback: Result<(), _> = store.write_tx(|tx| {
        commit(tx)?;
        Err(FactorServiceError::Interrupted("abort".into()))
    });
    assert!(matches!(rollback, Err(FactorServiceError::Interrupted(_))));
    assert_eq!(store.gp_correlation_stats(id).unwrap(), Some(prepared));
    assert!(
        store
            .get_gp_mining_run_detail(id, None)
            .unwrap()
            .generations
            .is_empty()
    );

    store
        .write_tx(|tx| {
            tx.execute("UPDATE tasks SET status='pausing' WHERE task_id=?1", [id])?;
            commit(tx)?;
            checkpoint(tx, id)
        })
        .unwrap();
    assert_eq!(
        store.gp_correlation_stats(id).unwrap().as_ref(),
        Some(&stats)
    );
    stats.final_review = GpFinalReviewStats {
        total: 5,
        screened: 3,
        exact: 2,
    };
    store
        .write_tx(|tx| {
            FactorService::record_gp_correlation_stats_in(tx, id, &stats)?;
            tx.execute("UPDATE tasks SET status='failed' WHERE task_id=?1", [id])?;
            Ok(())
        })
        .unwrap();
    let retry = run(store);
    assert!(
        store
            .write_tx(|tx| FactorService::copy_gp_checkpoint_progress_in(tx, id, retry))
            .unwrap()
    );
    assert_eq!(
        store.gp_correlation_stats(id).unwrap().as_ref(),
        Some(&stats)
    );
    stats.final_review = Default::default();
    assert_eq!(
        store.gp_correlation_stats(retry).unwrap().as_ref(),
        Some(&stats)
    );
    assert!(matches!(
        store.write_tx(|tx| FactorService::record_gp_correlation_stats_in(tx, id, &stats)),
        Err(FactorServiceError::Conflict(_))
    ));

    let db = Connection::open_with_flags(store.path(), rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .unwrap();
    let accounting = |task_id| {
        db.query_row(
            "SELECT json_extract(biz_counters_json,'$.compute.CurateScreen.attempts'),
                total_core_secs, last_run_epoch, is_finalized FROM task_stats WHERE task_id=?1",
            [task_id],
            |row| {
                Ok((
                    row.get::<_, Option<i64>>(0)?,
                    row.get::<_, f64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, bool>(3)?,
                ))
            },
        )
        .unwrap()
    };
    assert_eq!(accounting(id), (Some(5), 7.0, 1, true));
    assert_eq!(accounting(retry), (None, 0.0, 0, false));
}

#[test]
fn initial_checkpoint_retry_keeps_preparation_failure_on_the_original_task_only() {
    let fixture = Fixture::empty();
    let store = &fixture.store;
    let id = run(store);
    let retry = run(store);
    let mut stats = GpCorrelationStats::default();
    stats.evolution.total = 3;
    stats.evolution.query_failures = 2;
    stats.evolution.failed = 3;
    store
        .write_tx(|tx| {
            checkpoint(tx, id)?;
            FactorService::record_gp_correlation_stats_in(tx, id, &stats)?;
            assert!(FactorService::copy_gp_checkpoint_progress_in(
                tx, id, retry
            )?);
            Ok(())
        })
        .unwrap();
    assert_eq!(store.gp_correlation_stats(id).unwrap(), Some(stats));
    assert_eq!(store.gp_correlation_stats(retry).unwrap(), None);
}
