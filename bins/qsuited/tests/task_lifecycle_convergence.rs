use std::time::Duration;

use axum::{
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode},
};
use qsuite_backtest_store::{BACKTEST_MIGRATIONS, BacktestStore};
use qsuite_factor_service::{
    FACTOR_MIGRATIONS, FactorKind, PhaseKind, StudyPhaseBinding, StudySegmentInput, StudyStatus,
};
use qsuite_jobs::{JOBS_MIGRATIONS, JobManager, JobsConfig, store::initialize_shared_database};
use qsuite_storage::{
    PathSource, StorageLayout, sqlite,
    tasks::{TaskKind, TaskPriority, TaskStatus, TaskStore},
};
use qsuited::http::build_router;
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use tokio::time::{sleep, timeout};
use tower::ServiceExt as _;

const LEGACY_TRIGGERS: &[&str] = &[
    // 18 bidirectional sync triggers
    "init_jobs_task",
    "sync_jobs_task",
    "sync_task_jobs",
    "init_background_tasks_task",
    "sync_background_tasks_task",
    "sync_task_background_tasks",
    "init_study_seed_runs_task",
    "sync_study_seed_runs_task",
    "sync_task_study_seed_runs",
    "init_study_combine_runs_task",
    "sync_study_combine_runs_task",
    "sync_task_study_combine_runs",
    "init_backtest_tasks_task",
    "sync_backtest_tasks_task",
    "sync_task_backtest_tasks",
    "init_gru_mining_runs_task",
    "sync_gru_mining_runs_task",
    "sync_task_gru_mining_runs",
    // 5 checkpoint triggers
    "checkpoint_background_tasks",
    "checkpoint_jobs",
    "checkpoint_study_seed_runs",
    "checkpoint_gru_mining_runs",
    "checkpoint_study_combine_runs",
    // 3 pause/cancel triggers
    "task_pause_curation",
    "task_cancel_curation",
    "task_cancel_seed",
];

fn has_table(conn: &Connection, name: &str) -> bool {
    conn.prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?")
        .unwrap()
        .exists([name])
        .unwrap()
}

fn has_column(conn: &Connection, table: &str, col: &str) -> bool {
    conn.prepare("SELECT 1 FROM pragma_table_info(?) WHERE name=?")
        .unwrap()
        .exists(params![table, col])
        .unwrap()
}

fn assert_clean_db(conn: &Connection) {
    let integrity: Vec<String> = conn
        .prepare("PRAGMA integrity_check")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(integrity, ["ok"]);
    let fks: Vec<String> = conn
        .prepare("PRAGMA foreign_key_check")
        .unwrap()
        .query_map([], |r| {
            Ok(format!(
                "{} {:?} -> {}",
                r.get::<_, String>(0)?,
                r.get::<_, Option<i64>>(1)?,
                r.get::<_, String>(2)?
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert!(fks.is_empty(), "foreign_key_check failed: {fks:?}");
}

fn create_pre_convergence_tables(conn: &mut Connection) {
    sqlite::migrate(conn, "factor", &FACTOR_MIGRATIONS[..17]).unwrap();
    sqlite::migrate(conn, "backtest", &BACKTEST_MIGRATIONS[..6]).unwrap();
    sqlite::migrate_with(conn, "jobs", &JOBS_MIGRATIONS[..15], |tx, m| {
        if m.version == 15 {
            tx.execute_batch(
                "ALTER TABLE jobs DROP COLUMN config_toml_path; ALTER TABLE jobs DROP COLUMN log_path;",
            )?;
        }
        Ok::<_, qsuite_storage::StorageError>(())
    })
    .unwrap();
    conn.execute_batch(include_str!(
        "../../../crates/qsuite-storage/src/tasks/schema.sql"
    ))
    .unwrap();
    sqlite::record_baseline(conn, "tasks", qsuite_storage::tasks::TASK_MIGRATIONS, 1).unwrap();
    // Install all legacy triggers (the 18 sync + 5 checkpoint + 3 pause/cancel triggers).
    for table in [
        "jobs",
        "background_tasks",
        "study_seed_runs",
        "study_combine_runs",
        "backtest_tasks",
        "gru_mining_runs",
    ] {
        conn.execute_batch(&format!(
            "CREATE TRIGGER init_{table}_task AFTER INSERT ON {table} BEGIN SELECT 1; END;
             CREATE TRIGGER sync_{table}_task AFTER UPDATE ON {table} BEGIN SELECT 1; END;
             CREATE TRIGGER sync_task_{table} AFTER UPDATE ON tasks BEGIN SELECT 1; END;"
        ))
        .unwrap();
    }
    for trigger in [
        "checkpoint_background_tasks",
        "checkpoint_jobs",
        "checkpoint_study_seed_runs",
        "checkpoint_gru_mining_runs",
        "checkpoint_study_combine_runs",
        "task_pause_curation",
        "task_cancel_curation",
        "task_cancel_seed",
    ] {
        conn.execute_batch(&format!(
            "CREATE TRIGGER {trigger} AFTER UPDATE ON tasks BEGIN SELECT 1; END;"
        ))
        .unwrap();
    }
}

#[test]
fn empty_db_fresh_init_and_idempotent_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fresh.db");
    let mut conn = Connection::open(&path).unwrap();
    conn.pragma_update(None, "foreign_keys", true).unwrap();
    initialize_shared_database(&mut conn, None, true).unwrap();
    assert_clean_db(&conn);
    assert!(!has_table(&conn, "background_tasks"));
    assert!(has_table(&conn, "curation_tasks"));
    assert!(has_table(&conn, "study_segment_eval_tasks"));
    assert!(!has_column(&conn, "jobs", "current_pid"));
    assert!(!has_column(&conn, "jobs", "status"));
    assert!(!has_column(&conn, "study_seed_runs", "phase"));
    assert!(!has_column(&conn, "study_combine_runs", "done_folds"));
    assert!(!has_column(&conn, "gru_mining_runs", "trials_completed"));
    assert!(!has_column(&conn, "backtest_tasks", "status"));
    for trigger in LEGACY_TRIGGERS {
        let exists: bool = conn
            .prepare("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND name=?")
            .unwrap()
            .exists([*trigger])
            .unwrap();
        assert!(!exists, "legacy trigger {trigger} must not exist");
    }
    // Reopen idempotently.
    drop(conn);
    let mut conn = Connection::open(&path).unwrap();
    conn.pragma_update(None, "foreign_keys", true).unwrap();
    initialize_shared_database(&mut conn, None, true).unwrap();
    assert_clean_db(&conn);
}

#[test]
fn legacy_db_convergence_preserves_all_domains_and_drops_legacy_artifacts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("legacy.db");
    let mut conn = Connection::open(&path).unwrap();
    conn.pragma_update(None, "foreign_keys", false).unwrap();
    create_pre_convergence_tables(&mut conn);

    // Seed prerequisite study, factor, accepted LGBM model (missing segment 2 eval for backfill), strategy & build.
    conn.execute_batch(
        "INSERT INTO studies(id,name,description,universe,benchmark,min_list_days,neutralize,exec_price,status,current_segment_seq,is_default,created_at,updated_at)
         VALUES (1,'legacy_study','','000905.SH','000905.SH',60,'market','open','active',2,0,'2025-01-01','2025-01-01');
         INSERT INTO study_segments(study_id,seq,name,start_date,end_date) VALUES
           (1,1,'seg1','2024-01-01','2024-01-10'),
           (1,2,'seg2','2024-01-11','2024-01-20');
         INSERT INTO study_phases(study_id,phase_kind,segment_seq) VALUES
           (1,'factor_mining',1),(1,'factor_combine',1),(1,'strategy_backtest',2);
         INSERT INTO factors(id,name,kind,expr_toml,expr_hash,source,created_at,updated_at) VALUES
           (10,'expr_f','expr','[steps]\noutput=\"close\"','eh1','manual','2025-01-01','2025-01-01'),
           (20,'lgbm_m','lgbm','','eh2','manual','2025-01-01','2025-01-01');
         INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at) VALUES
           (1,10,'accepted','manual','2025-01-01','2025-01-01'),
           (1,20,'accepted','combined','2025-01-01','2025-01-01');
         INSERT INTO factor_lgbm_specs(factor_id,train_universe,train_benchmark,train_min_list_days,train_start_date,train_end_date,combine_config_json,input_factors_json,model_artifacts_json,folds_json,feature_importance_json,oos_predicted_cells) VALUES
           (20,'000905.SH','000905.SH',60,'2024-01-01','2024-01-10','{}','[10]','[]','[]','[]',0);
         INSERT INTO strategies(id,name,source_code,created_at,updated_at) VALUES
           (1,'strat','// src','2025-01-01','2025-01-01');
         INSERT INTO strategy_builds(id,strategy_id,build_seq,source_code,source_sha256,meta_name,meta_version,meta_description,compile_duration_ms,created_at) VALUES
           (1,1,1,'// src','sha_src','strat','0.1','',10,'2025-01-01');
         INSERT INTO factor_curation_runs(id,mode,status,curation_version,stock_anchor_range,stock_fp_hash,scanned_from_id,scanned_to_id,scanned_count,kept_count,dup_count,low_quality_count,elapsed_ms,detail_json,started_at,finished_at) VALUES
           (100,'incremental','completed',1,'2024','h1',1,5,5,2,1,2,50,'{}','2025-01-01','2025-01-01'),
           (101,'incremental','completed',1,'2024','h2',1,3,3,1,1,1,30,'{}','2025-01-01','2025-01-01');
         INSERT INTO study_factor_sets(id,study_id,name,source_kind,spec_json,created_at,updated_at) VALUES
           (1,1,'fs1','manual','{}','2025-01-01','2025-01-01');",
    )
    .unwrap();

    // Populate all 8 legacy task kinds with globalized `tasks` rows (distinct task_ids 1..=8).
    // 1: mining (jobs)
    conn.execute_batch(
        "INSERT INTO tasks(task_id,kind,title,study_id,priority,status,progress_done,progress_total,progress_unit,created_at,enqueued_at,updated_at) VALUES
           (1,'mining','mine-1',1,2,'completed',3,NULL,'轮','2025-01-01','2025-01-01','2025-01-01'),
           (2,'curation','cur-paused',NULL,2,'paused',2,10,'因子','2025-01-01','2025-01-01','2025-01-01'),
           (3,'seed','seed-1',1,2,'completed',5,5,'因子','2025-01-01','2025-01-01','2025-01-01'),
           (4,'combine','comb-1',1,2,'completed',2,2,'折','2025-01-01','2025-01-01','2025-01-01'),
           (5,'gru','gru-1',1,2,'completed',4,4,'试验','2025-01-01','2025-01-01','2025-01-01'),
           (6,'backtest','bt-1',1,2,'completed',10,10,'交易日','2025-01-01','2025-01-01','2025-01-01'),
           (7,'factor_set','fs-1',1,2,'completed',1,1,'因子','2025-01-01','2025-01-01','2025-01-01'),
           (8,'factor_eval','fe-1',1,2,'completed',1,1,'因子','2025-01-01','2025-01-01','2025-01-01');
         INSERT INTO jobs(id,kind,status,title,pricing_model,currency,max_cost_per_factor,window_secs,total_cost,total_rounds,total_generated,total_accepted,active_ms,waves_completed,consecutive_failures,current_pid,created_at,updated_at)
           VALUES (1,'factor_mine','completed','mine-1','deepseek-chat','CNY','1',3600,'14',3,6,2,5000,1,0,NULL,'2025-01-01','2025-01-01');
         INSERT INTO background_tasks(id,kind,title,status,stage,progress_done,progress_total,params_json,checkpoint_json,summary_json,active_ms,created_at,updated_at)
           VALUES (2,'factor_curation','cur-paused','paused','已暂停',2,10,'{\"mode\":\"incremental\"}','{\"initialized\":true,\"last_run_id\":100}','{\"kept_count\":2,\"dup_count\":0,\"low_quality_count\":0,\"detail\":{}}',1234,'2025-01-01','2025-01-01');
         INSERT INTO study_seed_runs(id,study_id,segment_seq,status,phase,options_json,candidates_total,evaluated_count,accepted_count,created_at,updated_at)
           VALUES (3,1,1,'completed','completed','{}',5,5,2,'2025-01-01','2025-01-01');
         INSERT INTO study_combine_runs(id,study_id,segment_seq,status,target_name,input_factor_ids_json,combine_config_json,done_folds,total_folds,result_factor_id,log_text,created_at,updated_at)
           VALUES (4,1,1,'completed','lgbm_m','[10]','{}',2,2,20,'ok','2025-01-01','2025-01-01');
         INSERT INTO gru_mining_runs(id,study_id,segment_seq,status,config_hash,config_toml,trials_total,trials_completed,total_accepted,started_at,updated_at)
           VALUES (5,1,1,'completed','ch1','',4,4,1,'2025-01-01','2025-01-01');
         INSERT INTO backtest_tasks(id,study_id,segment_seq,name,strategy_id,strategy_build_id,status,request_json,created_at,updated_at)
           VALUES (6,1,2,'bt-1',1,1,'completed','{}','2025-01-01','2025-01-01');",
    )
    .unwrap();
    // Create legacy study_factor_set_tasks and study_factor_eval_tasks linked to tasks 7 & 8.
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS study_factor_set_tasks(task_id INTEGER PRIMARY KEY REFERENCES tasks(task_id), set_id INTEGER NOT NULL REFERENCES study_factor_sets(id) ON DELETE CASCADE, segment_seq INTEGER NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
         INSERT INTO study_factor_set_tasks(task_id,set_id,segment_seq,created_at,updated_at) VALUES (7,1,1,'2025-01-01','2025-01-01');
         CREATE TABLE IF NOT EXISTS study_factor_eval_tasks(task_id INTEGER PRIMARY KEY REFERENCES tasks(task_id), study_id INTEGER NOT NULL, segment_seq INTEGER NOT NULL, factor_id INTEGER NOT NULL, target_kind TEXT NOT NULL, request_json TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
         INSERT INTO study_factor_eval_tasks(task_id,study_id,segment_seq,factor_id,target_kind,request_json,created_at,updated_at) VALUES (8,1,1,10,'factor','{}','2025-01-01','2025-01-01');",
    )
    .unwrap();
    // Rewrite legacy id -> task_id so tasks already map 1:1 (simulating post-globalization pre-convergence DB).
    for table in [
        "jobs",
        "background_tasks",
        "study_seed_runs",
        "study_combine_runs",
        "gru_mining_runs",
        "backtest_tasks",
    ] {
        conn.execute_batch(&format!("ALTER TABLE {table} RENAME COLUMN id TO task_id;"))
            .unwrap();
    }
    conn.execute_batch(
        "INSERT INTO task_stats(task_id,llm_cost_usd,updated_at)
           VALUES (1,'0','2025-01-01');
         INSERT INTO task_checkpoints(task_id,schema_version,commit_seq,cursor_json,updated_at)
           VALUES (2,1,2,'{\"initialized\":true,\"last_run_id\":100}','2025-01-01');
         INSERT INTO task_checkpoints(task_id,schema_version,commit_seq,snapshot_ref,cursor_json,updated_at)
           VALUES (6,1,1,'artifacts/strategies/old.so','{\"build\":1,\"segment\":1,\"request\":{}}','2025-01-01');",
    )
    .unwrap();
    conn.pragma_update(None, "foreign_keys", true).unwrap();

    initialize_shared_database(&mut conn, None, false).unwrap();
    assert_clean_db(&conn);

    // Legacy backtest snapshot_ref cleanup & source_sha256 backfill performed in v16 migration.
    let (bt_ref, bt_sha): (Option<String>, String) = conn
        .query_row(
            "SELECT snapshot_ref, json_extract(cursor_json, '$.source_sha256') FROM task_checkpoints WHERE task_id=6",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert!(
        bt_ref.is_none(),
        "legacy .so snapshot_ref should be cleared"
    );
    assert_eq!(bt_sha, "sha_src");

    // Assert all legacy tables, redundant columns, and triggers are gone.
    assert!(!has_table(&conn, "background_tasks"));
    assert!(!has_column(&conn, "jobs", "current_pid"));
    assert!(!has_column(&conn, "jobs", "status"));
    assert!(!has_column(&conn, "study_seed_runs", "phase"));
    assert!(!has_column(&conn, "study_seed_runs", "evaluated_count"));
    assert!(!has_column(&conn, "study_combine_runs", "done_folds"));
    assert!(!has_column(&conn, "study_combine_runs", "status"));
    assert!(!has_column(&conn, "gru_mining_runs", "trials_completed"));
    assert!(!has_column(&conn, "gru_mining_runs", "status"));
    assert!(!has_column(&conn, "backtest_tasks", "status"));
    assert!(!has_column(&conn, "backtest_tasks", "error_message"));
    for trigger in LEGACY_TRIGGERS {
        let exists: bool = conn
            .prepare("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND name=?")
            .unwrap()
            .exists([*trigger])
            .unwrap();
        assert!(!exists, "legacy trigger {trigger} survived convergence");
    }

    // Verify rows preserved & curation run attribution (100 linked via checkpoint; 101 left unbound).
    let (active_ms, params_json): (i64, String) = conn
        .query_row(
            "SELECT active_ms, params_json FROM curation_tasks WHERE task_id=2",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(active_ms, 1234);
    assert!(params_json.contains("incremental"));
    assert_eq!(
        conn.query_row("SELECT status FROM tasks WHERE task_id=2", [], |r| r
            .get::<_, String>(0))
            .unwrap(),
        "paused"
    );
    let run100_task: Option<i64> = conn
        .query_row(
            "SELECT curation_task_id FROM factor_curation_runs WHERE id=100",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let run101_task: Option<i64> = conn
        .query_row(
            "SELECT curation_task_id FROM factor_curation_runs WHERE id=101",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(run100_task, Some(2));
    assert_eq!(run101_task, None);
    let cost_usd: String = conn
        .query_row(
            "SELECT llm_cost_usd FROM task_stats WHERE task_id=1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_ne!(
        cost_usd, "0",
        "CNY cost backfill should populate llm_cost_usd"
    );
    assert_eq!(
        conn.query_row(
            "SELECT result_factor_id FROM study_combine_runs WHERE task_id=4",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        20
    );

    // One-time historical segment_eval backfill for accepted LGBM model 20 missing segment 2 eval.
    let se_count: i64 = conn
        .query_row(
            "SELECT count(*) FROM tasks WHERE kind='segment_eval' AND study_id=1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(se_count, 1);

    // Repeated reopen must be idempotent and never duplicate segment_eval tasks.
    drop(conn);
    let mut conn = Connection::open(&path).unwrap();
    conn.pragma_update(None, "foreign_keys", true).unwrap();
    initialize_shared_database(&mut conn, None, false).unwrap();
    assert_clean_db(&conn);
    let se_count_after: i64 = conn
        .query_row(
            "SELECT count(*) FROM tasks WHERE kind='segment_eval' AND study_id=1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(se_count_after, 1);
}

#[test]
fn legacy_id_collision_remaps_all_six_domains_and_children_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("id_collision.db");
    let mut conn = Connection::open(&path).unwrap();
    conn.pragma_update(None, "foreign_keys", false).unwrap();
    create_pre_convergence_tables(&mut conn);

    // Every domain uses id=1 simultaneously!
    conn.execute_batch(
        "INSERT INTO studies(id,name,description,universe,benchmark,min_list_days,neutralize,exec_price,status,current_segment_seq,is_default,created_at,updated_at)
         VALUES (1,'col','','000905.SH','000905.SH',60,'market','open','active',1,0,'2025-01-01','2025-01-01');
         INSERT INTO study_segments(study_id,seq,name,start_date,end_date) VALUES (1,1,'seg1','2024-01-01','2024-01-10');
         INSERT INTO factors(id,name,kind,expr_toml,expr_hash,source,created_at,updated_at) VALUES (1,'f1','expr','[steps]\noutput=\"close\"','eh','manual','2025-01-01','2025-01-01');
         INSERT INTO strategies(id,name,source_code,created_at,updated_at) VALUES (1,'s','//','2025-01-01','2025-01-01');
         INSERT INTO strategy_builds(id,strategy_id,build_seq,source_code,source_sha256,meta_name,meta_version,meta_description,compile_duration_ms,created_at)
           VALUES (1,1,1,'//','a','s','1','',1,'2025-01-01');

         INSERT INTO jobs(id,kind,status,title,pricing_model,currency,max_cost_per_factor,window_secs,total_cost,created_at,updated_at)
           VALUES (1,'factor_mine','completed','job-1','deepseek-chat','USD','1',3600,'2','2025-01-01','2025-01-01');
         INSERT INTO mining_round_metrics(id,job_id,wave_no,run_id,round_no,recorded_at,generated,accepted,quality_failed,too_correlated,hash_dup,rejected_syntax,input_cache_hit_tokens,input_cache_miss_tokens,output_tokens,pricing_tier,round_cost,currency,active_ms,timing_json)
           VALUES (1,1,1,1,1,'2025-01-01',1,1,0,0,0,0,10,5,3,'standard','2','USD',100,'{}');
         INSERT INTO background_tasks(id,kind,title,status,created_at,updated_at)
           VALUES (1,'factor_curation','bg-1','completed','2025-01-01','2025-01-01');
         INSERT INTO study_seed_runs(id,study_id,segment_seq,status,phase,options_json,created_at,updated_at)
           VALUES (1,1,1,'completed','completed','{}','2025-01-01','2025-01-01');
         INSERT INTO study_seed_run_items(run_id,factor_id,signal_passed,quality_passed,updated_at)
           VALUES (1,1,1,1,'2025-01-01');
         INSERT INTO study_factor_sets(id,study_id,name,source_kind,spec_json,source_seed_run_id,created_at,updated_at)
           VALUES (1,1,'fs','seed_import','{}',1,'2025-01-01','2025-01-01');
         INSERT INTO study_combine_runs(id,study_id,segment_seq,status,input_factor_ids_json,combine_config_json,created_at,updated_at)
           VALUES (1,1,1,'completed','[1]','{}','2025-01-01','2025-01-01');
         INSERT INTO gru_mining_runs(id,study_id,segment_seq,status,config_hash,config_toml,trials_total,trials_completed,started_at,updated_at)
           VALUES (1,1,1,'completed','ch','',1,1,'2025-01-01','2025-01-01');
         INSERT INTO gru_mining_attempts(run_id,trial_index,spec_hash,candidate_json,outcome,diagnostic_json,created_at)
           VALUES (1,0,'sh1','{}','accepted','{}','2025-01-01');
         INSERT INTO backtest_tasks(id,study_id,segment_seq,name,strategy_id,strategy_build_id,status,request_json,created_at,updated_at)
           VALUES (1,1,1,'bt-1',1,1,'completed','{}','2025-01-01','2025-01-01');",
    )
    .unwrap();
    conn.pragma_update(None, "foreign_keys", true).unwrap();

    initialize_shared_database(&mut conn, None, false).unwrap();
    assert_clean_db(&conn);

    // Every domain received a distinct task_id (6 total).
    let distinct_tasks: i64 = conn
        .query_row("SELECT count(DISTINCT task_id) FROM tasks", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(distinct_tasks, 6);
    // Child FKs match their remapped parent task_ids.
    let job_tid: i64 = conn
        .query_row("SELECT task_id FROM jobs", [], |r| r.get(0))
        .unwrap();
    assert_eq!(job_tid, 1);
    assert_eq!(
        conn.query_row(
            "SELECT job_id FROM mining_round_metrics WHERE id=1",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        job_tid
    );
    let seed_tid: i64 = conn
        .query_row("SELECT task_id FROM study_seed_runs", [], |r| r.get(0))
        .unwrap();
    assert_ne!(seed_tid, job_tid);
    assert_eq!(
        conn.query_row(
            "SELECT run_id FROM study_seed_run_items WHERE factor_id=1",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        seed_tid
    );
    assert_eq!(
        conn.query_row(
            "SELECT source_seed_run_id FROM study_factor_sets WHERE id=1",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        seed_tid
    );
    let gru_tid: i64 = conn
        .query_row("SELECT task_id FROM gru_mining_runs", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        conn.query_row(
            "SELECT run_id FROM gru_mining_attempts WHERE trial_index=0",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        gru_tid
    );
}

#[test]
fn orphan_parent_task_rolls_back_convergence_without_recording_versions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("orphan.db");
    let mut conn = Connection::open(&path).unwrap();
    conn.pragma_update(None, "foreign_keys", false).unwrap();
    create_pre_convergence_tables(&mut conn);
    conn.execute_batch(
        "ALTER TABLE jobs RENAME COLUMN id TO task_id;
         INSERT INTO jobs(task_id,kind,status,title,pricing_model,currency,max_cost_per_factor,window_secs,created_at,updated_at)
           VALUES (999,'factor_mine','queued','orphan','deepseek-chat','USD','1',3600,'2025-01-01','2025-01-01');",
    )
    .unwrap();
    conn.pragma_update(None, "foreign_keys", true).unwrap();

    let err = initialize_shared_database(&mut conn, None, false)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("999") && err.contains("jobs"),
        "error should name offending key: {err}"
    );
    // Verify none of the convergence versions were recorded.
    for (ns, ver) in [("jobs", 16i64), ("factor", 18), ("backtest", 7)] {
        let recorded: bool = conn
            .prepare("SELECT 1 FROM schema_migrations WHERE namespace=?1 AND version=?2")
            .unwrap()
            .exists(params![ns, ver])
            .unwrap();
        assert!(!recorded, "{ns} v{ver} must not be recorded after rollback");
    }
}

#[tokio::test]
async fn all_nine_task_kinds_cancel_advance_void_restart_and_late_reply() {
    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().to_path_buf(), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let cfg = JobsConfig::new(layout);
    let manager = JobManager::new(cfg).unwrap();
    let router = build_router(manager.clone(), dir.path().join("web"));
    let call = |method: Method, uri: &str, body: Option<Value>| {
        let router = router.clone();
        let uri = uri.to_string();
        async move {
            let req = Request::builder().method(method).uri(&uri);
            let req = match body {
                Some(b) => req
                    .header("content-type", "application/json")
                    .body(Body::from(b.to_string()))
                    .unwrap(),
                None => req.body(Body::empty()).unwrap(),
            };
            let resp = router.oneshot(req).await.unwrap();
            let status = resp.status();
            let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
            let json: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
            (status, json)
        }
    };

    // Create a study with segments 1 & 2, factor_mining & factor_combine in segment 1, strategy_backtest in segment 2.
    let factors = manager.factor_service();
    let study = factors
        .create_study(qsuite_factor_service::CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "matrix",
            description: "",
            universe: "000905.SH",
            benchmark: "000905.SH",
            min_list_days: 60,
            neutralize: "market",
            exec_price: "open",
            ignore_discovery_watermark: false,
            holdout_policy: qsuite_factor_service::HoldoutCombinePolicy::default(),
            segments: &[
                StudySegmentInput {
                    name: "s1".into(),
                    start_date: "2024-01-01".into(),
                    end_date: Some("2024-01-10".into()),
                },
                StudySegmentInput {
                    name: "s2".into(),
                    start_date: "2024-01-11".into(),
                    end_date: Some("2024-01-20".into()),
                },
            ],
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorCombine,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::StrategyBacktest,
                    segment_seq: 2,
                },
            ],
            set_default: true,
        })
        .unwrap();
    let checked =
        qsuite_factor::compile_expr(qsuite_core::MarketDomain::CnA, "[steps]\noutput='close'")
            .unwrap();
    let outcome = factors
        .create_factor(qsuite_factor_service::CreateFactorCmd {
            market: qsuite_core::MarketDomain::CnA,
            name: Some("f_mat"),
            description: None,
            definition: qsuite_factor_service::FactorDefinition::Expr {
                checked: &checked,
                parents: &[],
            },
            origin: qsuite_factor_service::FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: qsuite_factor_service::DuplicatePolicy::RejectExisting,
        })
        .unwrap();
    let fid = match outcome {
        qsuite_factor_service::CreateFactorOutcome::Created { factor }
        | qsuite_factor_service::CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
    };
    let _factor = factors
        .attach_factor_to_study(
            study.id,
            fid,
            qsuite_factor_service::StudyFactorOrigin::Manual,
        )
        .unwrap();

    // Helper: create a bare task row for any of the 9 TaskKinds.
    let create_kind = |kind: TaskKind, study_id: Option<i64>, status: TaskStatus| -> i64 {
        manager
            .db_pool()
            .write_tx(|tx| {
                let task_id = TaskStore::create_task_in(
                    tx,
                    kind,
                    &format!("t-{kind:?}"),
                    study_id,
                    TaskPriority::Normal,
                    None,
                    "2025-01-01T00:00:00Z",
                )?;
                if status == TaskStatus::Running {
                    tx.execute(
                        "UPDATE tasks SET status='running', run_epoch=1, started_at='2025-01-01T00:00:00Z' WHERE task_id=?",
                        [task_id],
                    )?;
                } else if status == TaskStatus::Paused {
                    tx.execute(
                        "UPDATE tasks SET status='paused' WHERE task_id=?",
                        [task_id],
                    )?;
                } else if status == TaskStatus::Cancelling {
                    tx.execute(
                        "UPDATE tasks SET status='cancelling', run_epoch=1 WHERE task_id=?",
                        [task_id],
                    )?;
                } else if status == TaskStatus::Pausing {
                    tx.execute(
                        "UPDATE tasks SET status='pausing', run_epoch=1 WHERE task_id=?",
                        [task_id],
                    )?;
                }
                if kind == TaskKind::Curation {
                    tx.execute(
                        "INSERT INTO curation_tasks(task_id,params_json,summary_json,active_ms) VALUES (?1,'{\"mode\":\"incremental\"}','{}',0)",
                        [task_id],
                    )?;
                } else if kind == TaskKind::Seed {
                    tx.execute(
                        "INSERT INTO study_seed_runs(task_id,study_id,segment_seq,options_json,firewall_blocked_count) VALUES (?1,?2,1,'{}',0)",
                        params![task_id, study_id.unwrap_or(study.id)],
                    )?;
                } else if kind == TaskKind::SegmentEval {
                    tx.execute(
                        "INSERT INTO study_segment_eval_tasks(task_id,study_id,segment_seq,after_combine_task_id,factor_ids_json,consecutive_failures) VALUES (?1,?2,1,0,'[]',0)",
                        params![task_id, study_id.unwrap_or(study.id)],
                    )?;
                } else if kind == TaskKind::Combine {
                    tx.execute(
                        "INSERT INTO study_combine_runs(task_id,study_id,segment_seq,input_factor_ids_json,combine_config_json) VALUES (?1,?2,1,'[]','{}')",
                        params![task_id, study_id.unwrap_or(study.id)],
                    )?;
                } else if kind == TaskKind::FactorEval {
                    tx.execute(
                        "INSERT INTO factor_eval_tasks(task_id,study_id,segment_seq,factor_id,target_kind,request_json,created_at,updated_at) VALUES (?1,?2,2,1,'expr','{}','2025-01-01','2025-01-01')",
                        params![task_id, study_id.unwrap_or(study.id)],
                    )?;
                } else if kind == TaskKind::Backtest {
                    tx.execute(
                        "INSERT OR IGNORE INTO strategies(id,name,source_code,created_at,updated_at) VALUES(1,'mat_s','//','2025-01-01','2025-01-01')",
                        [],
                    )?;
                    tx.execute(
                        "INSERT OR IGNORE INTO strategy_builds(id,strategy_id,build_seq,source_code,source_sha256,meta_name,meta_version,meta_description,compile_duration_ms,created_at) VALUES(1,1,1,'//','sha','mat_s','1','',1,'2025-01-01')",
                        [],
                    )?;
                    tx.execute(
                        "INSERT INTO backtest_tasks(task_id,study_id,segment_seq,strategy_id,strategy_build_id,request_json) VALUES (?1,?2,2,1,1,'{}')",
                        params![task_id, study_id.unwrap_or(study.id)],
                    )?;
                }
                Ok::<_, qsuite_storage::StorageError>(task_id)
            })
            .unwrap()
    };

    // 1. All 9 kinds: queued -> immediate cancelled via /api/tasks/{id}/cancel.
    let all_kinds = [
        TaskKind::Mining,
        TaskKind::Curation,
        TaskKind::Seed,
        TaskKind::Combine,
        TaskKind::Gru,
        TaskKind::FactorSet,
        TaskKind::FactorEval,
        TaskKind::Backtest,
        TaskKind::SegmentEval,
    ];
    for kind in all_kinds {
        let tid = create_kind(
            kind,
            (kind != TaskKind::Curation && kind != TaskKind::Mining).then_some(study.id),
            TaskStatus::Queued,
        );
        let (st, view) = call(Method::GET, &format!("/api/tasks/{tid}"), None).await;
        assert_eq!(st, StatusCode::OK);
        let ver = view["state_version"].as_i64().unwrap();
        let (st, cancelled) = call(
            Method::POST,
            &format!("/api/tasks/{tid}/cancel"),
            Some(json!({"expected_state_version": ver})),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{kind:?}: {cancelled}");
        assert_eq!(cancelled["status"], "cancelled", "{kind:?}");
    }

    // 2. Restart recovery: cancelling -> cancelled, pausing -> paused, running -> queued (old epoch fenced!).
    let cancelling_id = create_kind(
        TaskKind::SegmentEval,
        Some(study.id),
        TaskStatus::Cancelling,
    );
    let pausing_id = create_kind(TaskKind::Curation, None, TaskStatus::Pausing);
    let running_id = create_kind(TaskKind::Combine, Some(study.id), TaskStatus::Running);
    let old_epoch = manager.task(running_id).unwrap().run_epoch;
    manager.recover_running_jobs().unwrap();
    assert_eq!(
        manager.task(cancelling_id).unwrap().status,
        TaskStatus::Cancelled
    );
    assert_eq!(manager.task(pausing_id).unwrap().status, TaskStatus::Paused);
    assert_eq!(manager.task(running_id).unwrap().status, TaskStatus::Queued);
    // Late worker write with old_epoch must be rejected by TaskWriteFence::ActiveMutating!
    let late = manager
        .db_pool()
        .for_task(running_id, old_epoch)
        .write_tx(|tx| {
            tx.execute(
                "INSERT INTO task_events(task_id,run_epoch,event_kind,created_at) VALUES (?1,?2,'late','now')",
                params![running_id, old_epoch],
            )?;
            Ok::<_, rusqlite::Error>(())
        });
    assert!(
        late.is_err(),
        "late write from stale run_epoch must be fenced"
    );

    // 3. Advance study cancels invalidated study-scoped tasks while keeping global tasks untouched.
    let adv_mine = create_kind(TaskKind::Mining, None, TaskStatus::Queued);
    let adv_seed = create_kind(TaskKind::Seed, Some(study.id), TaskStatus::Queued);
    let adv_comb = create_kind(TaskKind::Combine, Some(study.id), TaskStatus::Queued);
    let global_cur = pausing_id;
    let advanced = manager.advance_study(&study.id.to_string()).unwrap();
    assert_eq!(advanced.current_segment_seq, 2);
    assert_eq!(manager.task(adv_mine).unwrap().status, TaskStatus::Queued);
    assert_eq!(
        manager.task(adv_seed).unwrap().status,
        TaskStatus::Cancelled
    );
    assert_eq!(
        manager.task(adv_comb).unwrap().status,
        TaskStatus::Cancelled
    );
    assert_eq!(manager.task(global_cur).unwrap().status, TaskStatus::Paused);

    // 4. Void study cancels ALL active & paused study tasks (including segment_eval), keeps global curation.
    let void_se = create_kind(TaskKind::SegmentEval, Some(study.id), TaskStatus::Queued);
    let void_bt = create_kind(TaskKind::Backtest, Some(study.id), TaskStatus::Queued);
    let void_fe = create_kind(TaskKind::FactorEval, Some(study.id), TaskStatus::Queued);
    let voided = manager
        .update_study(
            &study.id.to_string(),
            qsuite_factor_service::UpdateStudyInput {
                status: Some(StudyStatus::Voided),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(voided.status, StudyStatus::Voided);
    for id in [void_se, void_bt, void_fe] {
        assert_eq!(manager.task(id).unwrap().status, TaskStatus::Cancelled);
    }
    assert_eq!(manager.task(global_cur).unwrap().status, TaskStatus::Paused);

    // Unused imports silence sanity check (backtest store type referenced by schema test above).
    let _ = (
        BacktestStore::from_pool(manager.db_pool().clone()),
        FactorKind::Expr,
        timeout(Duration::from_millis(1), sleep(Duration::from_millis(0))).await,
    );
}
