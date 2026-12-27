use qsuite_backtest_store::BACKTEST_MIGRATIONS;
use qsuite_factor_service::FACTOR_MIGRATIONS;
use qsuite_jobs::{JOBS_MIGRATIONS, store::initialize_shared_database};
use qsuite_storage::sqlite;
use rusqlite::Connection;

const PROD_JOBS_V19_CHECKSUM: &str =
    "23cb28f8b615f39de0504923cddf089c07f1684605325d32bbc386933716c6d7";

fn assert_integrity_and_fks(conn: &Connection) {
    let integrity: Vec<String> = conn
        .prepare("PRAGMA integrity_check")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(integrity, vec!["ok".to_string()]);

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

fn max_migration_version(conn: &Connection, namespace: &str) -> i64 {
    conn.query_row(
        "SELECT COALESCE(MAX(version), 0) FROM schema_migrations WHERE namespace = ?1",
        [namespace],
        |r| r.get(0),
    )
    .unwrap()
}

fn open_fk_conn(path: &std::path::Path) -> Connection {
    let conn = Connection::open(path).unwrap();
    conn.pragma_update(None, "foreign_keys", true).unwrap();
    conn
}

#[test]
fn fresh_db_all_namespaces_pass_integrity_and_foreign_key_checks() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fresh_regression.db");
    let mut conn = open_fk_conn(&path);
    initialize_shared_database(&mut conn, None, true).unwrap();

    assert_integrity_and_fks(&conn);
    assert_eq!(
        max_migration_version(&conn, "factor"),
        FACTOR_MIGRATIONS.last().unwrap().version
    );
    assert_eq!(
        max_migration_version(&conn, "jobs"),
        JOBS_MIGRATIONS.last().unwrap().version
    );
    assert_eq!(
        max_migration_version(&conn, "backtest"),
        BACKTEST_MIGRATIONS.last().unwrap().version
    );
    let jobs_v19_checksum: String = conn
        .query_row(
            "SELECT checksum_sha256 FROM schema_migrations WHERE namespace = 'jobs' AND version = 19",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(jobs_v19_checksum, PROD_JOBS_V19_CHECKSUM);
    let volc_models: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM llm_models WHERE provider_id = 'volcengine'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(volc_models, 2);
    let view_rows: i64 = conn
        .query_row("SELECT COUNT(*) FROM accepted_attempt_fitness", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(view_rows, 0);
}

#[test]
fn prod_factor_v30_jobs_v19_upgrades_in_place_to_v32_v20_with_original_checksum() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("prod_v30_v19_upgrade.db");
    let mut conn = open_fk_conn(&path);
    initialize_shared_database(&mut conn, None, true).unwrap();

    // Rewind a fresh database to factor v30 and jobs v19.
    conn.execute_batch(
        "PRAGMA foreign_keys = OFF;
         DROP VIEW IF EXISTS accepted_attempt_fitness;
         DROP TRIGGER trg_factors_invalidate_top5_screens;
         DROP TABLE factor_top5_screens;
         DROP TRIGGER IF EXISTS trg_study_factors_accepted_expr_insert;
         DROP TRIGGER IF EXISTS trg_study_factors_accepted_expr_update;
         DROP TRIGGER IF EXISTS trg_study_factors_accepted_expr_delete;
         DROP TRIGGER IF EXISTS trg_mining_arena_factors_accepted_expr_insert;
         DROP TRIGGER IF EXISTS trg_mining_arena_factors_accepted_expr_update;
         DROP TRIGGER IF EXISTS trg_mining_arena_factors_accepted_expr_delete;
         DROP TRIGGER IF EXISTS trg_factors_accepted_expr_update;
         DROP TABLE IF EXISTS mining_arena_rejections;
         DROP TABLE IF EXISTS expr_candidates;
         DROP INDEX IF EXISTS idx_mining_arenas_market;
         DROP INDEX IF EXISTS idx_mining_arenas_status;
         DROP INDEX IF EXISTS idx_mining_arenas_universe;
         DROP TABLE IF EXISTS mining_arena_factors;

         CREATE TABLE factors_v30 (
             id                 INTEGER PRIMARY KEY AUTOINCREMENT,
             market             TEXT NOT NULL DEFAULT 'cn_a' CHECK (market IN ('cn_a', 'crypto')),
             name               TEXT,
             description        TEXT,
             expr_toml          TEXT NOT NULL,
             expr_hash          TEXT NOT NULL,
             source             TEXT NOT NULL CHECK (source IN ('manual', 'llm', 'gru', 'gp')),
             created_at         TEXT NOT NULL,
             updated_at         TEXT NOT NULL,
             kind               TEXT NOT NULL DEFAULT 'expr' CHECK (kind IN ('expr', 'lgbm', 'linear', 'gru')),
             source_model       TEXT,
             canonical_hash     TEXT,
             discovery_end_date TEXT,
             is_composite       INTEGER NOT NULL DEFAULT 0 CHECK (is_composite IN (0, 1)),
             UNIQUE (market, expr_hash),
             UNIQUE (market, name)
         );
         DROP TABLE factors;
         ALTER TABLE factors_v30 RENAME TO factors;
         CREATE INDEX idx_factors_market_kind ON factors(market, kind, id DESC);
         CREATE INDEX idx_factors_market_canonical_hash ON factors(market, canonical_hash)
             WHERE canonical_hash IS NOT NULL;
         CREATE INDEX idx_factors_discovery_end ON factors(discovery_end_date)
             WHERE discovery_end_date IS NOT NULL;
         CREATE INDEX idx_factors_market_kind_composite
             ON factors(market, kind, is_composite, id DESC);

         ALTER TABLE mining_arenas RENAME TO mining_ranges;
         CREATE INDEX idx_mining_ranges_market ON mining_ranges(market, status, id DESC);
         CREATE INDEX idx_mining_ranges_status ON mining_ranges(status, id DESC);
         CREATE INDEX idx_mining_ranges_universe ON mining_ranges(universe, status);
         CREATE TABLE mining_range_factors (
             range_id    INTEGER NOT NULL REFERENCES mining_ranges(id) ON DELETE CASCADE,
             factor_id   INTEGER NOT NULL REFERENCES factors(id) ON DELETE CASCADE,
             eval_id     INTEGER NOT NULL REFERENCES factor_evals(id),
             status      TEXT NOT NULL CHECK (status IN ('accepted', 'rejected')),
             status_note TEXT,
             origin      TEXT NOT NULL CHECK (origin IN ('llm', 'gru', 'manual', 'gp')),
             added_at    TEXT NOT NULL,
             updated_at  TEXT NOT NULL,
             PRIMARY KEY (range_id, factor_id)
         );
         CREATE INDEX idx_mining_range_factors_status ON mining_range_factors(range_id, status);
         CREATE INDEX idx_mining_range_factors_factor ON mining_range_factors(factor_id);

         DROP TABLE IF EXISTS llm_mining_proposals;
         DROP INDEX IF EXISTS jobs_arena;
         ALTER TABLE jobs DROP COLUMN max_waves;
         ALTER TABLE jobs RENAME COLUMN mining_arena_id TO mining_range_id;
         CREATE INDEX jobs_range ON jobs(mining_range_id, task_id);
         DROP INDEX IF EXISTS idx_mining_runs_arena;
         ALTER TABLE mining_runs RENAME COLUMN mining_arena_id TO mining_range_id;
         CREATE INDEX idx_mining_runs_range ON mining_runs(mining_range_id, id DESC);
         DROP INDEX IF EXISTS idx_gru_mining_runs_arena;
         ALTER TABLE gru_mining_runs RENAME COLUMN mining_arena_id TO mining_range_id;
         CREATE INDEX idx_gru_mining_runs_range ON gru_mining_runs(mining_range_id, task_id DESC);
         DROP INDEX IF EXISTS idx_gp_mining_runs_arena;
         ALTER TABLE gp_mining_runs RENAME COLUMN mining_arena_id TO mining_range_id;
         CREATE INDEX idx_gp_mining_runs_range ON gp_mining_runs(mining_range_id, task_id DESC);
         DROP INDEX IF EXISTS idx_factor_eval_tasks_arena;
         ALTER TABLE factor_eval_tasks RENAME COLUMN mining_arena_id TO mining_range_id;
         CREATE INDEX idx_factor_eval_tasks_range ON factor_eval_tasks(mining_range_id, task_id DESC);

         CREATE TRIGGER IF NOT EXISTS trg_study_factors_accepted_expr_insert
         AFTER INSERT ON study_factors
         WHEN NEW.status = 'accepted'
          AND EXISTS (SELECT 1 FROM factors WHERE id = NEW.factor_id AND kind = 'expr')
         BEGIN
             UPDATE studies SET accepted_expr_generation = accepted_expr_generation + 1 WHERE id = NEW.study_id;
         END;
         CREATE TRIGGER IF NOT EXISTS trg_study_factors_accepted_expr_update
         AFTER UPDATE OF status ON study_factors
         WHEN (OLD.status = 'accepted' OR NEW.status = 'accepted')
          AND OLD.status != NEW.status
          AND EXISTS (SELECT 1 FROM factors WHERE id = NEW.factor_id AND kind = 'expr')
         BEGIN
             UPDATE studies SET accepted_expr_generation = accepted_expr_generation + 1 WHERE id = NEW.study_id;
         END;
         CREATE TRIGGER IF NOT EXISTS trg_study_factors_accepted_expr_delete
         AFTER DELETE ON study_factors
         WHEN OLD.status = 'accepted'
          AND EXISTS (SELECT 1 FROM factors WHERE id = OLD.factor_id AND kind = 'expr')
         BEGIN
             UPDATE studies SET accepted_expr_generation = accepted_expr_generation + 1 WHERE id = OLD.study_id;
         END;
         CREATE TRIGGER IF NOT EXISTS trg_mining_range_factors_accepted_expr_insert
         AFTER INSERT ON mining_range_factors
         WHEN NEW.status = 'accepted'
          AND EXISTS (SELECT 1 FROM factors WHERE id = NEW.factor_id AND kind = 'expr')
         BEGIN
             UPDATE mining_ranges SET accepted_expr_generation = accepted_expr_generation + 1 WHERE id = NEW.range_id;
         END;
         CREATE TRIGGER IF NOT EXISTS trg_mining_range_factors_accepted_expr_update
         AFTER UPDATE OF status ON mining_range_factors
         WHEN (OLD.status = 'accepted' OR NEW.status = 'accepted')
          AND OLD.status != NEW.status
          AND EXISTS (SELECT 1 FROM factors WHERE id = NEW.factor_id AND kind = 'expr')
         BEGIN
             UPDATE mining_ranges SET accepted_expr_generation = accepted_expr_generation + 1 WHERE id = NEW.range_id;
         END;
         CREATE TRIGGER IF NOT EXISTS trg_mining_range_factors_accepted_expr_delete
         AFTER DELETE ON mining_range_factors
         WHEN OLD.status = 'accepted'
          AND EXISTS (SELECT 1 FROM factors WHERE id = OLD.factor_id AND kind = 'expr')
         BEGIN
             UPDATE mining_ranges SET accepted_expr_generation = accepted_expr_generation + 1 WHERE id = OLD.range_id;
         END;
         CREATE TRIGGER trg_factors_accepted_expr_update
         AFTER UPDATE OF expr_toml, expr_hash ON factors
         WHEN OLD.kind = 'expr'
          AND (OLD.expr_toml != NEW.expr_toml OR OLD.expr_hash != NEW.expr_hash)
         BEGIN
             UPDATE studies SET accepted_expr_generation = accepted_expr_generation + 1
             WHERE id IN (SELECT study_id FROM study_factors WHERE factor_id = NEW.id AND status = 'accepted');
             UPDATE mining_ranges SET accepted_expr_generation = accepted_expr_generation + 1
             WHERE id IN (SELECT range_id FROM mining_range_factors WHERE factor_id = NEW.id AND status = 'accepted');
         END;

         CREATE VIEW accepted_attempt_fitness AS
         SELECT a.run_id, a.round_no, r.mining_range_id, e.fitness
         FROM mining_attempts a
         JOIN mining_runs r ON r.id = a.run_id
         JOIN mining_range_factors rf ON rf.range_id = r.mining_range_id AND rf.factor_id = a.factor_id
         JOIN factor_evals e ON e.id = rf.eval_id
         WHERE a.outcome = 'accepted';

         DROP INDEX IF EXISTS idx_factor_curations_seed;
         DROP INDEX IF EXISTS idx_factor_curations_oriented_h;
         DROP INDEX IF EXISTS idx_factor_curations_canon_h;
         DROP INDEX IF EXISTS idx_factor_curations_canonical;
         DROP TABLE IF EXISTS factor_curations;
         CREATE TABLE factor_curations (
             factor_id INTEGER PRIMARY KEY REFERENCES factors(id) ON DELETE CASCADE,
             curation_version INTEGER NOT NULL,
             verdict TEXT NOT NULL CHECK (verdict IN (
                 'keep', 'dup_algebraic', 'dup_rank_wrapper', 'dup_near_identical', 'dup_dense_param',
                 'low_coverage', 'degenerate_ties', 'untradable_flicker', 'mixed_invalid', 'empirical_deadwood'
             )),
             manual_override TEXT CHECK (manual_override IN ('force_keep', 'force_skip')),
             canonical_hash TEXT NOT NULL,
             rank_equiv_hash TEXT NOT NULL,
             skeleton_hash TEXT NOT NULL,
             canonical_factor_id INTEGER REFERENCES factors(id),
             canonical_corr REAL,
             asset_scope TEXT NOT NULL CHECK (asset_scope IN ('universal','stock_only','etf_only','mixed_invalid')),
             field_groups TEXT NOT NULL DEFAULT '',
             has_outer_ind_neut INTEGER NOT NULL DEFAULT 0 CHECK (has_outer_ind_neut IN (0,1)),
             has_standard_windows INTEGER NOT NULL DEFAULT 1 CHECK (has_standard_windows IN (0,1)),
             ast_nodes INTEGER NOT NULL,
             ast_depth INTEGER NOT NULL,
             warmup_days INTEGER NOT NULL,
             fp_config_hash TEXT,
             evidence_start_date TEXT,
             evidence_end_date TEXT,
             coverage_ratio REAL,
             max_tie_ratio REAL,
             rank_autocorr_1d REAL,
             anchor_max_abs_ic REAL,
             curated_at TEXT NOT NULL,
             CHECK (
                 (verdict = 'keep' AND canonical_factor_id = factor_id)
                 OR (verdict LIKE 'dup_%' AND canonical_factor_id IS NOT NULL AND canonical_factor_id != factor_id)
                 OR (verdict != 'keep' AND verdict NOT LIKE 'dup_%' AND canonical_factor_id IS NULL)
             )
         );
         DROP TABLE IF EXISTS factor_curation_runs;
         CREATE TABLE factor_curation_runs (
             id INTEGER PRIMARY KEY AUTOINCREMENT,
             mode TEXT NOT NULL CHECK (mode IN ('incremental','full_rebuild')),
             status TEXT NOT NULL DEFAULT 'completed' CHECK (status IN ('running','completed','failed')),
             curation_version INTEGER NOT NULL,
             stock_anchor_range TEXT NOT NULL,
             etf_anchor_range TEXT,
             stock_fp_hash TEXT NOT NULL,
             etf_fp_hash TEXT,
             scanned_from_id INTEGER NOT NULL,
             scanned_to_id INTEGER NOT NULL,
             scanned_count INTEGER NOT NULL,
             kept_count INTEGER NOT NULL,
             dup_count INTEGER NOT NULL,
             low_quality_count INTEGER NOT NULL,
             elapsed_ms INTEGER NOT NULL,
             detail_json TEXT NOT NULL,
             error_message TEXT,
             started_at TEXT NOT NULL,
             finished_at TEXT,
             seed_run_id INTEGER REFERENCES study_seed_runs(task_id),
             curation_task_id INTEGER REFERENCES curation_tasks(task_id)
         );
         DROP INDEX IF EXISTS idx_factor_gru_seg_models_blob;
         DROP TABLE IF EXISTS factor_gru_segment_models;
         ALTER TABLE mining_ranges DROP COLUMN max_two_sided_turnover;
         ALTER TABLE mining_ranges DROP COLUMN min_margin_bps;
         ALTER TABLE mining_ranges DROP COLUMN min_rank_autocorr_1d;
         ALTER TABLE mining_ranges DROP COLUMN ic_horizon;
         ALTER TABLE mining_ranges DROP COLUMN min_rank_ic;
         ALTER TABLE mining_ranges DROP COLUMN min_rank_ic_ann_ir;
         ALTER TABLE study_factor_sets DROP COLUMN quota_shortfalls_json;
         ALTER TABLE study_factor_set_slices DROP COLUMN quota_shortfalls_json;
         DELETE FROM schema_migrations WHERE (namespace = 'factor' AND version >= 31) OR (namespace = 'jobs' AND version >= 20);
         PRAGMA foreign_keys = ON;",
    )
    .unwrap();

    // Explicitly stamp the persisted production jobs v19 checksum.
    let updated = conn
        .execute(
            "UPDATE schema_migrations SET checksum_sha256 = ?1 WHERE namespace = 'jobs' AND version = 19",
            [PROD_JOBS_V19_CHECKSUM],
        )
        .unwrap();
    assert_eq!(updated, 1);

    conn.execute_batch(
        "INSERT INTO mining_ranges(id,market,bar_interval,fee_bps,name,description,universe,benchmark,min_list_days,neutralize,exec_price,start_date,end_date,status,created_at,updated_at)
         VALUES(1,'cn_a','1d',0.0,'prod_range_v30','','all-stock','000300.SH',60,'sector','open','2020-01-01','2024-12-31','active','2026-01-01','2026-01-01');
         INSERT INTO factors(id,market,name,kind,expr_toml,expr_hash,canonical_hash,source,is_composite,created_at,updated_at) VALUES
           (1,'cn_a','f_llm','expr','[steps]
output=''close''','h_llm','h_llm','llm',0,'2026-01-01','2026-01-01'),
           (2,'cn_a','f_man','expr','[steps]
output=''open''','h_man','h_man','manual',0,'2026-01-01','2026-01-01'),
           (3,'cn_a','f_lgbm','lgbm','','h_lgbm',NULL,'manual',1,'2026-01-01','2026-01-01');
         INSERT INTO factor_evals(id,factor_id,eval_config_hash,data_latest_date,start_date,end_date,trading_days,universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,fitness,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,detail_json,evaluated_at)
         VALUES
           (10,1,'eh1','2024-12-31','2020-01-01','2024-12-31',10,'all-stock','000300.SH',60,'sector','open',0.08,0,1.0,1,'{}',10,1.25,0,0,0,0,0,0,0.5,5,10,0,0,0,0,'{}','2026-01-01'),
           (11,2,'eh2','2024-12-31','2020-01-01','2024-12-31',10,'all-stock','000300.SH',60,'sector','open',0.08,0,1.0,1,'{}',10,0.75,0,0,0,0,0,0,0.5,5,10,0,0,0,0,'{}','2026-01-01');
         INSERT INTO mining_range_factors(range_id,factor_id,eval_id,status,origin,added_at,updated_at) VALUES
           (1,1,10,'accepted','llm','2026-01-01','2026-01-01'),
           (1,2,11,'accepted','manual','2026-01-01','2026-01-01');
         INSERT INTO tasks(task_id,kind,title,priority,status,created_at,enqueued_at,updated_at) VALUES
           (1,'mining','m1',10,'completed','2026-01-01','2026-01-01','2026-01-01'),
           (2,'gru','g1',10,'paused','2026-01-01','2026-01-01','2026-01-01'),
           (3,'gp','gp1',10,'queued','2026-01-01','2026-01-01','2026-01-01');
         INSERT INTO jobs(task_id,kind,mining_range_id,pricing_model,currency,max_cost_per_factor,window_secs,config_toml)
         VALUES(1,'factor_mine',1,'m','CNY','1.0',3600,'');
         INSERT INTO mining_runs(id,mining_range_id,model,endpoint,config_hash,config_toml,status,started_at,updated_at)
         VALUES(1,1,'m','http://x','ch','','completed','2026-01-01','2026-01-01');
         INSERT INTO mining_attempts(id,run_id,round_no,candidate_index,factor_id,raw_expr_toml,outcome,diagnostic_json,created_at)
         VALUES(1,1,1,0,1,'[steps]
output=''close''','accepted','{}','2026-01-01');
         INSERT INTO gru_mining_runs(task_id,mining_range_id,config_hash,config_toml,trials_total,total_accepted)
         VALUES(2,1,'gh','',1,0);
         INSERT INTO gp_mining_runs(task_id,mining_range_id,name,config_hash,config_json,seed_mode,rng_seed,generations_total,generations_completed,population_size,created_at,updated_at)
         VALUES(3,1,'gp1','ch','{}','random',42,1,0,10,'2026-01-01','2026-01-01');
         INSERT INTO factor_curations(factor_id,curation_version,verdict,manual_override,canonical_hash,rank_equiv_hash,skeleton_hash,canonical_factor_id,canonical_corr,asset_scope,ast_nodes,ast_depth,warmup_days,evidence_start_date,evidence_end_date,anchor_max_abs_ic,curated_at) VALUES
           (1,1,'empirical_deadwood','force_keep','h_llm','r1','s1',NULL,NULL,'stock_only',1,1,0,'2024-01-01','2024-12-31',0.001,'2026-01-01');
         INSERT INTO factor_curation_runs(id,mode,status,curation_version,stock_anchor_range,stock_fp_hash,scanned_from_id,scanned_to_id,scanned_count,kept_count,dup_count,low_quality_count,elapsed_ms,detail_json,started_at,finished_at) VALUES
           (1,'incremental','completed',1,'2024-01-01..2024-12-31','fp_h1',1,3,3,1,1,1,50,'{}','2026-01-01','2026-01-01');",
    )
    .unwrap();

    assert_integrity_and_fks(&conn);
    assert_eq!(max_migration_version(&conn, "factor"), 30);
    assert_eq!(max_migration_version(&conn, "jobs"), 19);
    let pre_view_rows: i64 = conn
        .query_row("SELECT COUNT(*) FROM accepted_attempt_fitness", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(pre_view_rows, 1);
    drop(conn);

    // Upgrade in place through the official shared initializer.
    let mut conn = open_fk_conn(&path);
    initialize_shared_database(&mut conn, None, true).unwrap();
    assert_integrity_and_fks(&conn);

    let factor_ver = max_migration_version(&conn, "factor");
    let jobs_ver = max_migration_version(&conn, "jobs");
    assert_eq!(factor_ver, FACTOR_MIGRATIONS.last().unwrap().version);
    assert!(factor_ver >= 32);
    assert_eq!(jobs_ver, JOBS_MIGRATIONS.last().unwrap().version);
    assert!(jobs_ver >= 20);
    assert_eq!(
        max_migration_version(&conn, "backtest"),
        BACKTEST_MIGRATIONS.last().unwrap().version
    );

    let jobs_v19_checksum: String = conn
        .query_row(
            "SELECT checksum_sha256 FROM schema_migrations WHERE namespace = 'jobs' AND version = 19",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(jobs_v19_checksum, PROD_JOBS_V19_CHECKSUM);
    let volc_models: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM llm_models WHERE provider_id = 'volcengine'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(volc_models, 2);

    let arena_name: String = conn
        .query_row("SELECT name FROM mining_arenas WHERE id = 1", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(arena_name, "prod_range_v30");

    let arena_factors: Vec<i64> = conn
        .prepare("SELECT factor_id FROM mining_arena_factors ORDER BY factor_id")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(arena_factors, vec![1]);

    let factor_count: i64 = conn
        .query_row("SELECT COUNT(*) FROM factors", [], |r| r.get(0))
        .unwrap();
    assert_eq!(factor_count, 3);
    let (lgbm_source, lgbm_expr): (String, Option<String>) = conn
        .query_row(
            "SELECT source, expr_toml FROM factors WHERE id = 3",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(lgbm_source, "combine");
    assert_eq!(lgbm_expr, None);

    let job_arena_id: i64 = conn
        .query_row(
            "SELECT mining_arena_id FROM jobs WHERE task_id = 1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(job_arena_id, 1);

    let view_row: (i64, i64, i64, f64) = conn
        .query_row(
            "SELECT run_id, round_no, mining_arena_id, fitness FROM accepted_attempt_fitness",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    assert_eq!(view_row, (1, 1, 1, 1.25));

    // Re-running initialization must remain idempotent and pass all checks.
    initialize_shared_database(&mut conn, None, true).unwrap();
    assert_integrity_and_fks(&conn);
}

#[test]
fn legacy_multi_domain_db_upgrades_losslessly_with_fk_and_rw_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("legacy_regression.db");
    let mut conn = open_fk_conn(&path);

    // Build an older multi-domain database at pre-convergence versions.
    sqlite::migrate(&mut conn, "factor", &FACTOR_MIGRATIONS[..17]).unwrap();
    sqlite::migrate(&mut conn, "backtest", &BACKTEST_MIGRATIONS[..6]).unwrap();
    sqlite::migrate_with(&mut conn, "jobs", &JOBS_MIGRATIONS[..15], |tx, m| {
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
    sqlite::record_baseline(
        &mut conn,
        "tasks",
        qsuite_storage::tasks::TASK_MIGRATIONS,
        1,
    )
    .unwrap();

    conn.execute_batch(
        "INSERT INTO studies(id,name,description,universe,benchmark,min_list_days,neutralize,exec_price,status,current_segment_seq,is_default,created_at,updated_at)
         VALUES (1,'migration_probe_study','seed','000905.SH','000905.SH',60,'market','open','active',1,0,'2025-01-01','2025-01-01');
         INSERT INTO study_segments(study_id,seq,name,start_date,end_date)
         VALUES (1,1,'train','2020-01-01','2021-12-31');",
    )
    .unwrap();
    drop(conn);

    // Upgrade through the official shared initializer.
    let mut conn = open_fk_conn(&path);
    initialize_shared_database(&mut conn, None, true).unwrap();
    assert_integrity_and_fks(&conn);

    // Verify seeded data survived losslessly and upgraded DB accepts reads/writes.
    let (name, status): (String, String) = conn
        .query_row("SELECT name, status FROM studies WHERE id = 1", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    assert_eq!(name, "migration_probe_study");
    assert_eq!(status, "active");

    conn.execute(
        "UPDATE studies SET description = 'post-migration-write-ok' WHERE id = 1",
        [],
    )
    .unwrap();
    let updated: String = conn
        .query_row("SELECT description FROM studies WHERE id = 1", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(updated, "post-migration-write-ok");
    assert_eq!(
        max_migration_version(&conn, "factor"),
        FACTOR_MIGRATIONS.last().unwrap().version
    );
    assert_eq!(
        max_migration_version(&conn, "jobs"),
        JOBS_MIGRATIONS.last().unwrap().version
    );
    assert_eq!(
        max_migration_version(&conn, "backtest"),
        BACKTEST_MIGRATIONS.last().unwrap().version
    );
}

#[test]
fn newer_schema_version_is_rejected_by_older_binary_contract() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("future_schema.db");
    let mut conn = open_fk_conn(&path);
    initialize_shared_database(&mut conn, None, true).unwrap();

    let future_version = FACTOR_MIGRATIONS.last().unwrap().version + 1;
    conn.execute(
        "INSERT INTO schema_migrations(namespace, version, name, checksum_sha256, applied_at)
         VALUES ('factor', ?1, 'future_migration', '0000', '2099-01-01T00:00:00Z')",
        [future_version],
    )
    .unwrap();
    drop(conn);

    let mut conn = open_fk_conn(&path);
    let err = initialize_shared_database(&mut conn, None, true)
        .expect_err("older binary must refuse to open newer schema_migrations version");
    let msg = err.to_string().to_lowercase();
    assert!(
        msg.contains("newer") || msg.contains("unsupported") || msg.contains("version"),
        "unexpected error message: {err}"
    );
}
