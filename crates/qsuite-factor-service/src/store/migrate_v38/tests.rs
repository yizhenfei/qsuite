use crate::{FACTOR_MIGRATIONS, migrate_factor_to_version_with_paths};
use qsuite_storage::sqlite;
use rusqlite::{Connection, TransactionBehavior};

#[test]
fn each_backfill_indexes_its_lookup_key_and_preserves_existing_attribution() {
    // Observe indexes during each UPDATE, before the migration removes them.
    let mut db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE mining_arena_factors(arena_id, factor_id, origin, status, job_id);
         CREATE TABLE mining_arena_rejections(arena_id, candidate_id, origin, reason, job_id);
         CREATE TABLE expr_candidates(id, expr_hash);
         CREATE TABLE gp_mining_runs(task_id, mining_arena_id);
         CREATE TABLE gp_mining_elites(run_id, factor_id, expr_hash, outcome);
         CREATE TABLE gru_mining_runs(task_id, mining_arena_id);
         CREATE TABLE gru_mining_attempts(run_id, factor_id, outcome);
         CREATE TABLE mining_runs(id, mining_arena_id);
         CREATE TABLE mining_attempts(run_id, factor_id, expr_hash, outcome);
         CREATE TABLE jobs(task_id, current_run_id);
         CREATE TABLE mining_round_metrics(job_id, run_id);
         INSERT INTO mining_arena_factors VALUES
            (1,1,'gp','accepted',NULL), (1,2,'gru','accepted',NULL),
            (1,3,'llm','rejected',NULL), (2,3,'llm','accepted',88);
         INSERT INTO mining_arena_rejections VALUES
            (1,1,'gp','quality_failed',NULL), (1,2,'llm','too_correlated',NULL),
            (2,2,'llm','too_correlated',99);
         INSERT INTO expr_candidates VALUES (1,'gp'), (2,'llm');
         INSERT INTO gp_mining_runs VALUES (10,1), (11,2);
         INSERT INTO gp_mining_elites VALUES
            (10,1,'a','accepted'), (11,1,'a','accepted'),
            (10,NULL,'gp','window_probe_failed'), (11,NULL,'gp','gate1_failed');
         INSERT INTO gru_mining_runs VALUES (20,1), (21,1);
         INSERT INTO gru_mining_attempts VALUES (20,2,'accepted'), (21,2,'accepted');
         INSERT INTO mining_runs VALUES (30,1), (31,1), (32,2);
         INSERT INTO jobs VALUES (40,30), (41,32);
         INSERT INTO mining_round_metrics VALUES (40,30), (40,31), (40,31);
         INSERT INTO mining_attempts VALUES
            (30,3,NULL,'quality_failed'), (31,3,'a','accepted'), (32,3,'a','accepted'),
            (31,NULL,'llm','too_correlated'), (32,NULL,'llm','too_correlated');
         CREATE TEMP TABLE seen(target, source, lookup_key);
         CREATE TEMP VIEW lookups AS
            SELECT s.tbl_name, i.name FROM main.sqlite_schema s, pragma_index_info(s.name) i
            WHERE s.type='index' AND i.seqno=0;
         CREATE TEMP TRIGGER observe_factor AFTER UPDATE ON mining_arena_factors BEGIN
            INSERT INTO seen SELECT NEW.origin, * FROM lookups;
         END;
         CREATE TEMP TRIGGER observe_rejection AFTER UPDATE ON mining_arena_rejections BEGIN
            INSERT INTO seen SELECT NEW.origin, * FROM lookups;
         END;",
    )
    .unwrap();
    let tx = db
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    super::apply(&tx).unwrap();
    tx.commit().unwrap();

    let seen: Vec<String> = db
        .prepare("SELECT target || ':' || source || '.' || lookup_key FROM seen ORDER BY rowid")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(
        seen,
        [
            "gp:gp_mining_elites.factor_id",
            "gp:gp_mining_elites.expr_hash",
            "gru:gru_mining_attempts.factor_id",
            "llm:mining_attempts.factor_id",
            "llm:mining_attempts.expr_hash",
        ]
    );
    assert!(
        !db.prepare("SELECT 1 FROM lookups")
            .unwrap()
            .exists([])
            .unwrap()
    );
    let jobs = |table: &str| {
        db.prepare(&format!("SELECT job_id FROM {table} ORDER BY rowid"))
            .unwrap()
            .query_map([], |r| r.get::<_, Option<i64>>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    };
    assert_eq!(
        jobs("mining_arena_factors"),
        [Some(10), None, Some(40), Some(88)]
    );
    assert_eq!(
        jobs("mining_arena_rejections"),
        [Some(10), Some(40), Some(99)]
    );
}

#[test]
fn interrupted_standalone_upgrade_rolls_back_and_retries_without_dropping_namesakes() {
    let mut db = Connection::open_in_memory().unwrap();
    migrate_factor_to_version_with_paths(&mut db, None, None, 37).unwrap();
    db.execute_batch(
        "CREATE INDEX QSuite_v38_lookup ON mining_attempts(outcome);
         CREATE TEMP TABLE local_data(x);
         CREATE INDEX temp.qsuite_v38_lookup_ ON local_data(x);
         INSERT INTO mining_arenas(id,name,universe,benchmark,min_list_days,neutralize,exec_price,
             start_date,end_date,created_at,updated_at)
             VALUES(1,'arena','all-stock','000300.SH',60,'industry','open','2020-01-01','2021-01-01','t','t');
         INSERT INTO expr_candidates(id,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,source,created_at)
             VALUES(1,'expr','x','x','x','gp','t');
         INSERT INTO mining_arena_rejections(arena_id,candidate_id,origin,reason,created_at)
             VALUES(1,1,'gp','quality_failed','t');
         CREATE TRIGGER interrupt_v38 BEFORE UPDATE ON mining_arena_rejections BEGIN
             SELECT RAISE(ABORT,'interrupted during backfill');
         END;",
    )
    .unwrap();
    let check_namesakes = |db: &Connection| {
        let names: Vec<String> = db
            .prepare(
                "SELECT sql FROM main.sqlite_schema WHERE name GLOB '*v38_lookup*'
                 UNION ALL SELECT sql FROM temp.sqlite_schema WHERE name GLOB '*v38_lookup*'",
            )
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(
            names,
            [
                "CREATE INDEX QSuite_v38_lookup ON mining_attempts(outcome)",
                "CREATE INDEX qsuite_v38_lookup_ ON local_data(x)",
            ]
        );
    };
    let err = migrate_factor_to_version_with_paths(&mut db, None, None, 39).unwrap_err();
    assert!(
        err.to_string().contains("interrupted during backfill"),
        "{err}"
    );
    assert_eq!(
        sqlite::validate_migrations(&mut db, "factor", FACTOR_MIGRATIONS).unwrap(),
        37
    );
    for table in ["mining_arena_factors", "mining_arena_rejections"] {
        assert!(
            !db.prepare("SELECT 1 FROM pragma_table_info(?1) WHERE name='job_id'")
                .unwrap()
                .exists([table])
                .unwrap()
        );
    }
    check_namesakes(&db);

    db.execute_batch("DROP TRIGGER interrupt_v38").unwrap();
    for version in [38, 39] {
        migrate_factor_to_version_with_paths(&mut db, None, None, version).unwrap();
        assert_eq!(
            sqlite::validate_migrations(&mut db, "factor", FACTOR_MIGRATIONS).unwrap(),
            version
        );
        check_namesakes(&db);
        let job: Option<i64> = db
            .query_row("SELECT job_id FROM mining_arena_rejections", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(job, None);
    }
}
