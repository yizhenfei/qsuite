use qsuite_jobs::{JOBS_MIGRATIONS, JobsError, Store, store::initialize_shared_database};
use qsuite_storage::{StorageError, sqlite};
use rusqlite::Connection;
use std::collections::BTreeMap;

type SchemaSnapshot = (
    BTreeMap<String, Vec<(String, String, i64, Option<String>, i64)>>,
    Vec<(String, String, String, String)>,
);

fn normalize_sql(sql: &str) -> String {
    sql.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn schema_snapshot(conn: &Connection) -> SchemaSnapshot {
    let tables: Vec<String> = conn
        .prepare(
            "SELECT name FROM sqlite_schema
             WHERE type = 'table' AND name NOT LIKE 'sqlite_%'
             ORDER BY name",
        )
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let mut table_cols = BTreeMap::new();
    for table in tables {
        let cols = conn
            .prepare(&format!("PRAGMA table_xinfo(\"{table}\")"))
            .unwrap()
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, Option<String>>(4)?,
                    r.get::<_, i64>(5)?,
                ))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        table_cols.insert(table, cols);
    }
    let objects = conn
        .prepare(
            "SELECT type, tbl_name, name, sql FROM sqlite_schema
             WHERE type IN ('index', 'trigger', 'view') AND sql IS NOT NULL
             ORDER BY type, tbl_name, name",
        )
        .unwrap()
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                normalize_sql(&r.get::<_, String>(3)?),
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    (table_cols, objects)
}

#[test]
fn open_at_version_all_versions_match_fresh_ddl_and_jobs_v19_uses_historical_range_column() {
    let dir = tempfile::tempdir().unwrap();
    let latest = JOBS_MIGRATIONS.len() as i64;

    // Invalid bounds (<= 0 and > latest) must be rejected cleanly.
    for invalid in [-1, 0] {
        let err = Store::open_at_version(dir.path().join("bad.db"), invalid).unwrap_err();
        assert!(matches!(
            err,
            JobsError::Storage(StorageError::InvalidBaselineVersion { version, .. })
                if version == invalid
        ));
    }
    let future = latest + 1;
    let err = Store::open_at_version(dir.path().join("future.db"), future).unwrap_err();
    assert!(matches!(
        err,
        JobsError::Storage(StorageError::UnsupportedSchemaVersion { found, supported, .. })
            if found == future && supported == latest
    ));

    // Fresh shared DB baseline via formal initializer.
    let fresh_path = dir.path().join("fresh.db");
    let mut fresh = sqlite::open_foreign_keys_connection(&fresh_path).unwrap();
    initialize_shared_database(&mut fresh, None, true).unwrap();
    let expected = schema_snapshot(&fresh);

    for v in 1..=latest {
        let path = dir.path().join(format!("jobs_v{v}.db"));
        let mut conn = Store::open_at_version(&path, v).unwrap();
        assert_eq!(
            sqlite::validate_migrations(&mut conn, "jobs", JOBS_MIGRATIONS).unwrap(),
            v
        );
        if v == 19 {
            // Historical jobs v19 must use mining_range_id (NOT v20's mining_arena_id).
            let has_range_col: bool = conn
                .prepare("SELECT 1 FROM pragma_table_info('jobs') WHERE name = 'mining_range_id'")
                .unwrap()
                .exists([])
                .unwrap();
            let has_arena_col: bool = conn
                .prepare("SELECT 1 FROM pragma_table_info('jobs') WHERE name = 'mining_arena_id'")
                .unwrap()
                .exists([])
                .unwrap();
            assert!(has_range_col, "jobs v19 must have mining_range_id");
            assert!(
                !has_arena_col,
                "jobs v19 must not prematurely introduce v20 mining_arena_id"
            );
        }
        drop(conn);

        // Idempotent same-version reopen.
        let mut reopened = Store::open_at_version(&path, v).unwrap();
        assert_eq!(
            sqlite::validate_migrations(&mut reopened, "jobs", JOBS_MIGRATIONS).unwrap(),
            v
        );

        // Upgrade via formal shared initializer to latest and verify exact DDL equivalence.
        initialize_shared_database(&mut reopened, None, true).unwrap();
        assert_eq!(
            sqlite::validate_migrations(&mut reopened, "jobs", JOBS_MIGRATIONS).unwrap(),
            latest
        );
        assert_eq!(
            schema_snapshot(&reopened),
            expected,
            "jobs v{v} -> latest DDL mismatch"
        );
        assert_eq!(sqlite::quick_check(&reopened).unwrap(), vec!["ok"]);
        let fk_violations = reopened
            .prepare("PRAGMA foreign_key_check")
            .unwrap()
            .query_map([], |_| Ok(1_i64))
            .unwrap()
            .count();
        assert_eq!(fk_violations, 0, "jobs v{v} -> latest FK violation");
    }

    // Downgrading a latest database to an older version must fail.
    let downgrade = Store::open_at_version(&fresh_path, latest - 1).unwrap_err();
    assert!(matches!(
        downgrade,
        JobsError::Storage(StorageError::UnsupportedSchemaVersion { found, supported, .. })
            if found == latest && supported == latest - 1
    ));
}

#[test]
fn interrupted_factor_v17_backfill_resumes_via_shared_database_initializer() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shared_interrupted_v17.db");

    let mut conn = qsuite_factor_service::FactorService::open_at_version(&path, 16).unwrap();
    conn.execute_batch(
        "INSERT INTO mining_runs(id, model, endpoint, config_hash, config_toml, status, started_at, updated_at)
         VALUES (1, 'mock', 'http://localhost', 'cfg', '[llm]', 'running', '2025-01-01T00:00:00Z', '2025-01-01T00:00:00Z');
         INSERT INTO mining_attempts(id, run_id, round_no, candidate_index, raw_expr_toml, expr_hash, canonical_hash, outcome, diagnostic_json, created_at)
         VALUES
           (1, 1, 1, 1, '[steps]\noutput = ''close''', 'h1', NULL, 'quality_failed', '{}', '2025-01-01T00:00:00Z'),
           (2, 1, 1, 2, '[steps]\noutput = ''open''', 'h2', NULL, 'quality_failed', '{}', '2025-01-01T00:00:00Z');
         CREATE TRIGGER block_backfill_once BEFORE UPDATE OF canonical_hash ON mining_attempts
         BEGIN
             SELECT RAISE(ABORT, 'simulated_backfill_interruption');
         END;",
    )
    .unwrap();
    let err = qsuite_factor_service::migrate_factor_schema(&mut conn).unwrap_err();
    assert!(err.to_string().contains("simulated_backfill_interruption"));
    conn.execute_batch("DROP TRIGGER block_backfill_once;")
        .unwrap();
    drop(conn);

    let mut shared = sqlite::open_foreign_keys_connection(&path).unwrap();
    initialize_shared_database(&mut shared, None, true).unwrap();
    let null_after: i64 = shared
        .query_row(
            "SELECT COUNT(*) FROM mining_attempts WHERE expr_hash IS NOT NULL AND canonical_hash IS NULL",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(null_after, 0);
}
