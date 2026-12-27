use qsuite_backtest_store::{
    BACKTEST_MIGRATIONS, BacktestStore, BacktestStoreError, migrate_backtest_schema,
};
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
fn open_at_version_enforces_bounds_reopen_and_all_versions_match_fresh_ddl() {
    let dir = tempfile::tempdir().unwrap();
    let latest = BACKTEST_MIGRATIONS.len() as i64;

    // Invalid bounds (<= 0 and > latest) must fail cleanly.
    for invalid in [-1, 0] {
        let err = BacktestStore::open_at_version(dir.path().join("bad.db"), invalid).unwrap_err();
        assert!(matches!(
            err,
            BacktestStoreError::Storage(StorageError::InvalidBaselineVersion { version, .. })
                if version == invalid
        ));
    }
    let future = latest + 1;
    let err = BacktestStore::open_at_version(dir.path().join("future.db"), future).unwrap_err();
    assert!(matches!(
        err,
        BacktestStoreError::UnsupportedVersion { found, supported }
            if found == future && supported == latest
    ));

    // Fresh database baseline via formal migrator.
    let fresh_path = dir.path().join("fresh.db");
    let mut fresh = sqlite::open_foreign_keys_connection(&fresh_path).unwrap();
    migrate_backtest_schema(&mut fresh).unwrap();
    let expected = schema_snapshot(&fresh);

    for v in 1..=latest {
        let path = dir.path().join(format!("backtest_v{v}.db"));
        let mut conn = BacktestStore::open_at_version(&path, v).unwrap();
        assert_eq!(
            sqlite::validate_migrations(&mut conn, "backtest", BACKTEST_MIGRATIONS).unwrap(),
            v
        );
        drop(conn);

        // Idempotent same-version reopen.
        let mut reopened = BacktestStore::open_at_version(&path, v).unwrap();
        assert_eq!(
            sqlite::validate_migrations(&mut reopened, "backtest", BACKTEST_MIGRATIONS).unwrap(),
            v
        );

        // Upgrade via formal path to latest and verify exact DDL equivalence.
        migrate_backtest_schema(&mut reopened).unwrap();
        assert_eq!(
            sqlite::validate_migrations(&mut reopened, "backtest", BACKTEST_MIGRATIONS).unwrap(),
            latest
        );
        assert_eq!(
            schema_snapshot(&reopened),
            expected,
            "backtest v{v} -> latest DDL mismatch"
        );
        assert_eq!(sqlite::quick_check(&reopened).unwrap(), vec!["ok"]);
        let fk_violations: i64 = reopened
            .prepare("PRAGMA foreign_key_check")
            .unwrap()
            .query_map([], |_| Ok(1_i64))
            .unwrap()
            .count() as i64;
        assert_eq!(fk_violations, 0, "backtest v{v} -> latest FK violation");
    }

    // Downgrading a latest database to an older version must fail.
    let downgrade = BacktestStore::open_at_version(&fresh_path, latest - 1).unwrap_err();
    assert!(matches!(
        downgrade,
        BacktestStoreError::UnsupportedVersion { found, supported }
            if found == latest && supported == latest - 1
    ));
}
