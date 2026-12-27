#![cfg(feature = "sqlite")]

use qsuite_storage::{
    StorageError,
    sqlite::{self, Migration},
    tasks::{TASK_MIGRATIONS, migrate_task_schema, open_tasks_at_version},
};
use rusqlite::Connection;
use std::collections::BTreeMap;

const DEMO_MIGRATIONS: &[Migration] = &[
    Migration {
        disable_foreign_keys: false,
        namespace: "demo",
        version: 1,
        name: "create_items",
        sql: "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT NOT NULL);",
    },
    Migration {
        disable_foreign_keys: false,
        namespace: "demo",
        version: 2,
        name: "add_note",
        sql: "ALTER TABLE items ADD COLUMN note TEXT;",
    },
];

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
fn sqlite_open_at_version_enforces_bounds_idempotent_reopen_and_upgrade() {
    let dir = tempfile::tempdir().unwrap();

    // v0 and negative versions must be explicitly rejected.
    for invalid in [-1, 0] {
        let err = sqlite::open_at_version(
            dir.path().join(format!("bad_{invalid}.db")),
            "demo",
            DEMO_MIGRATIONS,
            invalid,
        )
        .unwrap_err();
        assert!(matches!(
            err,
            StorageError::InvalidBaselineVersion { version, .. } if version == invalid
        ));
    }

    // Future version must be rejected.
    let future = DEMO_MIGRATIONS.len() as i64 + 1;
    let hi_err = sqlite::open_at_version(dir.path().join("hi.db"), "demo", DEMO_MIGRATIONS, future)
        .unwrap_err();
    assert!(matches!(
        hi_err,
        StorageError::UnsupportedSchemaVersion { found, supported, .. }
            if found == future && supported == DEMO_MIGRATIONS.len() as i64
    ));

    // Version 1 -> idempotent reopen at v1 -> upgrade to v2 -> reject downgrade to v1.
    let v1_path = dir.path().join("v1.db");
    let conn = sqlite::open_at_version(&v1_path, "demo", DEMO_MIGRATIONS, 1).unwrap();
    let fk: i64 = conn
        .pragma_query_value(None, "foreign_keys", |r| r.get(0))
        .unwrap();
    assert_eq!(fk, 1);
    conn.execute("INSERT INTO items(id, name) VALUES (1, 'alpha')", [])
        .unwrap();
    drop(conn);

    // Reopening at the exact same version must succeed idempotently.
    let mut reopened = sqlite::open_at_version(&v1_path, "demo", DEMO_MIGRATIONS, 1).unwrap();
    assert_eq!(
        sqlite::validate_migrations(&mut reopened, "demo", DEMO_MIGRATIONS).unwrap(),
        1
    );
    sqlite::migrate(&mut reopened, "demo", DEMO_MIGRATIONS).unwrap();
    assert_eq!(
        sqlite::validate_migrations(&mut reopened, "demo", DEMO_MIGRATIONS).unwrap(),
        DEMO_MIGRATIONS.len() as i64
    );
    let row: (String, Option<String>) = reopened
        .query_row("SELECT name, note FROM items WHERE id = 1", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    assert_eq!(row, ("alpha".to_string(), None));
    drop(reopened);

    // Downgrading a v2 database back to v1 must fail.
    let downgrade = sqlite::open_at_version(&v1_path, "demo", DEMO_MIGRATIONS, 1).unwrap_err();
    assert!(matches!(
        downgrade,
        StorageError::UnsupportedSchemaVersion {
            found: 2,
            supported: 1,
            ..
        }
    ));
}

#[test]
fn open_tasks_at_version_all_versions_match_fresh_ddl_and_reopen_idempotently() {
    let dir = tempfile::tempdir().unwrap();
    let latest = TASK_MIGRATIONS.len() as i64;

    // Invalid bounds rejected.
    assert!(matches!(
        open_tasks_at_version(dir.path().join("v0.db"), 0),
        Err(StorageError::InvalidBaselineVersion { version: 0, .. })
    ));
    assert!(matches!(
        open_tasks_at_version(dir.path().join("future.db"), latest + 1),
        Err(StorageError::UnsupportedSchemaVersion { found, supported, .. })
            if found == latest + 1 && supported == latest
    ));

    let fresh_path = dir.path().join("fresh.db");
    let mut fresh = sqlite::open_foreign_keys_connection(&fresh_path).unwrap();
    migrate_task_schema(&mut fresh).unwrap();
    let expected = schema_snapshot(&fresh);

    for v in 1..=latest {
        let path = dir.path().join(format!("tasks_v{v}.db"));
        let mut conn = open_tasks_at_version(&path, v).unwrap();
        assert_eq!(
            sqlite::validate_migrations(&mut conn, "tasks", TASK_MIGRATIONS).unwrap(),
            v
        );
        drop(conn);

        // Idempotent same-version reopen.
        let mut reopened = open_tasks_at_version(&path, v).unwrap();
        assert_eq!(
            sqlite::validate_migrations(&mut reopened, "tasks", TASK_MIGRATIONS).unwrap(),
            v
        );

        // Upgrade via formal path to latest and verify structural equivalence.
        migrate_task_schema(&mut reopened).unwrap();
        assert_eq!(
            sqlite::validate_migrations(&mut reopened, "tasks", TASK_MIGRATIONS).unwrap(),
            latest
        );
        assert_eq!(schema_snapshot(&reopened), expected, "tasks v{v} -> latest");
        assert_eq!(sqlite::quick_check(&reopened).unwrap(), vec!["ok"]);
    }
}
