use qsuite_backtest_store::BACKTEST_MIGRATIONS;
use qsuite_factor_service::FACTOR_MIGRATIONS;
use qsuite_jobs::{JOBS_MIGRATIONS, store::initialize_shared_database};
use qsuite_storage::sqlite;
use rusqlite::Connection;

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
