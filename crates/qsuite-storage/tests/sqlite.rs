use std::{fs, sync::Barrier, thread};

use chrono::DateTime;
use qsuite_storage::{
    StorageError, StorageSettings,
    sqlite::{
        Migration, SqliteConfig, SqlitePool, migrate, open_read_only, open_read_write, optimize,
        quick_check, record_baseline, vacuum_into, wal_checkpoint_truncate,
    },
};
use rusqlite::{Connection, ErrorCode};

const FIRST_SQL: &str = "CREATE TABLE entries(id INTEGER PRIMARY KEY, value TEXT NOT NULL);";
const MIGRATIONS: &[Migration] = &[
    Migration {
        disable_foreign_keys: false,
        namespace: "test",
        version: 1,
        name: "init",
        sql: FIRST_SQL,
    },
    Migration {
        disable_foreign_keys: false,
        namespace: "test",
        version: 2,
        name: "add_flag",
        sql: "ALTER TABLE entries ADD COLUMN flag INTEGER;",
    },
];

fn pragma(conn: &Connection, name: &str) -> i64 {
    conn.pragma_query_value(None, name, |row| row.get(0))
        .unwrap()
}

fn table_exists(conn: &Connection, name: &str) -> bool {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1)",
        [name],
        |row| row.get(0),
    )
    .unwrap()
}

#[test]
fn configures_connections_and_enforces_actual_read_only_access() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db/qsuite.db");
    assert_eq!(
        SqliteConfig::default(),
        SqliteConfig::from(&StorageSettings::default())
    );
    let cfg = SqliteConfig::from(&StorageSettings {
        sqlite_busy_timeout_ms: 2800,
        sqlite_cache_size_kb: 321,
        ..StorageSettings::default()
    });
    assert!(open_read_only(&path, &cfg).is_err());
    assert!(!path.exists());
    let write = open_read_write(&path, &cfg).unwrap();
    assert_eq!(
        write
            .pragma_query_value(None, "journal_mode", |row| row.get::<_, String>(0))
            .unwrap(),
        "wal"
    );
    assert_eq!(pragma(&write, "synchronous"), 1);
    assert_eq!(pragma(&write, "query_only"), 0);
    let read = open_read_only(&path, &cfg).unwrap();
    assert_eq!(pragma(&read, "query_only"), 1);
    for conn in [&write, &read] {
        assert_eq!(pragma(conn, "busy_timeout"), 2800);
        assert_eq!(pragma(conn, "foreign_keys"), 1);
        assert_eq!(pragma(conn, "temp_store"), 2);
        assert_eq!(pragma(conn, "cache_size"), -321);
    }
    read.pragma_update(None, "query_only", false).unwrap();
    assert_eq!(
        read.execute_batch(FIRST_SQL)
            .unwrap_err()
            .sqlite_error_code(),
        Some(ErrorCode::ReadOnly)
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let permissions = fs::metadata(path.parent().unwrap()).unwrap().permissions();
        assert_eq!(permissions.mode() & 0o027, 0);
    }
}

#[test]
fn baselines_and_validates_checksums_versions_and_metadata() {
    let mut conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(FIRST_SQL).unwrap();
    conn.execute("INSERT INTO entries VALUES (1, 'original')", [])
        .unwrap();
    record_baseline(&mut conn, "test", MIGRATIONS, 1).unwrap();
    let metadata = |conn: &Connection| {
        conn.query_row(
            "SELECT name, checksum_sha256, applied_at FROM schema_migrations
             WHERE namespace = 'test' AND version = 1",
            [],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            },
        )
        .unwrap()
    };
    let initial = metadata(&conn);
    assert_eq!(initial.0, "init");
    assert_eq!(
        initial.1,
        "876305c0831c6d48b9444d55d52b7af4855be8ce9369152a9290637861b4fd33"
    );
    assert_eq!(
        DateTime::parse_from_rfc3339(&initial.2)
            .unwrap()
            .offset()
            .local_minus_utc(),
        0
    );
    assert!(conn.prepare("SELECT flag FROM entries").is_err());
    migrate(&mut conn, "test", MIGRATIONS).unwrap();
    migrate(&mut conn, "test", MIGRATIONS).unwrap();
    record_baseline(&mut conn, "test", MIGRATIONS, 1).unwrap();
    assert_eq!(metadata(&conn), initial);
    let entry = conn
        .query_row("SELECT value, flag FROM entries WHERE id = 1", [], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Option<i64>>(1)?))
        })
        .unwrap();
    assert_eq!(entry, ("original".into(), None));
    for result in [
        migrate(&mut conn, "test", &MIGRATIONS[..1]),
        record_baseline(&mut conn, "test", &MIGRATIONS[..1], 1),
    ] {
        assert!(matches!(
            result,
            Err(StorageError::UnsupportedSchemaVersion {
                namespace, found: 2, supported: 1,
            }) if namespace == "test"
        ));
    }
    let changed = [
        Migration {
            sql: "CREATE TABLE changed(id INTEGER);",
            ..MIGRATIONS[0]
        },
        MIGRATIONS[1],
    ];
    for result in [
        migrate(&mut conn, "test", &changed),
        record_baseline(&mut conn, "test", &changed, 1),
    ] {
        assert!(matches!(
            result,
            Err(StorageError::MigrationChecksumMismatch {
                namespace, version: 1, found, ..
            }) if namespace == "test" && found == initial.1
        ));
    }
    assert!(!table_exists(&conn, "changed"));
    assert_eq!(metadata(&conn), initial);
}

#[test]
fn rejects_invalid_sequences_and_rolls_back_only_the_failing_migration() {
    let mut conn = Connection::open_in_memory().unwrap();
    assert!(matches!(
        migrate(&mut conn, "test", &MIGRATIONS[1..]),
        Err(StorageError::MigrationSequence {
            expected: 1,
            found: 2,
            ..
        })
    ));
    assert!(matches!(
        record_baseline(&mut conn, "other", MIGRATIONS, 1),
        Err(StorageError::MigrationNamespace { version: 1, .. })
    ));
    assert!(matches!(
        record_baseline(&mut conn, "test", MIGRATIONS, -1),
        Err(StorageError::InvalidBaselineVersion { .. })
    ));
    assert!(!table_exists(&conn, "schema_migrations"));
    let broken = [
        MIGRATIONS[0],
        Migration {
            sql: "CREATE TABLE partial(id INTEGER); INSERT INTO missing VALUES (1);",
            ..MIGRATIONS[1]
        },
    ];
    assert!(matches!(
        migrate(&mut conn, "test", &broken),
        Err(StorageError::Sqlite(_))
    ));
    assert!(table_exists(&conn, "entries"));
    assert!(!table_exists(&conn, "partial"));
    migrate(&mut conn, "test", MIGRATIONS).unwrap();
    conn.execute("DELETE FROM schema_migrations WHERE version = 1", [])
        .unwrap();
    assert!(matches!(
        record_baseline(&mut conn, "test", MIGRATIONS, 2),
        Err(StorageError::MigrationSequence {
            expected: 1,
            found: 2,
            ..
        })
    ));
}

#[test]
fn checkpoints_optimizes_checks_and_creates_a_standalone_backup() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("qsuite.db");
    let backup_dir = dir.path().join("backup");
    fs::create_dir(&backup_dir).unwrap();
    let destination = backup_dir.join("snapshot 'one'.db");
    fs::write(&destination, b"previous snapshot").unwrap();
    let cfg = SqliteConfig::default();
    let mut conn = open_read_write(&path, &cfg).unwrap();
    migrate(&mut conn, "test", MIGRATIONS).unwrap();
    let checkpoint = wal_checkpoint_truncate(&conn).unwrap();
    assert_eq!(
        (
            checkpoint.busy,
            checkpoint.log_frames,
            checkpoint.checkpointed_frames
        ),
        (0, 0, 0)
    );
    conn.execute("INSERT INTO entries VALUES (1, 'in WAL', 42)", [])
        .unwrap();
    optimize(&conn).unwrap();
    assert_eq!(quick_check(&conn).unwrap(), ["ok"]);
    assert!(vacuum_into(&conn, &path).is_err());
    vacuum_into(&conn, &destination).unwrap();
    assert_eq!(fs::read_dir(&backup_dir).unwrap().count(), 1);

    let copy = open_read_only(&destination, &cfg).unwrap();
    assert_eq!(quick_check(&copy).unwrap(), ["ok"]);
    let flag = copy
        .query_row("SELECT flag FROM entries WHERE value = 'in WAL'", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap();
    assert_eq!(flag, 42);
    let records = copy
        .query_row("SELECT count(*) FROM schema_migrations", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap();
    assert_eq!(records, 2);
    drop(copy);
    assert_eq!(fs::read_dir(&backup_dir).unwrap().count(), 1);

    let tx = conn.transaction().unwrap();
    assert!(vacuum_into(&tx, &destination).is_err());
    assert_eq!(fs::read_dir(&backup_dir).unwrap().count(), 1);
    assert_eq!(
        quick_check(&open_read_only(&destination, &cfg).unwrap()).unwrap(),
        ["ok"]
    );
    drop(tx);
    assert!(vacuum_into(&conn, &backup_dir).is_err());
    assert!(fs::read_dir(dir.path()).unwrap().all(|entry| {
        !entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".vacuum.")
    }));
}

#[test]
fn concurrent_first_open_of_a_rollback_journal_database() {
    const OPENERS: usize = 8;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("qsuite.db");
    drop(Connection::open(&path).unwrap());
    let gate = Barrier::new(OPENERS);
    let cfg = SqliteConfig::default();
    thread::scope(|scope| {
        for _ in 0..OPENERS {
            let (path, gate) = (&path, &gate);
            scope.spawn(move || {
                gate.wait();
                let mut conn = open_read_write(path, &cfg).unwrap();
                migrate(&mut conn, "test", MIGRATIONS).unwrap();
            });
        }
    });
    let conn = open_read_only(&path, &cfg).unwrap();
    assert_eq!(quick_check(&conn).unwrap(), ["ok"]);
}

#[test]
fn pool_serializes_borrowed_writes_during_read_snapshots() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = SqliteConfig {
        busy_timeout_ms: 0,
        ..Default::default()
    };
    let pool = SqlitePool::open_with_init(dir.path().join("test.db"), &cfg, 2, |conn| {
        migrate(conn, "test", MIGRATIONS)
    })
    .unwrap();
    let barrier = Barrier::new(4);
    let values = [String::from("first"), String::from("second")];
    thread::scope(|scope| {
        for value in &values {
            let pool = pool.clone();
            let barrier = &barrier;
            scope.spawn(move || {
                barrier.wait();
                pool.write_tx(|tx| tx.execute("INSERT INTO entries(value) VALUES (?)", [value]))
                    .unwrap();
            });
        }
        for _ in 0..2 {
            scope.spawn(|| {
                let mut reader = pool.read();
                let tx = reader.transaction().unwrap();
                assert_eq!(entry_count(&tx), 0);
                barrier.wait();
                assert_eq!(entry_count(&tx), 0);
            });
        }
    });
    assert_eq!(entry_count(&pool.read()), 2);
}

fn entry_count(conn: &Connection) -> i64 {
    conn.query_row("SELECT count(*) FROM entries", [], |r| r.get(0))
        .unwrap()
}

#[test]
fn pool_rolls_back_failed_work() {
    let dir = tempfile::tempdir().unwrap();
    let pool =
        SqlitePool::open_with_init(dir.path().join("test.db"), &Default::default(), 1, |conn| {
            migrate(conn, "test", MIGRATIONS)
        })
        .unwrap();
    let result = pool.write_tx(|tx| {
        tx.execute("INSERT INTO entries(value) VALUES ('discard')", [])?;
        Err::<(), _>(rusqlite::Error::InvalidQuery)
    });
    assert!(matches!(result, Err(rusqlite::Error::InvalidQuery)));
    assert_eq!(entry_count(&pool.read()), 0);
    pool.write_tx(|tx| tx.execute("INSERT INTO entries(value) VALUES ('keep')", []))
        .unwrap();
    assert_eq!(entry_count(&pool.read()), 1);
}

#[test]
fn pool_returns_single_reader_to_waiting_threads() {
    let dir = tempfile::tempdir().unwrap();
    let pool = SqlitePool::open(dir.path().join("test.db"), &Default::default(), 0).unwrap();
    let held = pool.read();
    held.pragma_update(None, "cache_size", -123).unwrap();
    let barrier = Barrier::new(9);
    thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                barrier.wait();
                let reader = pool.read();
                assert_eq!(pragma(&reader, "query_only"), 1);
                assert_eq!(pragma(&reader, "cache_size"), -123);
            });
        }
        barrier.wait();
        drop(held);
    });
}
#[test]
fn rebuilds_referenced_parent_and_rolls_back_foreign_key_violations() {
    let mut conn = Connection::open_in_memory().unwrap();
    conn.pragma_update(None, "foreign_keys", true).unwrap();
    let first = Migration {
        namespace: "rebuild",
        version: 1,
        name: "initial",
        sql: "CREATE TABLE parent (id INTEGER PRIMARY KEY);
                  CREATE TABLE child (parent_id INTEGER REFERENCES parent(id) ON DELETE CASCADE);
                  INSERT INTO parent VALUES (7);
                  INSERT INTO child VALUES (7);",
        disable_foreign_keys: false,
    };
    let rebuild = Migration {
        namespace: "rebuild",
        version: 2,
        name: "rebuild_parent",
        sql: "CREATE TABLE replacement (id INTEGER PRIMARY KEY, label TEXT);
                  INSERT INTO replacement(id) SELECT id FROM parent;
                  DROP TABLE parent;
                  ALTER TABLE replacement RENAME TO parent;",
        disable_foreign_keys: true,
    };
    migrate(&mut conn, "rebuild", &[first, rebuild]).unwrap();
    let bad = Migration {
        version: 3,
        name: "remove_referenced_parent",
        sql: "DELETE FROM parent;",
        ..rebuild
    };
    assert!(matches!(
        migrate(&mut conn, "rebuild", &[first, rebuild, bad]),
        Err(StorageError::MigrationForeignKeyViolation { version: 3, .. })
    ));
    assert_eq!(
        qsuite_storage::sqlite::validate_migrations(&mut conn, "rebuild", &[first, rebuild, bad])
            .unwrap(),
        2
    );
    let parent: i64 = conn
        .query_row("SELECT id FROM parent", [], |row| row.get(0))
        .unwrap();
    let child: i64 = conn
        .query_row("SELECT parent_id FROM child", [], |row| row.get(0))
        .unwrap();
    assert_eq!((parent, child), (7, 7));
    assert!(conn.execute("INSERT INTO child VALUES (9)", []).is_err());
}
