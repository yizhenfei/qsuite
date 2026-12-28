use qsuite_factor_service::{FACTOR_MIGRATIONS, FactorService, migrate_factor_schema};
use rusqlite::Connection;

const COLUMNS: [(&str, &str, &str); 4] = [
    ("study_combine_runs", "training_plan_json", "TEXT"),
    ("study_combine_runs", "reuse_factor_id", "INTEGER"),
    ("factor_combine_specs", "training_plan_json", "TEXT"),
    (
        "factor_combine_segment_models",
        "continuation_slices_json",
        "TEXT",
    ),
];

fn history(conn: &Connection) -> Vec<(String, i64, String)> {
    conn.prepare(
        "SELECT namespace,version,checksum_sha256 FROM schema_migrations
         WHERE namespace<>'factor' OR version<=39 ORDER BY 1,2",
    )
    .unwrap()
    .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
    .unwrap()
    .collect::<rusqlite::Result<_>>()
    .unwrap()
}

#[test]
fn historical_plan_upgrade_preserves_checksums_nullable_columns_and_reopen() {
    let dir = super::TempDir::new("plan-history");
    let path = dir.0.join("upgrade.db");
    let mut conn = FactorService::open_at_version(&path, 39).unwrap();
    let ledger = history(&conn);
    assert_eq!(
        ledger
            .iter()
            .rev()
            .find(|(ns, _, _)| ns == "factor")
            .unwrap()
            .1,
        39
    );
    for (table, column, _) in COLUMNS {
        assert!(
            !conn
                .prepare("SELECT 1 FROM pragma_table_info(?) WHERE name=?")
                .unwrap()
                .exists([table, column])
                .unwrap()
        );
    }
    migrate_factor_schema(&mut conn).unwrap();
    assert_eq!(history(&conn), ledger);
    drop(conn);
    for _ in 0..2 {
        let mut db = Connection::open(&path).unwrap();
        migrate_factor_schema(&mut db).unwrap();
        assert_eq!(history(&db), ledger);
        let current: i64 = db
            .query_row(
                "SELECT max(version) FROM schema_migrations WHERE namespace='factor'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(current, FACTOR_MIGRATIONS.last().unwrap().version);
        for (table, column, kind) in COLUMNS {
            assert!(
                db.prepare(
                    "SELECT 1 FROM pragma_table_info(?) WHERE name=? AND type=?
                 AND [notnull]=0 AND dflt_value IS NULL AND pk=0"
                )
                .unwrap()
                .exists([table, column, kind])
                .unwrap()
            );
        }
        assert!(
            db.prepare(
                "SELECT 1 FROM pragma_foreign_key_list('study_combine_runs')
             WHERE [table]='factors' AND [from]='reuse_factor_id' AND [to]='id'"
            )
            .unwrap()
            .exists([])
            .unwrap()
        );
        assert!(
            !db.prepare("PRAGMA foreign_key_check")
                .unwrap()
                .exists([])
                .unwrap()
        );
        assert_eq!(
            db.query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0))
                .unwrap(),
            "ok"
        );
    }
}

#[test]
fn unrecorded_schema_change_is_rejected_without_advancing_the_ledger() {
    let mut db = FactorService::open_at_version(":memory:", 39).unwrap();
    let ledger = history(&db);
    db.execute_batch("ALTER TABLE factor_combine_specs ADD COLUMN training_plan_json TEXT")
        .unwrap();
    let error = migrate_factor_schema(&mut db).unwrap_err().to_string();
    assert!(
        error.contains("duplicate column name: training_plan_json"),
        "{error}"
    );
    assert_eq!(history(&db), ledger);
    assert!(
        !db.prepare("SELECT 1 FROM schema_migrations WHERE namespace='factor' AND version>39")
            .unwrap()
            .exists([])
            .unwrap()
    );
    assert!(
        !db.prepare(
            "SELECT 1 FROM pragma_table_info('study_combine_runs') WHERE name='training_plan_json'"
        )
        .unwrap()
        .exists([])
        .unwrap()
    );
}
