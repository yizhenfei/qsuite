#[path = "open_at_version/plan_schema_history.rs"]
mod plan_schema_history;
use qsuite_core::MarketDomain;
use qsuite_factor_service::{
    CURRENT_DB_VERSION, CreateFactorCmd, CreateFactorOutcome, DuplicatePolicy, FACTOR_MIGRATIONS,
    FactorCreateOrigin, FactorDefinition, FactorService, FactorServiceError, migrate_factor_schema,
};
use qsuite_factor_types::{
    FingerprintConfigHash,
    eval::{FactorFingerprint, NeutralizeMode},
};
use qsuite_storage::sqlite;
use rusqlite::Connection;
use std::{collections::BTreeMap, path::PathBuf};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "qsuite-factor-service-{tag}-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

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
fn open_at_version_all_versions_match_fresh_ddl_and_support_fingerprint_write() {
    let dir = TempDir::new("open-at-version-all");
    let latest = FACTOR_MIGRATIONS.len() as i64;
    assert_eq!(i64::from(CURRENT_DB_VERSION), latest);

    // Invalid bounds (<= 0 and > latest) must be rejected cleanly.
    for invalid in [-1, 0] {
        let err = FactorService::open_at_version(dir.0.join("bad.db"), invalid).unwrap_err();
        assert!(
            matches!(err, FactorServiceError::Storage(ref msg) if msg.contains("baseline")),
            "expected invalid baseline error for v={invalid}, got {err:?}"
        );
    }
    let future = latest + 1;
    let err = FactorService::open_at_version(dir.0.join("future.db"), future).unwrap_err();
    assert!(matches!(
        err,
        FactorServiceError::UnsupportedVersion { found, supported }
            if found == future && supported == latest
    ));

    // Fresh database baseline via formal migrator.
    let fresh_path = dir.0.join("fresh.db");
    let mut fresh = sqlite::open_foreign_keys_connection(&fresh_path).unwrap();
    migrate_factor_schema(&mut fresh).unwrap();
    let expected = schema_snapshot(&fresh);

    for v in 1..=latest {
        let path = dir.0.join(format!("factor_v{v}.db"));
        let mut conn = FactorService::open_at_version(&path, v).unwrap();
        assert_eq!(
            sqlite::validate_migrations(&mut conn, "factor", FACTOR_MIGRATIONS).unwrap(),
            v
        );
        drop(conn);

        // Idempotent same-version reopen.
        let mut reopened = FactorService::open_at_version(&path, v).unwrap();
        assert_eq!(
            sqlite::validate_migrations(&mut reopened, "factor", FACTOR_MIGRATIONS).unwrap(),
            v
        );

        // Upgrade via formal path to latest and verify exact DDL equivalence.
        migrate_factor_schema(&mut reopened).unwrap();
        assert_eq!(
            sqlite::validate_migrations(&mut reopened, "factor", FACTOR_MIGRATIONS).unwrap(),
            latest
        );
        assert_eq!(
            schema_snapshot(&reopened),
            expected,
            "factor v{v} -> latest DDL mismatch"
        );
        assert_eq!(sqlite::quick_check(&reopened).unwrap(), vec!["ok"]);
        let fk_violations = reopened
            .prepare("PRAGMA foreign_key_check")
            .unwrap()
            .query_map([], |_| Ok(1_i64))
            .unwrap()
            .count();
        assert_eq!(fk_violations, 0, "factor v{v} -> latest FK violation");
    }

    // Downgrading a latest database to an older version must fail.
    let downgrade = FactorService::open_at_version(&fresh_path, latest - 1).unwrap_err();
    assert!(matches!(
        downgrade,
        FactorServiceError::UnsupportedVersion { found, supported }
            if found == latest && supported == latest - 1
    ));

    // Real write smoke on v16 -> current (guards v16 fingerprint_blob drop callback).
    let v16_path = dir.0.join("factor_v16_smoke.db");
    let v16_conn = FactorService::open_at_version(&v16_path, 16).unwrap();
    let has_legacy_blob_col: bool = v16_conn
        .prepare(
            "SELECT 1 FROM pragma_table_info('factor_fingerprints') WHERE name = 'fingerprint_blob'",
        )
        .unwrap()
        .exists([])
        .unwrap();
    assert!(
        !has_legacy_blob_col,
        "factor v16 callback must drop legacy fingerprint_blob NOT NULL column"
    );
    drop(v16_conn);

    let service = FactorService::open_pool_default(v16_path).unwrap();
    let checked =
        qsuite_factor::compile_expr(MarketDomain::CnA, "[steps]\noutput = 'close'\n").unwrap();
    let created = service
        .create_factor(CreateFactorCmd {
            name: Some("v16_fp_smoke"),
            market: MarketDomain::CnA,
            description: Some("v16 upgrade fingerprint write smoke"),
            origin: FactorCreateOrigin::Manual { watermark: None },
            definition: FactorDefinition::Expr {
                checked: &checked,
                parents: &[],
            },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap();
    let factor_id = match created {
        CreateFactorOutcome::Created { factor }
        | CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
    };
    let fp = FactorFingerprint {
        fp_config_hash: FingerprintConfigHash::new(
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        )
        .unwrap(),
        data_latest_date: "2025-02-03".parse().unwrap(),
        start_date: "2025-01-02".parse().unwrap(),
        end_date: "2025-01-31".parse().unwrap(),
        universe: "all-stock".into(),
        neutralize: NeutralizeMode::Industry,
        sample_days: 2,
        security_count: 3,
        coverage_ratio: 0.75,
        data: vec![-127, 0, 127, 1, -1, 42],
    };
    service.upsert_fingerprint(factor_id, &fp).unwrap();
    let loaded = service
        .list_fingerprints(fp.fp_config_hash.as_str(), &[factor_id])
        .unwrap();
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].factor_id, factor_id);
    assert_eq!(loaded[0].sample_days, fp.sample_days);
    assert_eq!(loaded[0].security_count, fp.security_count);
    assert_eq!(loaded[0].blob_sha256.as_str().len(), 64);
}

#[test]
fn interrupted_v17_canonical_hash_backfill_resumes_on_all_standalone_entries() {
    let dir = TempDir::new("interrupted-v17-backfill");
    let seed_interrupted_v17 = |path: &std::path::Path| {
        let mut conn = FactorService::open_at_version(path, 16).unwrap();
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
        let err = migrate_factor_schema(&mut conn).unwrap_err();
        assert!(
            err.to_string().contains("simulated_backfill_interruption"),
            "expected simulated interruption error, got {err}"
        );
        // Confirm v17 was committed before backfill interrupted and 2 NULL rows remain.
        assert_eq!(
            sqlite::validate_migrations(&mut conn, "factor", FACTOR_MIGRATIONS).unwrap(),
            17
        );
        let null_before: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM mining_attempts WHERE expr_hash IS NOT NULL AND canonical_hash IS NULL",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(null_before, 2);
        conn.execute_batch("DROP TRIGGER block_backfill_once;")
            .unwrap();
    };

    // Standalone entry 1: migrate_factor_schema upgrades v17 -> current and completes backfill.
    let p1 = dir.0.join("standalone_migrate.db");
    seed_interrupted_v17(&p1);
    let mut c1 = sqlite::open_foreign_keys_connection(&p1).unwrap();
    migrate_factor_schema(&mut c1).unwrap();
    assert_eq!(
        sqlite::validate_migrations(&mut c1, "factor", FACTOR_MIGRATIONS).unwrap(),
        FACTOR_MIGRATIONS.len() as i64
    );
    let null_after_1: i64 = c1
        .query_row(
            "SELECT COUNT(*) FROM mining_attempts WHERE expr_hash IS NOT NULL AND canonical_hash IS NULL",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(null_after_1, 0);

    // Standalone entry 2: FactorService::open_pool_default upgrades v17 -> current and completes backfill.
    let p2 = dir.0.join("standalone_pool.db");
    seed_interrupted_v17(&p2);
    let svc = FactorService::open_pool_default(&p2).unwrap();
    drop(svc);
    let c2 = sqlite::open_foreign_keys_connection(&p2).unwrap();
    let null_after_2: i64 = c2
        .query_row(
            "SELECT COUNT(*) FROM mining_attempts WHERE expr_hash IS NOT NULL AND canonical_hash IS NULL",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(null_after_2, 0);

    // Standalone entry 3: FactorService::open_at_version(p, 17) same-version reopen completes backfill.
    let p3 = dir.0.join("standalone_reopen_v17.db");
    seed_interrupted_v17(&p3);
    let c3 = FactorService::open_at_version(&p3, 17).unwrap();
    let null_after_3: i64 = c3
        .query_row(
            "SELECT COUNT(*) FROM mining_attempts WHERE expr_hash IS NOT NULL AND canonical_hash IS NULL",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(null_after_3, 0);
}
